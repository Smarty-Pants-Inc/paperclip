#!/usr/bin/env node
// Fork-only check, run by .github/workflows/fork-migration-snapshots.yml. Fails a PR whose diff against its
// target branch (base...head) deletes or renames a migration snapshot. `pnpm db:generate` keeps only the
// newest five snapshots (`prune:snapshots`), so a fork PR that adds a migration can drop an older one without
// anyone noticing: #273 renamed 0517 that way, #408 0518 and an earlier head of #409 0519. Adding snapshots,
// changing them and changing the journal stay allowed.
//
// Exception, for an upstream merge taking upstream's own snapshot set: the PR has the `upstream-merge` label and
// brings upstream commits the base lacks. The upstream point is the newest upstream commit the head contains
// (`git merge-base head <upstream master>`) when the base does not contain it yet. This covers a merge of upstream
// with follow-up commits on top, and an upstream line brought in without a merge commit (as in #270).
// Then a deleted or renamed snapshot passes only if upstream itself removed the SAME file: the path is gone at the
// upstream point, and the target branch's copy is byte-identical (same git blob) to the copy upstream deleted.
// A rename also needs its destination to be upstream's own file at the upstream point, with the same blob as the
// PR's new file. A matching path alone is not enough, and a fork renumber is never covered by the label.
// Every other deletion or rename in the PR still fails, whichever commit made it.
//
// Usage: check-pr-migration-snapshots.mjs <base SHA> <head SHA> <upstream master SHA>
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const SNAPSHOT_DIRECTORY = 'packages/db/src/migrations/meta/';
export const UPSTREAM_MERGE_LABEL = 'upstream-merge';
const SNAPSHOT_FILE_PATTERN = /^packages\/db\/src\/migrations\/meta\/\d{4}_snapshot\.json$/;

const git = (...args) => execFileSync('git', args, { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
const gitOk = (...args) => {
  try { execFileSync('git', args, { stdio: 'ignore' }); return true; } catch { return false; }
};

/** Parses `git diff --name-status -z` output into `{ status, path, newPath? }` entries. */
export function parseNameStatus(output) {
  const parts = output.split('\0');
  const changes = [];
  for (let i = 0; i < parts.length && parts[i] !== '';) {
    const status = parts[i++];
    if (status.startsWith('R') || status.startsWith('C')) changes.push({ status, path: parts[i++], newPath: parts[i++] });
    else changes.push({ status, path: parts[i++] });
  }
  return changes;
}

/** The newest upstream commit the head contains, when the base does not contain it: what the PR brings from upstream. */
export function upstreamPoint(baseSha, headSha, upstreamSha) {
  let point;
  try { point = git('merge-base', headSha, upstreamSha).trim(); } catch { return null; }
  return point && !gitOk('merge-base', '--is-ancestor', point, baseSha) ? point : null;
}

const blob = (commit, path) => gitOk('cat-file', '-e', `${commit}:${path}`) ? git('rev-parse', `${commit}:${path}`).trim() : null;

/**
 * Why upstream's own removal does not cover this file, or null when it does: upstream removed the path by the upstream
 * point, and the blob upstream deleted is the target branch's blob.
 */
export function upstreamRemovalGap(path, point, baseSha) {
  if (blob(point, path)) return 'upstream still has it';
  const removal = git('rev-list', '-1', point, '--', path).trim();
  if (!removal) return 'not an upstream file';
  const ours = blob(baseSha, path);
  const deleted = git('rev-list', '--parents', '-n', '1', removal).trim().split(' ').slice(1)
    .map((parent) => blob(parent, path)).filter(Boolean);
  if (ours && deleted.includes(ours)) return null;
  return `upstream deleted blob ${deleted.map((id) => id.slice(0, 8)).join('/') || '(none)'} in ${removal.slice(0, 10)}, the target branch has ${ours ? ours.slice(0, 8) : '(none)'}`;
}

/** For a rename's destination: null when the PR's new file is upstream's own file at the upstream point (same blob). */
export function upstreamDestinationGap(change, point, headSha) {
  const ours = blob(headSha, change.newPath);
  const theirs = blob(point, change.newPath);
  if (ours && theirs === ours) return null;
  return `fork renumber: needs its own review: ${change.path} -> ${change.newPath}; the PR's ${change.newPath} is blob ${ours ? ours.slice(0, 8) : '(none)'}, `
    + `upstream at ${point.slice(0, 10)} has ${theirs ? `blob ${theirs.slice(0, 8)}` : 'no such file'}`;
}

export function checkSnapshotPreservation(changes, { upstream = null, labelled = false, baseSha = null, headSha = null } = {}) {
  const removed = changes.filter((change) => (change.status === 'D' || change.status.startsWith('R'))
    && SNAPSHOT_FILE_PATTERN.test(change.path));
  if (removed.length === 0) return { passed: true, message: 'No migration snapshot is deleted or renamed.' };
  const describe = (change) => change.status === 'D' ? `deleted ${change.path}` : `renamed ${change.path} -> ${change.newPath}`;
  const exempt = labelled && upstream !== null;
  const gapOf = (change) => {
    if (!exempt) return 'no upstream exception';
    const source = upstreamRemovalGap(change.path, upstream, baseSha);
    if (source !== null || change.status === 'D') return source;
    return upstreamDestinationGap(change, upstream, headSha);
  };
  const gaps = new Map(removed.map((change) => [change, gapOf(change)]));
  const blocked = removed.filter((change) => gaps.get(change) !== null);
  if (blocked.length === 0) {
    return {
      passed: true,
      message: ['Upstream merge: upstream itself deleted these same snapshots (same blob), and each rename lands on upstream\'s own file, so the PR follows upstream:',
        ...removed.map((change) => `- ${describe(change)}`)].join('\n'),
    };
  }
  return {
    passed: false,
    message: [
      'This PR deletes or renames migration snapshots that the target branch has:',
      ...blocked.map((change) => `- ${describe(change)}${exempt ? ` (${gaps.get(change)})` : ''}`),
      '',
      '`pnpm db:generate` prunes all but the newest five snapshots. Restore each one from the target branch',
      '(`git checkout <target branch> -- <path>`) and keep only the snapshots this PR adds.',
      exempt
        ? 'This PR imports upstream, but upstream did not delete these same files itself, so the exception does not cover them. A fork renumber needs its own review.'
        : `An upstream merge (label ${UPSTREAM_MERGE_LABEL}, bringing upstream commits the base lacks) may drop the snapshots upstream removed.`,
    ].join('\n'),
  };
}

function eventLabels() {
  const path = process.env.GITHUB_EVENT_PATH;
  if (!path || !existsSync(path)) return [];
  return (JSON.parse(readFileSync(path, 'utf8')).pull_request?.labels ?? []).map((label) => label.name);
}

function escapeWorkflowCommand(message) {
  return message.replaceAll('%', '%25').replaceAll('\r', '%0D').replaceAll('\n', '%0A');
}

function main() {
  const [baseSha, headSha, upstreamSha] = process.argv.slice(2);
  if (![baseSha, headSha, upstreamSha].every((sha) => /^[0-9a-f]{40}$/i.test(sha ?? ''))) {
    console.error('Usage: check-pr-migration-snapshots.mjs <base SHA> <head SHA> <upstream master SHA> (40-character SHAs)');
    process.exit(2);
  }
  const changes = parseNameStatus(git('diff', '--name-status', '-M', '-z', `${baseSha}...${headSha}`, '--', SNAPSHOT_DIRECTORY));
  const labelled = eventLabels().includes(UPSTREAM_MERGE_LABEL);
  const upstream = labelled ? upstreamPoint(baseSha, headSha, upstreamSha) : null;
  if (labelled) console.log(`Label ${UPSTREAM_MERGE_LABEL}; upstream point brought by the PR: ${upstream ?? 'none'}`);
  const result = checkSnapshotPreservation(changes, { upstream, labelled, baseSha, headSha });
  if (result.passed) {
    console.log(result.message);
    return;
  }
  console.error(`::error title=Migration snapshots must not be deleted or renamed::${escapeWorkflowCommand(result.message)}`);
  console.error(result.message);
  process.exit(1);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main();
