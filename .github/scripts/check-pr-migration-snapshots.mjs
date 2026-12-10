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
// Then a deleted or renamed snapshot passes only if it is upstream's own file that upstream itself has removed:
// it is in the upstream point's history and no longer in its tree.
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

/** True when upstream once had the file and no longer has it at the upstream point (upstream removed it itself). */
function upstreamRemoved(path, point) {
  return !gitOk('cat-file', '-e', `${point}:${path}`) && git('rev-list', '-1', point, '--', path).trim() !== '';
}

export function checkSnapshotPreservation(changes, { upstream = null, labelled = false } = {}) {
  const removed = changes.filter((change) => (change.status === 'D' || change.status.startsWith('R'))
    && SNAPSHOT_FILE_PATTERN.test(change.path));
  if (removed.length === 0) return { passed: true, message: 'No migration snapshot is deleted or renamed.' };
  const describe = (change) => change.status === 'D' ? `deleted ${change.path}` : `renamed ${change.path} -> ${change.newPath}`;
  const exempt = labelled && upstream !== null;
  const blocked = exempt ? removed.filter((change) => !upstreamRemoved(change.path, upstream)) : removed;
  if (blocked.length === 0) {
    return {
      passed: true,
      message: ['Upstream merge: these snapshots were removed by upstream itself, so the PR follows upstream:',
        ...removed.map((change) => `- ${describe(change)}`)].join('\n'),
    };
  }
  return {
    passed: false,
    message: [
      'This PR deletes or renames migration snapshots that the target branch has:',
      ...blocked.map((change) => `- ${describe(change)}`),
      '',
      '`pnpm db:generate` prunes all but the newest five snapshots. Restore each one from the target branch',
      '(`git checkout <target branch> -- <path>`) and keep only the snapshots this PR adds.',
      exempt
        ? 'This PR is an upstream merge, but upstream did not remove these files itself, so the exception does not cover them.'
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
  const result = checkSnapshotPreservation(changes, { upstream, labelled });
  if (result.passed) {
    console.log(result.message);
    return;
  }
  console.error(`::error title=Migration snapshots must not be deleted or renamed::${escapeWorkflowCommand(result.message)}`);
  console.error(result.message);
  process.exit(1);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main();
