// Fork guard, run by check-pr-migration-order.mjs in the PR policy job: a PR must not delete or rename a
// migration snapshot that its target branch has. `pnpm db:generate` keeps only the newest five snapshots
// (`prune:snapshots`), so a fork PR that adds a migration can drop an older one without anyone noticing;
// #273 renamed 0517 that way, #408 0518 and #409 0519. Adding snapshots and changing the journal stay allowed.
//
// One exception: a PR labelled `upstream-merge` whose head commit is a merge. Such a PR takes upstream's
// own snapshot set, which upstream prunes the same way.
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';

export const SNAPSHOT_DIRECTORY = 'packages/db/src/migrations/meta/';
export const UPSTREAM_MERGE_LABEL = 'upstream-merge';
const SNAPSHOT_FILE_PATTERN = /^packages\/db\/src\/migrations\/meta\/\d{4}_snapshot\.json$/;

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

export function checkSnapshotPreservation(changes, { upstreamMerge = false } = {}) {
  const removed = changes.filter((change) => (change.status === 'D' || change.status.startsWith('R'))
    && SNAPSHOT_FILE_PATTERN.test(change.path));
  if (removed.length === 0) return { passed: true, message: 'No migration snapshot is deleted or renamed.' };
  const lines = removed.map((change) => change.status === 'D'
    ? `- deleted ${change.path}`
    : `- renamed ${change.path} -> ${change.newPath}`);
  if (upstreamMerge) {
    return {
      passed: true,
      message: [`This upstream merge (label ${UPSTREAM_MERGE_LABEL}, merge commit head) takes upstream's snapshot set:`, ...lines].join('\n'),
    };
  }
  return {
    passed: false,
    message: [
      'This PR deletes or renames migration snapshots that the target branch has:',
      ...lines,
      '',
      '`pnpm db:generate` prunes all but the newest five snapshots. Restore each one from the target branch',
      '(`git checkout <target branch> -- <path>`) and keep only the snapshots this PR adds.',
      `If this PR merges upstream and takes upstream's own snapshot set, label it ${UPSTREAM_MERGE_LABEL}`,
      'and push again (or close and reopen it): the label must be on the PR when the check starts.',
    ].join('\n'),
  };
}

function eventLabels() {
  const path = process.env.GITHUB_EVENT_PATH;
  if (!path || !existsSync(path)) return [];
  const labels = JSON.parse(readFileSync(path, 'utf8')).pull_request?.labels ?? [];
  return labels.map((label) => label.name);
}

function isMergeCommit(sha) {
  const [, ...parents] = execFileSync('git', ['rev-list', '--parents', '-n', '1', sha], { encoding: 'utf8' }).trim().split(/\s+/);
  return parents.length >= 2;
}

/** Runs the check for a PR and reports it; returns false when the PR must fail. */
export function checkPrSnapshots(baseSha, headSha, { escape = (message) => message } = {}) {
  const changes = parseNameStatus(execFileSync('git', [
    'diff', '--name-status', '-M', '-z', `${baseSha}...${headSha}`, '--', SNAPSHOT_DIRECTORY,
  ], { encoding: 'utf8' }));
  const upstreamMerge = eventLabels().includes(UPSTREAM_MERGE_LABEL) && isMergeCommit(headSha);
  const result = checkSnapshotPreservation(changes, { upstreamMerge });
  if (result.passed) {
    console.log(result.message);
    return true;
  }
  console.error(`::error title=Migration snapshots must not be deleted or renamed::${escape(result.message)}`);
  console.error(result.message);
  return false;
}
