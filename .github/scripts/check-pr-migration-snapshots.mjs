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
// PR's new file (or an independently verified fork renumber destination). A matching path alone is not enough.
// A fork renumber is covered only when the whole fork journal tail moves past the newly imported upstream
// migrations, preserving SQL bytes and snapshot contents except for chain IDs and exact upstream schema additions.
// A shifted fork snapshot may also be pruned if five newer snapshots remain, or the fork tail may be
// consolidated into one exact newest snapshot chained to upstream's newest snapshot. The workflow runs the
// existing migration-snapshot-drift.test.ts on verified renumbers to require the newest snapshot to match the schema.
// Every other deletion or rename in the PR still fails, whichever commit made it.
//
// Usage: check-pr-migration-snapshots.mjs <base SHA> <head SHA> <upstream master SHA>
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const MIGRATION_DIRECTORY = 'packages/db/src/migrations/';
export const SNAPSHOT_DIRECTORY = `${MIGRATION_DIRECTORY}meta/`;
export const UPSTREAM_MERGE_LABEL = 'upstream-merge';
const SNAPSHOT_FILE_PATTERN = /^packages\/db\/src\/migrations\/meta\/\d{4}_snapshot\.json$/;
const SQL_FILE_PATTERN = /^packages\/db\/src\/migrations\/\d{4}_[^/]+\.sql$/;
const JOURNAL_PATH = `${SNAPSHOT_DIRECTORY}_journal.json`;
const CLIENT_SOURCE_PATH = 'packages/db/src/client.ts';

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

const migrationPaths = (commit) => new Set(git('ls-tree', '-r', '--name-only', '-z', commit, '--', MIGRATION_DIRECTORY).split('\0').filter(Boolean));
const numberPrefix = (idx) => String(idx).padStart(4, '0');
const sqlPath = (entry) => `${MIGRATION_DIRECTORY}${entry.tag}.sql`;
const snapshotPath = (idx) => `${SNAPSHOT_DIRECTORY}${numberPrefix(idx)}_snapshot.json`;
const readJson = (commit, path) => JSON.parse(git('cat-file', 'blob', `${commit}:${path}`));
const readJournal = (commit, paths) => {
  if (!paths.has(JOURNAL_PATH)) return null;
  try {
    const journal = readJson(commit, JOURNAL_PATH);
    return Array.isArray(journal?.entries) ? journal : null;
  } catch { return null; }
};
// Keep this standalone: the snapshot workflow runs before setup-node and must parse the head blob without loading TypeScript.
function verifyTopLevelStatementMigrations(headSha, headPaths, headJournal) {
  let source;
  try { source = git('cat-file', 'blob', `${headSha}:${CLIENT_SOURCE_PATH}`); }
  catch { return `Cannot verify MIGRATIONS_WITH_TOP_LEVEL_STATEMENTS: ${CLIENT_SOURCE_PATH} is missing from the PR head.`; }
  const match = source.match(/const MIGRATIONS_WITH_TOP_LEVEL_STATEMENTS\s*=\s*new Set(?:<[^>]*>)?\(\[([\s\S]*?)\]\)/);
  let names;
  try { names = JSON.parse(`[${match[1].trim().replace(/,$/, '')}]`); } catch {}
  if (!Array.isArray(names) || !names.length || names.some((name) => typeof name !== 'string' || !name)) {
    return `Cannot verify MIGRATIONS_WITH_TOP_LEVEL_STATEMENTS: its set in ${CLIENT_SOURCE_PATH} is missing or unparseable in the PR head.`;
  }

  const journalSqlFiles = new Set(headJournal.entries.flatMap((entry) => typeof entry?.tag === 'string' ? [`${entry.tag}.sql`] : []));
  const stale = names.filter((name) => {
    const path = `${MIGRATION_DIRECTORY}${name}`;
    return !SQL_FILE_PATTERN.test(path) || !headPaths.has(path) || !journalSqlFiles.has(name);
  });
  return stale.length
    ? `MIGRATIONS_WITH_TOP_LEVEL_STATEMENTS in ${CLIENT_SOURCE_PATH} references stale migration filenames: ${stale.join(', ')}. Each must match a SQL file in ${MIGRATION_DIRECTORY} and a journal tag in ${JOURNAL_PATH}.`
    : null;
}
const sqlHash = (commit, path) => createHash('sha256').update(execFileSync('git', ['cat-file', 'blob', `${commit}:${path}`], {
  maxBuffer: 64 * 1024 * 1024,
})).digest('hex');

const isObject = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);
const snapshotContent = ({ id, prevId, ...schema }) => schema;

/** Derive only added object keys, with their exact values, from upstream's own snapshots. */
function schemaAdditions(before, after, prefix = []) {
  if (!isObject(before) || !isObject(after)) return [];
  return Object.entries(after).flatMap(([key, value]) => {
    const path = [...prefix, key];
    if (!Object.hasOwn(before, key)) return [{ path, value }];
    return schemaAdditions(before[key], value, path);
  });
}

/** A renamed snapshot can be unchanged, or have exactly the additions made by upstream. */
function shiftedSnapshotEqual(oldSnapshot, newSnapshot, additions, allowUnchanged = true) {
  if (!isObject(oldSnapshot) || !isObject(newSnapshot)) return false;
  const oldSchema = snapshotContent(oldSnapshot);
  const newSchema = snapshotContent(newSnapshot);
  if (allowUnchanged && isDeepStrictEqual(oldSchema, newSchema)) return true;
  const expected = structuredClone(oldSchema);
  for (const { path, value } of additions) {
    let parent = expected;
    for (const key of path.slice(0, -1)) {
      if (!isObject(parent) || !Object.hasOwn(parent, key)) return false;
      parent = parent[key];
    }
    if (!isObject(parent)) return false;
    const key = path.at(-1);
    // Never overwrite a change already made by a fork migration.
    if (Object.hasOwn(parent, key)) {
      if (!isDeepStrictEqual(parent[key], value)) return false;
    } else {
      Object.defineProperty(parent, key, { value, enumerable: true, writable: true, configurable: true });
    }
  }
  return isDeepStrictEqual(expected, newSchema);
}

/**
 * Derive renumber candidates from actual upstream ancestry, not snapshot path collisions or Git's
 * similarity-based rename detection. No mappings are granted until the entire fork tail is proven.
 */
export function verifyForkRenumber({ upstream, upstreamSha, labelled, baseSha, headSha }) {
  const sources = new Map();
  const destinations = new Set();
  const forkSources = new Set();
  const result = { sources, destinations, forkSources, failure: null };
  const fail = (failure) => ({ ...result, failure });
  const reference = upstream ?? upstreamSha;
  if (!baseSha || !headSha || !reference) return result;
  const common = git('merge-base', baseSha, reference).trim();
  const prBase = git('merge-base', baseSha, headSha).trim();
  const commonPaths = migrationPaths(common);
  const basePaths = migrationPaths(baseSha);
  const headPaths = migrationPaths(headSha);
  const prPaths = prBase === baseSha ? basePaths : migrationPaths(prBase);
  const baseJournal = readJournal(baseSha, basePaths);
  const headJournal = readJournal(headSha, headPaths);
  const prJournal = prBase === baseSha ? baseJournal : readJournal(prBase, prPaths);
  for (const entry of baseJournal?.entries ?? []) {
    if (!commonPaths.has(sqlPath(entry))) forkSources.add(snapshotPath(entry.idx));
  }

  // Compare with the PR's own merge base for detection, so a stale ordinary append does not
  // look like a deletion of a migration added to the target after the PR branched.
  const missingForkSql = [...prPaths].some((path) => SQL_FILE_PATTERN.test(path)
    && !commonPaths.has(path) && !headPaths.has(path));
  const changedForkPosition = prJournal?.entries.some((entry, i) => !commonPaths.has(sqlPath(entry))
    && (headJournal?.entries[i]?.idx !== entry.idx || headJournal?.entries[i]?.tag !== entry.tag));
  if (!missingForkSql && !changedForkPosition) return result;
  if (!labelled || !upstream || !gitOk('merge-base', '--is-ancestor', upstream, headSha)
    || gitOk('merge-base', '--is-ancestor', upstream, baseSha)) {
    return fail('Fork migration renumber requires the upstream-merge label and newly imported upstream commits.');
  }

  const ancestorJournal = readJournal(common, commonPaths);
  const upstreamPaths = migrationPaths(upstream);
  const upstreamJournal = readJournal(upstream, upstreamPaths);
  if (!ancestorJournal || !baseJournal || !upstreamJournal || !headJournal) return fail('Cannot verify migration journals.');
  const prefix = ancestorJournal.entries;
  const hasPrefix = (entries, expected) => isDeepStrictEqual(entries.slice(0, expected.length), expected);
  if (!hasPrefix(baseJournal.entries, prefix) || !hasPrefix(upstreamJournal.entries, prefix)) {
    return fail('Base and upstream journals must extend the common upstream journal.');
  }
  const forkTail = baseJournal.entries.slice(prefix.length);
  const upstreamTail = upstreamJournal.entries.slice(prefix.length);
  // A journal may skip numbers: Paperclip's own does (0125 -> 0127, 0129 -> 0131, 0176 -> 0178), and its
  // runner orders by idx (packages/db/src/client.ts, listJournalMigrationEntries). So every tail entry needs
  // an idx above the one before it, named by its tag, and the fork tail shifts by upstream's idx distance.
  const lastCommonIdx = prefix.at(-1)?.idx ?? -1;
  const shift = (upstreamTail.at(-1)?.idx ?? lastCommonIdx) - lastCommonIdx;
  if (!upstreamTail.length || !forkTail.length) return fail('No new upstream migrations or no fork tail to renumber.');
  const increasing = (entries, after, valid) => entries.every((entry) => {
    const ok = Number.isInteger(entry.idx) && entry.idx > after && typeof entry.tag === 'string'
      && entry.tag.startsWith(`${numberPrefix(entry.idx)}_`) && valid(entry);
    after = entry.idx;
    return ok;
  });
  const validTail = (tail, paths) => {
    const addedSql = new Set([...paths].filter((path) => SQL_FILE_PATTERN.test(path) && !commonPaths.has(path)));
    return addedSql.size === tail.length && increasing(tail, lastCommonIdx, (entry) => addedSql.delete(sqlPath(entry)));
  };
  if (!validTail(forkTail, basePaths) || !validTail(upstreamTail, upstreamPaths)) {
    return fail('Migration journal tails do not match the SQL files added since common upstream ancestry.');
  }
  const { entries: upstreamEntries, ...upstreamHeader } = upstreamJournal;
  const { entries: headEntries, ...headHeader } = headJournal;
  if (!isDeepStrictEqual(upstreamHeader, headHeader) || !hasPrefix(headEntries, upstreamEntries)) {
    return fail('The upstream journal prefix must be preserved.');
  }
  const alteredUpstreamFiles = git('diff', '--name-only', '--no-renames', '--diff-filter=MDT', '-z', upstream, headSha, '--', MIGRATION_DIRECTORY)
    .split('\0').filter((path) => SQL_FILE_PATTERN.test(path) || SNAPSHOT_FILE_PATTERN.test(path));
  if (alteredUpstreamFiles.length) return fail(`Upstream migration files must be preserved: ${alteredUpstreamFiles.join(', ')}`);

  // An appended entry cannot make a fork snapshot eligible for pruning unless that entry
  // also has the expected journal index/tag and a corresponding SQL file.
  const lastUpstreamIdx = upstreamEntries.at(-1).idx;
  if (!increasing(headEntries.slice(upstreamEntries.length), lastUpstreamIdx,
    (entry) => SQL_FILE_PATTERN.test(sqlPath(entry)) && headPaths.has(sqlPath(entry)))) {
    return fail('Invalid merged migration journal tail.');
  }
  // prune:snapshots counts files, not journal entries (SQL-only migrations can lack snapshots).
  const presentSnapshots = headEntries.map((entry) => snapshotPath(entry.idx)).filter((path) => headPaths.has(path));
  const pruneBefore = presentSnapshots.length >= 5 ? presentSnapshots.at(-5) : null;
  const commonSnapshot = snapshotPath(lastCommonIdx);
  const upstreamSnapshot = snapshotPath(lastUpstreamIdx);
  let additions = commonPaths.has(commonSnapshot) && upstreamPaths.has(upstreamSnapshot)
    ? schemaAdditions(snapshotContent(readJson(common, commonSnapshot)), snapshotContent(readJson(upstream, upstreamSnapshot)))
    : [];

  let lastWhen = upstreamEntries.at(-1).when;
  const mappings = new Map();
  const missingSnapshots = new Map();
  for (const [i, entry] of forkTail.entries()) {
    const idx = entry.idx + shift;
    const tag = `${numberPrefix(idx)}${entry.tag.slice(4)}`;
    const shifted = headEntries[upstreamEntries.length + i];
    if (!shifted || !Number.isFinite(shifted.when) || !(shifted.when > lastWhen)
      || !isDeepStrictEqual(shifted, { ...entry, idx, tag, when: shifted.when })) {
      return fail(`Expected journal entry ${tag} in fork order, changing only idx/tag/when with a strictly increasing when.`);
    }
    lastWhen = shifted.when;
    const oldSql = sqlPath(entry);
    const newSql = sqlPath(shifted);
    if (headPaths.has(oldSql) || !headPaths.has(newSql) || upstreamPaths.has(newSql)
      || sqlHash(baseSha, oldSql) !== sqlHash(headSha, newSql)) {
      return fail(`Expected ${oldSql} to disappear and ${newSql} to have identical SQL bytes (SHA256).`);
    }
    const oldSnapshot = snapshotPath(entry.idx);
    const newSnapshot = snapshotPath(idx);
    if (!headPaths.has(newSnapshot)) {
      if (!basePaths.has(oldSnapshot)) continue; // An already absent snapshot has no source to preserve.
      missingSnapshots.set(oldSnapshot, newSnapshot);
      continue;
    }
    if (!basePaths.has(oldSnapshot) || upstreamPaths.has(newSnapshot)) {
      return fail(`Expected ${oldSnapshot} to shift to ${newSnapshot}, changing only id/prevId and exact upstream schema additions.`);
    }
    mappings.set(oldSnapshot, newSnapshot);
  }

  // Only after checking every shifted journal entry and SQL hash, consider consolidation
  // as a separate exception to normal pruning. Retained pre-upstream snapshots must be
  // unchanged base files, and the only snapshot beyond upstream must be the newest fork one.
  const unprunable = [...missingSnapshots.values()].find((path) => !pruneBefore || path >= pruneBefore);
  const consolidated = Boolean(unprunable);
  if (consolidated) {
    const latestUpstream = [...upstreamPaths].filter((path) => SNAPSHOT_FILE_PATTERN.test(path)).sort().at(-1);
    const newest = snapshotPath(forkTail.at(-1).idx + shift);
    const extraSnapshots = [...headPaths].filter((path) => SNAPSHOT_FILE_PATTERN.test(path) && !upstreamPaths.has(path));
    if (!latestUpstream || newest <= latestUpstream || basePaths.has(newest)
      || mappings.size !== 1 || mappings.get(snapshotPath(forkTail.at(-1).idx)) !== newest
      || extraSnapshots.filter((path) => path > latestUpstream).length !== 1) {
      return fail(`Missing shifted snapshot ${unprunable}; fewer than five newer snapshots remain.`);
    }
    const alteredRetained = extraSnapshots.find((path) => path <= latestUpstream && (!basePaths.has(path) || blob(baseSha, path) !== blob(headSha, path)));
    if (alteredRetained) return fail(`Consolidation must preserve retained base snapshot bytes: ${alteredRetained}.`);
    const previous = readJson(upstream, latestUpstream);
    if (typeof previous.id !== 'string' || readJson(headSha, newest).prevId !== previous.id) {
      return fail(`Consolidated snapshot ${newest} must chain to upstream snapshot ${latestUpstream}.`);
    }
    if (!commonPaths.has(commonSnapshot)) return fail('Cannot verify exact upstream schema additions for consolidation.');
    additions = schemaAdditions(snapshotContent(readJson(common, commonSnapshot)), snapshotContent(previous));
  }
  for (const [oldSnapshot, newSnapshot] of mappings) {
    if (!shiftedSnapshotEqual(readJson(baseSha, oldSnapshot), readJson(headSha, newSnapshot), additions, !consolidated)) {
      return fail(`Expected ${oldSnapshot} to shift to ${newSnapshot}, changing only id/prevId and exact upstream schema additions.`);
    }
  }
  // A consolidated-away source is covered, but has no rename destination.
  for (const [source, destination] of missingSnapshots) mappings.set(source, consolidated ? null : destination);
  const mappedDestinations = new Set([...mappings.values()].filter((path) => headPaths.has(path)));
  for (const path of mappings.keys()) {
    if (headPaths.has(path) && !upstreamPaths.has(path) && !mappedDestinations.has(path)) {
      return fail(`Unshifted fork snapshot still exists: ${path}`);
    }
  }
  const topLevelMigrationFailure = verifyTopLevelStatementMigrations(headSha, headPaths, headJournal);
  if (topLevelMigrationFailure) return fail(topLevelMigrationFailure);
  for (const [source, destination] of mappings) {
    sources.set(source, destination);
    if (mappedDestinations.has(destination)) destinations.add(destination);
  }
  return { ...result, shift, count: forkTail.length, upstreamSqlPaths: upstreamTail.map(sqlPath) };
}

export function checkSnapshotPreservation(changes, { upstream = null, upstreamSha = upstream, labelled = false, baseSha = null, headSha = null } = {}) {
  const removed = changes.filter((change) => (change.status === 'D' || change.status.startsWith('R'))
    && SNAPSHOT_FILE_PATTERN.test(change.path));
  const renumber = verifyForkRenumber({ upstream, upstreamSha, labelled, baseSha, headSha });
  if (renumber.failure) return { passed: false, message: renumber.failure };
  if (removed.length === 0 && !renumber.shift) return { passed: true, message: 'No migration snapshot is deleted or renamed.' };
  const describe = (change) => change.status === 'D' ? `deleted ${change.path}` : `renamed ${change.path} -> ${change.newPath}`;
  const exempt = labelled && upstream !== null;
  const gapOf = (change) => {
    if (!exempt) return 'no upstream exception';
    if (renumber.sources.has(change.path)) return null;
    if (renumber.forkSources.has(change.path)) return 'fork snapshot has no verified renumber destination';
    const source = upstreamRemovalGap(change.path, upstream, baseSha);
    if (source !== null || change.status === 'D') return source;
    if (renumber.destinations.has(change.newPath)) return null;
    return upstreamDestinationGap(change, upstream, headSha);
  };
  const gaps = new Map(removed.map((change) => [change, gapOf(change)]));
  const blocked = removed.filter((change) => gaps.get(change) !== null);
  if (blocked.length === 0) {
    return {
      passed: true,
      forkRenumber: Boolean(renumber.shift),
      message: [renumber.shift
        ? `Upstream merge: verified all ${renumber.count} fork migrations shifted by ${renumber.shift}; remaining snapshot removals follow upstream.`
        : 'Upstream merge: upstream itself deleted these same snapshots (same blob), and each rename lands on upstream\'s own file, so the PR follows upstream:',
        ...removed.map((change) => `- ${renumber.shift ? `removed ${change.path}` : describe(change)}`)].join('\n'),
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
        ? 'This PR imports upstream, but the removal does not match upstream or a verified fork renumber, so the exception does not cover it.'
        : `An upstream merge (label ${UPSTREAM_MERGE_LABEL}, bringing upstream commits the base lacks) may drop the snapshots upstream removed.`,
    ].join('\n'),
  };
}

export function eventLabels() {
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
  const result = checkSnapshotPreservation(changes, { upstream, upstreamSha, labelled, baseSha, headSha });
  if (result.passed) {
    console.log(result.message);
    if (result.forkRenumber && process.env.GITHUB_OUTPUT) {
      appendFileSync(process.env.GITHUB_OUTPUT, 'fork_renumber=true\n');
    }
    return;
  }
  console.error(`::error title=Migration snapshots must not be deleted or renamed::${escapeWorkflowCommand(result.message)}`);
  console.error(result.message);
  process.exit(1);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main();
