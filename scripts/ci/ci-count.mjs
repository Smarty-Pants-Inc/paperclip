#!/usr/bin/env node
/**
 * ci-count.mjs: which red tests of a full run belong to the change under test?
 *
 * The line itself has red tests. This job reads every failed job of the run, takes each failing title with its
 * error, and compares them with scripts/ci/known-reds.json:
 *   standing      same title, error and assertion on the line's own full run; a changed error belongs to the change
 *   intermittent  red by chance; the whole title (with its file), the error AND the failing line of the test have to match.
 *                 runs lists failing run IDs, count is its length, observedRuns lists runs that showed the file.
 *                 reviewOnly records history without excusing the failure, in particular for message delivery.
 *                 tracking links a suspected product failure to its work item in the internal count report.
 *   byDesign      red on purpose; matched the same way, and the named twin has to be green in this run
 *   open          same failure in every run of the ten-run window; report it separately unless its file changed
 *   jobs          steps that are red without a test title; every error in the step has to be a named one
 *   unhandled     errors outside any test that Vitest reports on the line's own full run
 *   summaryJobs   jobs that only repeat the result of others
 * Whatever is left is the change's own until a person has read it. A job that was cut off, or a log that is missing,
 * gives no verdict at all: an unread result is never a green one. Every command of a failed job has to account for its
 * own exit: a known red in one never covers a start that failed in another.
 *
 * Usage: node scripts/ci/ci-count.mjs --run ID [--repo OWNER/REPO] [--pr N] [--line BRANCH] [--base REF] [--root CHECKOUT] [--out FILE] [--post CONTEXT]
 * --learn FILE writes the run's own reds as the new `standing` (only from a run of the line itself, read by a person).
 * Needs `gh` with a token that may read Actions; --post also needs statuses: write.
 */
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import * as selector from './near-suites.mjs';
import { offByList, unitTestFiles } from './unit-gate.mjs';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join, posix } from 'node:path';
import { promisify, parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const SELF = /^Count of own reds$/;
// A cancelled job may never reach a runner. Do not discard it as an unrelated commit check.
const isJob = job => !['success', 'failure'].includes(job.conclusion) || job.labels?.length || job.steps?.length;
const JOURNEYS = /(?:^| \/ )fork journeys \(own server\)(?: \/ e2e native(?: \(\d+\/\d+\))?)?$/;
const JOURNEY_CONFIGS = JSON.parse(readFileSync(new URL('../../tests/e2e/native-configs.json', import.meta.url), 'utf8'))
  .configs.filter(entry => entry.journeys).map(entry => entry.config);
const GATE = /^(?:suite \/ )?Full-suite plan$/;
const BROWSER = /^tests\/e2e\/.+\.(?:spec|journey|config)\.ts$/;
const PLAN = 'ci-count: browser plan ';
const changesGate = file => /^\.github\/workflows\/(?:count-start|fix-line-ci|e2e-native)\.yml$/.test(file);

// Count the CI inventory even when the reader runs locally. The gate program and the lists are from the line.
function disabledTests() {
  const read = path => JSON.parse(readFileSync(new URL(path, import.meta.url), 'utf8'));
  const lists = { ...read('./unit-tests-off.json'), ui: read('../../ui/unit-tests-off.json') };
  return new Set(offByList([...unitTestFiles(), ...Object.entries(lists).flatMap(([dir, files]) => files.map(f => dir + '/' + f))]));
}

// The base gate and the trusted reader independently compute this exact line. A change to the gate itself runs full.
export function browserPlan(pr) {
  if (!pr || pr.fullCi !== false || ![pr.base, pr.head].every(sha => /^[0-9a-f]{40}$/.test(sha))
    || !Array.isArray(pr.files) || (pr.changedPaths ?? pr.files).some(changesGate)) return null;
  const files = pr.files.filter(file => BROWSER.test(file)).sort();
  return { base: pr.base, head: pr.head, shards: 'skip', journeys: files.length ? 'changed' : 'skip', files };
}

function confirmedPlan(jobs, pr) {
  const gates = jobs.filter(job => GATE.test(job.name));
  if (!pr || gates.length !== 1 || gates[0].conclusion !== 'success') return null;
  const log = strip(gates[0].log ?? '');
  const lines = log.split(/\r?\n/).filter(line => line.startsWith(PLAN));
  if (lines.length !== 1) return null;
  // A signer may have the current base. The checkout of the called workflow records the tested merge.
  const merge = /^Uses: \S+\/fix-line-ci\.yml@refs\/pull\/\d+\/merge \(([a-f0-9]{40})\)\r?$/m.exec(log);
  const checkout = /^HEAD is now at ([a-f0-9]{7,40}) Merge ([a-f0-9]{40}) into ([a-f0-9]{40})\r?$/m.exec(log);
  if (checkout && (!merge?.[1].startsWith(checkout[1]) || checkout[2] !== pr.head)) return null;
  const plan = browserPlan({ ...pr, base: checkout?.[3] ?? pr.base });
  return plan && lines[0] === PLAN + JSON.stringify(plan) ? plan : null;
}

// Read the hosted fallback matrices beside the trusted reader,
// not the workflow under test, the unscaled task matrix or the denominators of the jobs that survived.
function workflowJobs() {
  const workflow = readFileSync(new URL('../../.github/workflows/fix-line-ci.yml', import.meta.url), 'utf8');
  return workflow.split(/^  (?=\w+:$)/m);
}

function saveJobName(blocks) {
  const block = blocks.find(text => text.startsWith('save_runner_builds:'));
  const name = /^    name: (.+)$/m.exec(block)?.[1];
  if (!name) throw new Error('Missing job save_runner_builds');
  return name;
}

function expectedLanes(blocks, log, pr, selected, plan) {
  const ids = ['general_tests', 'verify_paperclip_runner', 'verify_serialized_server', 'verify_runner_e2e_support', 'sandbox_provider_tests'];
  const lanes = ['policy', 'Build', 'Typecheck + Release Registry', 'Docker context integrity', 'Canary Dry Run'];
  if (!pr) lanes.push(saveJobName(blocks));
  if (!plan) {
    const block = blocks.find(text => text.startsWith('e2e_shards:'));
    const shards = JSON.parse(/^        shard: (\[.+\])$/m.exec(block)?.[1] ?? '[]');
    if (!shards.length || shards.some((n, i) => n !== i + 1)) throw new Error('Missing browser matrix');
    for (const n of shards) lanes.push(`e2e shard (${n}/${shards.length})`);
  }
  // Only the two variable matrices shrink. Recreate them with the trusted selector,
  // using the gate's machine totals, never the list of jobs that happened to run.
  let near;
  if (selected) {
    const totals = [...log.matchAll(/^Machines: (\d+) for the server and the workspaces, (\d+) for the Runner\.\r?$/gm)];
    if (!pr || totals.length !== 1) throw new Error('Missing or ambiguous selected job plan');
    const paths = pr.changedPaths ?? pr.files;
    const runnerChanged = paths.some(file => /^packages\/(?:paperclip-runner|paperclip-eval-kernel|shared)\//.test(file));
    // Older selectors always include workspace B and ignore the third argument.
    const packagesChanged = paths.some(file => selector.PACKAGES?.test(file));
    const matrix = counts => selector.matrices(counts, runnerChanged, packagesChanged);
    const fixed = matrix({ server: 0, native: 0 });
    const server = Number(totals[0][1]) - fixed.near_general.length;
    const native = Number(totals[0][2]) - fixed.near_runner.length;
    if (server < 1 || server > 18 || native < 1 || native > 24) throw new Error('Invalid selected job totals');
    const selectedJobs = matrix({ server, native });
    near = { general_tests: selectedJobs.near_general, verify_paperclip_runner: selectedJobs.near_runner };
  }
  return lanes.concat(ids.flatMap(id => {
    const block = blocks.find(text => text.startsWith(id + ':'));
    const name = /^    name: (.+)$/m.exec(block)?.[1];
    if (!name) throw new Error(`Missing job ${id}`);
    if (id === 'sandbox_provider_tests') return [name];
    const label = /\$\{\{ matrix\.(\w+) \}\}/.exec(name);
    const hosted = /^      matrix: .*?needs\.gate\.outputs\.runner == 'ubuntu-latest' && '([^']+)'/m.exec(block);
    if (!label || !hosted) throw new Error(`Missing hosted matrix for ${id}`);
    const include = near?.[id] ?? JSON.parse(hosted[1]).include;
    if (!include?.length || include.some(row => !row[label[1]])) throw new Error(`Missing lanes for ${id}`);
    return include.map(row => name.replace(label[0], row[label[1]]));
  }));
}

// A selected file needs a result, not just a mention, an all-skipped row or another file in the same shard.
function countServer(jobs, didRun, skipped, changed, verdict, pr, off, full, plan, event) {
  const gate = jobs.find(job => GATE.test(job.name) && job.conclusion === 'success');
  const log = strip(gate?.log ?? '');
  const lines = [...log.matchAll(/^ci-count: server plan (.+)$/gm)];
  const announced = /^(\d+) server test files are near the change or always run; (\d+) wait for the landing/m.exec(log);
  const whole = /^The whole suite runs: .+/m.test(log);
  if (full) {
    try {
      const blocks = workflowJobs();
      verdict.verifiedSkippedJobIds = verifiedSkippedJobIds(jobs, pr, event, blocks);
      // The job loop reports stopped and unfinished jobs. Missing and skipped jobs are silent.
      const present = new Set(jobs.filter(job => job.conclusion !== 'skipped' || verdict.verifiedSkippedJobIds.includes(job.id))
        .map(job => job.name.replace(/^suite \/ /, '')));
      const expected = expectedLanes(blocks, log, pr, Boolean(lines.length || announced), plan);
      for (const lane of expected) {
        if (!present.has(lane)) verdict.unread.push(`${lane}: no finished job`);
      }
    } catch (error) {
      verdict.unread.push(`Unreadable job plan: ${error.message}`);
    }
  }
  if (!lines.length) {
    if (announced || (pr && !whole)) verdict.unread.push('Missing server test inventory');
    return;
  }
  if (whole || pr?.fullCi || (pr?.changedPaths ?? pr?.files)?.some(changesGate)) {
    verdict.unread.push('Unexpected server selection in a full run');
    return;
  }
  try {
    const rows = lines.map(([, json]) => JSON.parse(json));
    const { chosen, held } = rows[0];
    const files = rows.flatMap(row => row.files);
    if (!Number.isSafeInteger(chosen) || chosen < 1 || !Number.isSafeInteger(held) || held < 0
      || (announced && (Number(announced[1]) !== chosen || Number(announced[2]) !== held))
      || rows.some(row => row.chosen !== chosen || row.held !== held || !Array.isArray(row.files))
      || files.length !== chosen || new Set(files).size !== chosen || files.some(file => !file.startsWith('server/'))) {
      throw new Error('incomplete inventory');
    }
    const reasons = JSON.parse(readFileSync(new URL('./server-skip-reasons.json', import.meta.url), 'utf8'));
    const omitted = [], excused = [], missing = [];
    let reallyRun = 0;
    for (const file of files) {
      if (off.has(file)) omitted.push(file + ': switched off on the base');
      else if (!/^server\/(?:src\/.+\.test\.ts|scripts\/.+\.test\.mjs)$/.test(file)) omitted.push(file + ': outside the server lanes');
      else if (didRun(file)) reallyRun++;
      else if (skipped.has(file) && !changed.has(file) && reasons[file]?.trim()) excused.push(file + ': ' + reasons[file]);
      else missing.push(file);
    }
    verdict.server = { chosen: chosen - omitted.length, held, reallyRun, missing, omitted, excused };
    for (const file of missing) if (!verdict.notRun.includes(file)) verdict.notRun.push(file);
  } catch {
    verdict.unread.push('Incomplete server test inventory or base lists');
  }
}

const ENDED = /^ci-count: (.+) ended with (\d+)$/gm;
const strip = (text) => text.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z ?/gm, '');
/** One spelling for a title: single spaces, no line numbers, no durations. */
export const plain = (title) => title.replace(/\s+/g, ' ').replace(/:\d+:\d+(?= ›)/, '').replace(/ \((?:retry #\d+|[\d.]+m?s)\)/g, '').trim();
/** The made-up parts of a temporary path; what the path names stays: /tmp/#/t/native-restart-#/idle-close-state/#/runner. */
const tempPath = (path) => path.split('/').map((part) => part.replace(/^pv-.*/, '#').replace(/-([A-Za-z0-9]{6})$/, (suffix, id) => /[A-Z0-9]/.test(id) ? '-#' : suffix)).join('/');
const MADE_UP = /[0-9a-f]{8}-[0-9a-f-]{27}|\b[0-9a-f]{12,}\b|\d{4}-\d\d-\d\dT[\d:.]+Z?|\d+(?:\.\d+)?/g;
/**
 * Errors differ in ids, times and paths between runs; compare what is left. What a test expected keeps its numbers, and a
 * length says on which side it missed: 15 of 16 calls may be a slow machine, 17 of 16 is a call that ran twice.
 */
const legacyShape = (error) => {
  const text = error.replace(/\/tmp\/[^\s'"`]+/g, tempPath).replace(/\s+/g, ' ').trim();
  const [, seen, wanted] = /^(.*?Error: expected\b.*?)( (?:not )?to (?:be|have|deeply|equal|match|contain|include)\b.*)$/.exec(text) ?? [null, text, ''];
  return seen.replace(MADE_UP, '#') + wanted
    .replace(/( to have a length of (\d+) but got )\+?(\d+)/, (_, words, want, got) => `${words}${Number(got) < Number(want) ? 'fewer' : 'more'}`)
    .replace(MADE_UP, (found) => (/^\d{1,4}$/.test(found) ? found : '#'));
};
/** Legacy patterns only for job-level and unhandled errors, not named tests. */
const covers = (row, error) => new RegExp(row.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/#/g, '[#\\d.]+')).test(legacyShape(error));

// Unlike the old pattern rows, a standing error is not a substring or a number wildcard.
// Keep both sides of assertions (including response codes, counts and signs).
export const errorShape = (text) => text.replace(/\/tmp\/[^\s'"`]+/g, tempPath)
  .replace(/\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b/gi, '<id>')
  .replace(/\b\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z\b/g, '<time>')
  .replace(/\bvt-\d+:resume:/g, 'vt-<pid>:resume:')
  .replace(/\b(trying again at )\d{1,2}:\d\d [AP]M\b/gi, '$1<time>')
  .replace(/(\/(?:sessions|bundles)\/)[0-9a-f]{32,}\b/g, '$1<digest>')
  .replace(/^(AssertionError: )[0-9a-f]{6}( succeeded - session=)/, '$1<id>$2')
  .replace(/\s+/g, ' ').trim();

// Keep the line number first: line-reds strips it to compare moved assertions.
const LOCATION = /^\d+: (?!\/|\.\.\/)[^:\s]+\.[cm]?[jt]sx?:\d+(?:: |$)/;
const hasEvidence = row => LOCATION.test(row.at ?? '');
export const failureKey = ({ title, error, at, file }) => error?.trim()
  ? JSON.stringify([file ?? '', plain(title), errorShape(error), at ?? '']) : null;

// Only the strict reader grants exemptions. A missing source location cannot match one.
const keyFor = ({ title, file }, shown) => hasEvidence(shown) ? failureKey({ title, file, ...shown }) : null;

// A clipped object or a generic assertion heading can describe many different faults.
// Compare the diff too, without copying its contents into the checked-in list.
const fingerprint = (text) => createHash('sha256').update(errorShape(text)).digest('hex').slice(0, 20);

const ERROR_LINE = /(?:^|\s)(?:\w*Error\b|Error:|Test timeout|expected |Hook timed out|Unhandled)/;
/** What Playwright prints under an error to explain it. Any other paragraph there is an error of its own ("Tearing down ... exceeded"). */
const DETAIL = /^(?:Error Context|attachment #|Call [Ll]og|(?:Locator|Expected|Received|Timeout)\b[^:]{0,40}:(?!\S)|Usage|Retry #|expect\((?:received|locator)\)|at |- |tests\/|─|>|\||\d+ \|)/;
/** A changed file with tests, and the ones among them whose run no log shows: Cargo, Python and Go print no path here. */
export const holdsTests = (file) => /\.(?:test|spec|journey)\.[cm]?[jt]sx?$|\.rs$|(?:^|\/)(?:test_[^/]*|[^/]*_test)\.(?:py|go)$|(?:^|\/)tests?\/.*\.(?:py|go|sh|bats)$/.test(file);
const COMMON = /\b(?:to[A-Z]\w*|expect|locator|failed|AssertionError|TypeError|Error|expected|received|to|be|not|have|deeply|equal|a|length|of|but|got|Object|is|equality|Test|timed|out|in|ms|less|greater|than|null|undefined|true|false)\b|[\W_]/g;

/** Does the row say more than "something was not as expected"? */
export const telling = (row) => (row.at ?? '').replace(LOCATION, '').replace(/\.(?:not\.)?to\w+\([^)]*\);?|\bawait\b|\s/g, '').length >= 8 || Boolean(row.error && legacyShape(row.error.split(' | detail ')[0]).replace(COMMON, '').length >= 6);

/** `dirs` maps a package name to its folder. Vitest prints the project and a path inside it, or a path below the folder it runs in. */
const placed = (project, path, root, dirs) => (dirs[project] !== undefined ? [dirs[project], path] : [root, path]).filter(Boolean).join('/');

// Vitest reports paths relative to the project. Node and Playwright also print
// absolute checkout paths. Never turn a path outside the checkout into a basename.
const checkout = fileURLToPath(new URL('../../', import.meta.url));
function repositoryPath(path, dir = '') {
  if (path.startsWith('file:')) {
    try { path = fileURLToPath(path); } catch { return ''; }
  }
  if (path.startsWith('/')) {
    path = path.startsWith(checkout) ? path.slice(checkout.length)
      : path.replace(/^\/home\/runner\/work\/[^/]+\/[^/]+(?:\/|$)/, '');
  } else path = posix.join(dir, path);
  path = posix.normalize(path);
  return /^(?:\/|\.\.(?:\/|$)|\.$)/.test(path) ? '' : path;
}

function assertionSite({ site, frame, error }, browser) {
  // A whole-test timeout belongs to the test declaration, not the next teardown error.
  if (browser && site === undefined && !frame && /^Test timeout /.test(error)) {
    const declared = / › (\S+):(\d+):(\d+) ›/.exec(browser[1]);
    const path = declared && repositoryPath(declared[1]);
    return path ? declared[2] + ': ' + path + ':' + declared[3] : '';
  }
  if (!site || (frame && frame[1] !== site.line)) return '';
  return site.line + ': ' + site.path + ':' + site.column + (frame ? ': ' + plain(frame[2]) : '');
}

/**
 * Failing titles of one job's log, each with its file and every error under it: its text and the line of the test it stands on.
 * A single heading can cover several errors, including one after a Vitest code frame.
 */
export function readFailures(log, dirs = {}) {
  const lines = strip(log).split('\n');
  const found = new Map();
  let root = '';
  let suites = false;
  const heading = /^\s*FAIL\s|^\s+\d+\) \[|^✖ /;
  const stackLine = /^\s*(?:❯|at)\s+/;
  const errorsAfter = (index, browser, dir) => {
    const errors = [];
    let open = null;
    let source;
    let collecting = false;
    let inCause = false;
    // A rendered value can span hundreds of lines. Stop at report boundaries,
    // not a line budget, and keep looking for nested causes after a stack.
    for (let next = index + 1; next < lines.length; next += 1) {
      const line = lines[next];
      if (heading.test(line)) { if (errors.length || browser) break; continue; }
      // After a failure with no code frame, the job summary can repeat a
      // different test's diff. It is not part of the last error.
      if (!browser && /^\s*(?:⎯{3,}|##\[error\]|test at |\[check:static\] --- )/.test(line)) break;
      if (browser && /^\s+\d+ (?:failed|flaky|passed|skipped|did not run|interrupted)\b|^##\[/.test(line)) break;
      // After the stack or frame, only a standalone error can start another
      // report. Keep "Caused by:" with its parent and ignore numbered source.
      const starts = browser
        ? /^ {4}\S/.test(line) && !DETAIL.test(line.trim()) && (!lines[next - 1].trim() || /^ {4}\w*Error\b/.test(line))
        : errors.length
          // An Error with no message prints only its name, then the stack.
          ? !collecting && (/^\s*\w*Error(?: \[\w+\])?:/.test(line)
              || (/^\s*\w*Error\s*$/.test(line) && stackLine.test(lines[next + 1])))
          : next < index + 30 && ERROR_LINE.test(line);
      if (starts) {
        const raw = line.trim();
        const normalized = errorShape(raw);
        const text = normalized.length > 300 ? normalized.slice(0, 300) + ' … ' + fingerprint(raw) : normalized;
        // "toBeVisible() failed", then "element(s) not found": one error in two lines. Every other line starts one of its own,
        // and an error without a code frame cannot match a row with an assertion.
        if (browser && open && /^Error: element\(s\) not found/.test(text)) open.error = `${open.error} | ${text}`.slice(0, 400);
        else {
          errors.push(open = { error: text, detail: [] });
          inCause = false;
          source = null;
          collecting = true;
        }
        continue;
      }
      if (!open) continue;
      if (/^\s*Caused by:/.test(line)) {
        inCause = true;
        collecting = true;
      }
      const stack = stackLine.test(line);
      const frame = /^\s*>?\s*(\d+)\s*\|\s*(.*)$/.exec(line);
      if (stack || frame || /^\s*\|\s*\^/.test(line)) collecting = false;
      if (open && /^\s*Test Files\s+\d+ failed/.test(line)) collecting = false;
      // Preserve multiline values, not just the +/- headings. Do not include
      // browser attachments or elapsed call-log timings in the comparison.
      if (browser && /^\s*(?:Call [Ll]og|Error Context|attachment #)/.test(line)) collecting = false;
      if (collecting && line.trim()) open.detail.push(line);
      if (inCause) continue;
      // Vitest prints the location before the frame; Playwright prints the full
      // stack after it. Never substitute a later caller for an unreadable site.
      if (stack && open.site === undefined) {
        if (browser && /^\s*at \S+\.[cm]?[jt]sx?:\d+\s*$/.test(line)) continue;
        const site = /(?:^|[\s(])([^\s()]+\.[cm]?[jt]sx?):(\d+):(\d+)\)?\s*$/.exec(line);
        const path = site && repositoryPath(site[1], dir);
        open.site = path ? { path, line: site[2], column: site[3] } : null;
      }
      if (frame) source = frame;
      if (source && /^\s+\|\s+\^/.test(line)) {
        open.frame = source;
        if (!browser && !open.site) open.site = null;
        source = null;
      }
    }
    return errors.length ? errors : [{ error: '', at: '' }];
  };
  lines.forEach((line, index) => {
    root = runRoot(line) ?? root;
    suites = /^⎯+ Failed (Suites|Tests) \d+ ⎯+$/.exec(line.trim())?.[1].startsWith('S') ?? suites;
    // Vitest: " FAIL  project  file > suite > title", or " FAIL  project  file [ file ]" for a file that did not load.
    const vitest = /^\s*FAIL\s+((?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+)\s+(?:>.*|\[ .* \]))\s*$/.exec(line);
    // Playwright: "  1) [chromium] › file:10:3 › title ──".
    const browser = /^\s+\d+\) (\[[^\]]+\] › (\S+?)(?::\d+:\d+)? › .*?)\s*─*$/.exec(line);
    // node --test prints the file with the title only in its own list.
    const node = /^✖ (?!failing tests)(.+?) \([\d.]+ms\)$/.exec(line);
    const hit = vitest ?? browser ?? node;
    if (!hit) return;
    const title = plain(hit[1]);
    // Node's "test at" path is package-relative. The stack names the file from the checkout.
    let nodePath = node && /^test at (.+):\d+:\d+$/.exec(lines[index - 1] ?? '')?.[1];
    if (nodePath) {
      for (const frame of lines.slice(index + 1, index + 70)) {
        if (heading.test(frame)) break;
        const url = /(file:\/\/\/[^\s()]+):\d+:\d+/.exec(frame)?.[1];
        const path = url && repositoryPath(url);
        if (path?.endsWith('/' + nodePath)) { nodePath = path; break; }
      }
    }
    const file = vitest ? placed(vitest[2], vitest[3], root, dirs) : browser ? browser[2] : nodePath || '';
    const dir = vitest ? dirs[vitest[2]] ?? root : '';
    const errors = errorsAfter(index, browser, dir).map(({ error, detail, site, frame }) => ({
      error: detail?.some(line => !/^\s*(?:[-+] (?:Expected|Received):?|\+ actual - expected)\s*$/.test(line))
        ? error + ' | detail ' + fingerprint(detail.join('\n')) : error,
      at: assertionSite({ site, frame, error }, browser),
    }));
    // Node repeats a name in a short summary, without an error. Do not let that
    // summary erase a real failure; a missing error in a test report stays unknown.
    const key = JSON.stringify([file, title]);
    // The first Node summary has no path. Replace it with the detailed
    // report, but never merge reports from different packages.
    if (node && nodePath) found.delete(JSON.stringify(['', title]));
    const prior = found.get(key);
    if (node && prior && !nodePath && !errors[0].error) return;
    const before = prior?.errors.filter(shown => !node || shown.error) ?? [];
    const all = [...before, ...errors];
    found.set(key, { title, file, error: all[0].error, errors: all, suite: Boolean(prior?.suite || (vitest && suites)) });
  });
  return [...found.values()];
}

/** Folder a Vitest command runs in, from its own headline, below the checkout. */
function runRoot(line) {
  const hit = /^\s*RUN\s+v\S+\s+(\/\S+)/.exec(line);
  return hit ? repositoryPath(hit[1]) : undefined;
}

/** Test files of which at least one test ran in this log. A file whose tests were all skipped is not among them. */
export function filesRun(log, dirs = {}, skipped = new Set(), complete = new Map(), browserPassed = new Set()) {
  const ran = new Set();
  let root = '';
  let step = '';
  let named = [];
  for (const line of strip(log).split('\n')) {
    if (/^##\[group\]Run /.test(line)) { step = 'text'; named = []; }
    if (step === 'text') {
      named.push(...(line.match(/[\w./*-]+\.test\.m?js\b/g) ?? []).map((path) => path.replace(/^\.\//, '')));
      if (/^##\[endgroup\]/.test(line)) step = 'output';
    }
    root = runRoot(line) ?? root;
    // context.skip() can produce a tick. A failed beforeAll can produce an arrow with every case skipped.
    const vitest = /^\s*([✓❯✘×↓])\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) \((\d+) tests?([^)]*)\)/.exec(line);
    if (vitest) {
      const [, mark, project, name, total, detail] = vitest;
      const file = placed(project, name, root, dirs);
      const count = Number(/(\d+) skipped/.exec(detail)?.[1] ?? 0);
      if (count && count === Number(total)) skipped.add(file);
      else if (mark !== '↓' && Number(total) > count) ran.add(file);
      // A partial file cannot prove that a counterpart passed or that an open failure cleared.
      const allPassed = mark === '✓' && Number(total) > 0 && !detail;
      complete.set(file, allPassed && complete.get(file) !== false);
    }
    const browser = /^\s*[✓✘]\s+\d+ \[[^\]]+\] › (\S+?):\d+:\d+ › /.exec(line);
    if (browser) {
      ran.add(browser[1]);
      if (line.trimStart().startsWith('✓')) browserPassed.add(plain(line.slice(line.indexOf('['))));
    }
    // Node doesn't say which file a result belongs to: only a step that names exactly one file proves that it ran.
    const [only, ...others] = new Set(named);
    if (/^ℹ pass [1-9]/.test(line) && only && !others.length && !only.includes('*')) ran.add(only);
  }
  return ran;
}

/**
 * The red parts of a job's log that have an exit of their own: every step; in it every command that ends with
 * "ci-count: NAME ended with N"; and every child of the Runner's static checks, which starts with "--- NAME (1.2s, exit=N) ---".
 */
export function redParts(log) {
  const parts = [];
  for (const step of strip(log).split(/^(?=##\[group\]Run )/m)) {
    const name = (/^##\[group\]Run (.*)/.exec(step)?.[1] ?? 'set-up').slice(0, 80);
    const ends = [...step.matchAll(ENDED)];
    const starts = [...step.matchAll(/^\S+ --- (.+) \([\d.]+s, exit=(\d+)\) ---$/gm)];
    let from = 0;
    for (const mark of ends) {
      if (mark[2] !== '0') parts.push({ name: mark[1], text: step.slice(from, mark.index) });
      from = mark.index + mark[0].length;
    }
    starts.forEach((mark, index) => { if (mark[2] !== '0') parts.push({ name: mark[1], text: step.slice(mark.index, starts[index + 1]?.index) }); });
    if (!ends.some((mark) => mark[2] !== '0') && !starts.some((mark) => mark[2] !== '0') && /^##\[error\]/m.test(step)) parts.push({ name, text: step });
  }
  return parts;
}

/** Errors outside any test: every one that Vitest puts under a banner of its own, and what its or Playwright's total names beyond them. */
export function outsideErrors(log) {
  const lines = strip(log).split('\n');
  const errors = lines.flatMap((line, index) => (/^⎯{2,} [A-Z][\w ]*(?:Error|Exception|Rejection) ⎯{2,}$/.test(line.trim())
    ? [lines.slice(index + 1, index + 6).find((next) => next.trim())?.trim().slice(0, 300) ?? 'no text'] : []));
  const total = lines.reduce((sum, line) => sum + Number(/^\s+Errors\s+(\d+) errors?$/.exec(line)?.[1] ?? 0), 0);
  if (total > errors.length) errors.push(`${total - errors.length} more in Vitest's total than were read`);
  return [...errors, ...lines.filter((line) => /^\s+\d+ errors? (?:was|were) not a part of any test/.test(line)).map((line) => line.trim())];
}

/** The annotated error lines of a job, for jobs that fail without a test title. */
export const jobErrors = (log) => [...new Set(strip(log).split('\n').filter((line) => /^##\[error\]/.test(line)).map((line) => line.slice(9).trim()))];

/** A row that can't tell faults apart would wave through a new one: refuse the whole list. */
export function checkKnown(known) {
  for (const row of known.standing ?? []) {
    if (!row.title?.trim() || !row.error?.trim() || !hasEvidence(row)) throw new Error('Missing error or source location: ' + row.title);
  }
  if (known.open?.length) {
    const window = new Set(known.openRuns);
    if (window.size !== 10 || known.openRuns.length !== 10 || !known.openRuns.every(id => Number.isSafeInteger(id) && id > 0)) {
      throw new Error('Expected ten distinct whole runs for open failures');
    }
    for (const row of known.open) {
      if (!row.file?.trim() || !row.title?.trim() || !row.error?.trim() || !hasEvidence(row)
        || !Array.isArray(row.runs) || row.runs.length !== window.size || new Set(row.runs).size !== window.size
        || !row.runs.every(id => window.has(id))) throw new Error('Incomplete open evidence: ' + row.title);
    }
  }
  const exceptions = [...(known.intermittent ?? []).filter(row => !row.reviewOnly), ...(known.byDesign ?? [])];
  const loose = exceptions.filter(row => !row.title || !row.error || !hasEvidence(row) || /length of #|to deeply equal \{[^}]*: #/.test(row.error) || !telling(row));
  if (loose.length) throw new Error(`Rows that would cover other faults too: ${loose.map((row) => `${row.title}: ${row.error ?? 'no error'}`).join('; ')}`);
  return known;
}

// A skipped job has no log of its own. Require independent evidence from this same tested merge.
function verifiedSkippedJobIds(jobs, pr, event, blocks) {
  // The CLI sees the reusable workflow prefix. The signer already removed it.
  if (jobs.some(job => job.name === 'suite / Full-suite plan')) {
    jobs = jobs.map(job => ({ ...job, name: job.name.replace(/^suite \/ /, '') }));
  }
  const unique = job => Number.isSafeInteger(job.id) && job.id > 0 && !job.logError && job.status === 'completed'
    && jobs.filter(other => other.id === job.id || other.name === job.name).length === 1;
  const skippedIds = allowed => jobs.filter(job => job.conclusion === 'skipped' && !job.steps?.length
    && allowed.has(job.name) && unique(job)).map(job => job.id);
  // The counter also runs on dispatch. The cache writer only runs on a line push.
  // Unknown events must still supply a finished save, never an inferred skip.
  if (!pr) return event === 'workflow_dispatch' ? skippedIds(new Set([saveJobName(blocks)])) : [];
  if ((event && event !== 'pull_request') || typeof pr.fullCi !== 'boolean'
    || ![pr.base, pr.head].every(sha => /^[a-f0-9]{40}$/.test(sha)) || !Array.isArray(pr.files)) return [];

  function proof(name) {
    const job = jobs.find(row => row.name === name);
    if (!job || !unique(job) || job.conclusion !== 'success') return;
    const log = strip(job.log ?? '');
    const merge = /^Uses: \S+\/fix-line-ci\.yml@refs\/pull\/\d+\/merge \(([a-f0-9]{40})\)\r?$/m.exec(log)?.[1];
    const checkout = /^HEAD is now at ([a-f0-9]{7,40}) Merge ([a-f0-9]{40}) into ([a-f0-9]{40})\r?$/m.exec(log);
    if (checkout && merge?.startsWith(checkout[1]) && checkout[2] === pr.head && checkout[3] === pr.base) return { merge, log };
  }

  const gate = proof('Full-suite plan');
  if (!gate) return [];
  // Workflow edits still require review. A release comparison on the same merge
  // can justify Canary independently of the test selection.
  const allowed = new Set();
  if (!(pr.changedPaths ?? pr.files).some(changesGate)) {
    allowed.add('Select Vitest files');
    allowed.add('Count of own reds');
    allowed.add(saveJobName(blocks));
  }
  const release = proof('Check release inputs');
  if (release?.merge === gate.merge && /^No release inputs changed; skipping Canary Dry Run\.\r?$/m.test(release.log)) {
    allowed.add('Canary Dry Run');
  }
  return skippedIds(allowed);
}

/**
 * @param {{ jobs: { id?: number, status?: string, steps?: unknown[], name: string, conclusion: string | null, log?: string, logError?: string }[], known: object, ownTests?: string[], dirs?: Record<string, string>, pr?: {base:string, head:string, files:string[], changedPaths?:string[], fullCi:boolean}, event?:string }} input
 */
export function judge({ jobs, known, ownTests = [], dirs = {}, pr, event }) {
  const standing = new Set((known.standing ?? []).filter(hasEvidence).map(failureKey).filter(Boolean));
  const review = new Set((known.standing ?? []).filter(row => row.reviewOnly).map(failureKey));
  const tracked = new Map([...(known.standing ?? []), ...(known.intermittent ?? [])]
    .filter(row => row.tracking).map(row => [plain(row.title), row.tracking]));
  // A recorded observation is not permission to ignore a missing message or an unread assertion.
  const chance = new Set((known.intermittent ?? []).filter(row => !row.reviewOnly && row.at).map(failureKey).filter(Boolean));
  const listed = new Set((known.standing ?? []).map(row => plain(row.title)));
  const open = new Set((known.open ?? []).map(failureKey).filter(Boolean));
  const openTitles = new Set((known.open ?? []).map(row => JSON.stringify([row.file, plain(row.title)])));
  const touched = new Set([...ownTests, ...(pr?.changedPaths ?? pr?.files ?? [])]);
  const verdict = { own: [], unread: [], standing: 0, changed: [], chance: [], byDesign: [], notRun: [], titles: 0,
    verifiedSkippedJobIds: [], open: [], cleared: [] };
  const seen = new Map();
  const ran = new Set(), skipped = new Set(), browserPassed = new Set();
  const complete = new Map();
  // The workflow supplies its gate. By hand, count a full run unless count-start skipped the suite itself.
  const full = !!pr || suiteDue(jobs);
  const plan = confirmedPlan(jobs, pr);
  const off = ownTests.length || jobs.some(job => GATE.test(job.name) && job.log?.includes('ci-count: server plan '))
    ? disabledTests() : new Set();
  const changed = Array.isArray(pr?.files) ? pr.files.filter(file => BROWSER.test(file)) : [];
  const finished = new Set();
  if (full && !plan) {
    const shards = jobs.flatMap(job => {
      const match = /(?:^| \/ )e2e shard \(([1-9]\d*)\/([1-9]\d*)\)$/.exec(job.name);
      return match ? [{ index: Number(match[1]), count: Number(match[2]),
        ended: new Set([...strip(job.log ?? '').matchAll(ENDED)].map(mark => mark[1])) }] : [];
    });
    if (!shards.length || shards.some(s => s.count !== shards.length || s.index > shards.length)
      || new Set(shards.map(s => s.index)).size !== shards.length) {
      verdict.unread.push('Missing or inconsistent browser shards');
    } else {
      if (shards.every(s => s.ended.has('specs'))) finished.add('playwright.config.ts');
      else verdict.unread.push('Incomplete browser spec results');
      // The serial run can move to any shard. It does not replace that shard's regular journeys.
      const config = 'fork-journeys.playwright.config.ts';
      if (shards.every(s => s.ended.has('journeys')) && shards.some(s => s.ended.has('serial-journeys'))) {
        finished.add(config);
      } else {
        verdict.unread.push(config + ': incomplete journey results');
      }
    }
  }
  if (pr && !jobs.some(job => GATE.test(job.name) && job.conclusion === 'success')) verdict.unread.push('Missing or unsuccessful suite plan');
  if (full && !jobs.some(job => JOURNEYS.test(job.name))) verdict.unread.push('fork journeys (own server): missing job');
  for (const job of jobs) {
    // Without a log that was asked for there's no evidence, in a green job neither.
    if (job.logError) { verdict.unread.push(`${job.name}: no log (${job.logError})`); continue; }
    if (full && !plan && /(?:^| \/ )e2e shard(?: |$)/.test(job.name) && job.conclusion === 'skipped') verdict.unread.push(`${job.name}: skipped`);
    if (full && JOURNEYS.test(job.name)) {
      if (job.conclusion === 'skipped' && plan?.journeys !== 'skip') verdict.unread.push(`${job.name}: skipped`);
      // A known red only accounts for its own exit. A killed script may never reach the remaining configs.
      if (job.conclusion === 'success' || job.conclusion === 'failure') {
        for (const mark of strip(job.log ?? '').matchAll(ENDED)) finished.add(mark[1]);
      }
    }
    if (job.log && job.conclusion !== 'skipped') for (const file of filesRun(job.log, dirs, skipped, complete, browserPassed)) ran.add(file);
    if (job.conclusion === 'success' || job.conclusion === 'skipped') continue;
    if (job.conclusion !== 'failure') { verdict.unread.push(`${job.name}: ${job.conclusion ?? 'not finished'}`); continue; }
    if (!job.log) { verdict.unread.push(`${job.name}: no log`); continue; }
    if (known.summaryJobs?.includes(job.name) || known.summaryJobs?.includes(job.name.replace(/^suite \/ /, ''))) {
      // Only a validator repeating another failure is redundant. A skipped
      // required suite or broken plan must not disappear with the summary.
      const repeated = /actual: 'failure',\s*expected: 'success'/.test(strip(job.log));
      if (repeated && jobs.some(other => other.conclusion === 'failure' &&
        !known.summaryJobs.includes(other.name.replace(/^suite \/ /, '')))) continue;
    }
    // The watchdog of a stuck file cancels the rest of the run (scripts/ci/stalled-file-reporter.mjs).
    if (/^\[stalled-file-reporter\] stopping the run/m.test(strip(job.log))) { verdict.unread.push(`${job.name}: stopped at a stuck file`); continue; }
    for (const failure of readFailures(job.log, dirs)) {
      const key = JSON.stringify([failure.file, failure.title]);
      const previous = seen.get(key);
      if (!previous) seen.set(key, { ...failure, job: job.name });
      else {
        previous.suite ||= failure.suite;
        previous.errors.push(...failure.errors);
        previous.job += ', ' + job.name;
      }
    }
    for (const error of outsideErrors(job.log)) {
      if (!known.unhandled?.some((text) => covers(legacyShape(text), error))) verdict.own.push({ title: `outside any test in ${job.name}`, error, job: job.name });
    }
    const parts = redParts(job.log);
    for (const part of parts.length ? parts : [{ name: '', text: job.log }]) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      const errors = jobErrors(part.text).filter((line) => !/^Process completed with exit code/.test(line));
      const row = (known.jobs ?? []).find((entry) => new RegExp(entry.job).test(job.name));
      // Every error of the part has to be a known one: a second, new error must not hide behind the first.
      const fresh = errors.filter((line) => !row?.errors.some((text) => covers(legacyShape(text), line)));
      if (row && errors.length && !fresh.length) continue;
      // The Node policy script prints a list of violations, but only the exit code is annotated.
      const violation = /^Node version policy check failed:\r?\n- (.+)$/m.exec(part.text)?.[1];
      const shown = fresh[0] ?? errors[0] ?? violation ?? part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title';
      verdict.own.push({ title: `job ${job.name}${part.name ? `: ${part.name}` : ''}`, error: shown.slice(0, 300), job: job.name });
    }
  }
  // The configs are spread over the parts, so ask only when every part is read.
  const parts = jobs.filter(job => JOURNEYS.test(job.name) && (job.conclusion === 'success' || job.conclusion === 'failure'));
  if (full && !plan && parts.length) for (const config of JOURNEY_CONFIGS) {
    if (finished.has(config)) continue;
    verdict.notRun.push(config);
    // A reported failure to start is already red. Silence about a config gives no verdict.
    if (!parts.some(job => job.log?.includes(`##[error]${config} failed:`))) verdict.unread.push(`${parts.map(job => job.name).join(', ')}: no end for ${config}`);
  }
  verdict.titles = seen.size;
  // A Vitest FAIL heading can mean that the file failed to load before it ran even one case.
  const didRun = (file) => ran.has(file) || (!/\.test\.\w+$/.test(file) && !skipped.has(file)
    && [...seen.values()].some(failure => failure.file === file && !failure.suite));
  const twinGreen = (twin) => {
    const [file, ...title] = twin.split(' > ');
    return Boolean(title.at(-1)?.trim()) && complete.get(file) === true &&
      ![...seen.values()].some(failure => failure.file === file);
  };
  for (const [id, failure] of seen) {
    // A title can have more than one independent error, including a teardown failure.
    if (openTitles.has(id)) {
      const extra = failure.errors.filter(shown => !open.has(keyFor(failure, shown)));
      if (!failure.suite && !touched.has(failure.file) && !extra.length) verdict.open.push(failure);
      else verdict.own.push({ ...failure, error: extra[0]?.error ?? failure.error });
      continue;
    }
    if (tracked.has(failure.title)) failure.tracking = tracked.get(failure.title);
    if (listed.has(failure.title)) {
      const newErrors = failure.errors.filter(shown => !standing.has(keyFor(failure, shown)));
      if (!failure.suite && !newErrors.length) {
        if (failure.errors.some(shown => review.has(keyFor(failure, shown)))) verdict.own.push(failure);
        else verdict.standing += 1;
        continue;
      }
      const changed = { ...failure, error: (newErrors[0] ?? failure).error };
      verdict.changed.push(changed);
      verdict.own.push(changed);
      continue;
    }
    const keys = failure.errors.map(shown => keyFor(failure, shown));
    if (!failure.suite && keys.every(key => key && (known.byDesign ?? []).some(row =>
      failureKey(row) === key && row.twin && twinGreen(row.twin)))) {
      verdict.byDesign.push(failure);
      continue;
    }
    // A chance failure in a file the change itself edits is read by a person.
    if (!failure.suite && !touched.has(failure.file) && keys.every(key => key && chance.has(key))) {
      verdict.chance.push(failure);
      continue;
    }
    // Beside a known error the new one is what a person has to read.
    verdict.own.push({ ...failure, error: [...new Set(failure.errors.map((shown) => shown.error))].join(' ; also: ').slice(0, 600) });
  }
  for (const file of new Set([...ownTests, ...changed])) {
    if (off.has(file)) continue;
    const config = BROWSER.test(file) && file.endsWith('.config.ts');
    if (!(config ? finished.has(file.slice('tests/e2e/'.length)) : didRun(file))) verdict.notRun.push(file);
  }
  countServer(jobs, file => ran.has(file), skipped, touched, verdict, pr, off, full, plan, event);
  if (!verdict.unread.length) {
    const passed = new Set([...complete].filter(([, ok]) => ok).map(([file]) => file));
    for (const failure of seen.values()) passed.delete(failure.file);
    verdict.cleared = [...new Set((known.open ?? []).filter(row => passed.has(row.file) ||
      (browserPassed.has(plain(row.title)) && !seen.has(JSON.stringify([row.file, plain(row.title)])))).map(row => row.title))];
  }
  verdict.state = verdict.unread.length ? 'pending' : verdict.own.length || verdict.notRun.length ? 'failure' : 'success';
  return verdict;
}

export function describe(verdict, runId, tip) {
  const head = `run ${runId} on tip ${tip.slice(0, 8)}: ${verdict.own.length} OWN, ${verdict.open.length} open on the line; `;
  const text = verdict.state === 'pending' ? `no verdict, ${verdict.unread.length} job(s) without a result: ${verdict.unread[0]}`
    : verdict.state === 'success' ? `${verdict.standing} standing, ${verdict.chance.length} known by chance`
      : verdict.own.length ? `${verdict.own.length} to read: ${verdict.own.map((entry) => entry.title.split(/ [>›] /).at(-1)).join('; ')}`
        : `no log shows that this ran: ${verdict.notRun.map((file) => file.split('/').at(-1)).join('; ')}`;
  return (head + text).slice(0, 140);
}

export function report(verdict, line) {
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}` : `- ${row.title}${row.tracking ? ' (' + row.tracking + ')' : ''}\n  - \`${row.error || 'no error line found'}\` (${row.job})`)), ''] : []);
  const server = verdict.server;
  return [`## ${line}`, '', `${verdict.titles} failing titles, ${verdict.standing} of them standing on the line.`, '',
    `${verdict.open.length} open on the line.`, '', ...list('Open failures on the line', verdict.open), ...list('Open failures now green', verdict.cleared),
    ...(server ? [`Server files: ${server.chosen} chosen, ${server.reallyRun} really run, ${server.missing.length} missing, ${server.excused.length} skipped with a reason, ${server.held} held back.`, '',
      ...list('Not chosen by a server lane', server.omitted), ...list('All cases skipped with a reason', server.excused)] : []),
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Required files without results', verdict.notRun), ...list('Known by chance (title and error match)', verdict.chance),
    ...list('Red by design (twin green)', verdict.byDesign), ...list('Changed error or assertion (also counted above)', verdict.changed)].join('\n');
}

async function gh(args, tries = 4) {
  for (let attempt = 1; ; attempt += 1) {
    try { return (await exec('gh', ['api', ...args], { maxBuffer: 1 << 28 })).stdout; } catch (error) {
      if (attempt >= tries) throw error;
      await new Promise((done) => setTimeout(done, attempt * 3_000));
    }
  }
}

/** A log carries colour codes. gh 2.107 prints them only with this flag, and an older gh does not know the flag. */
let colours = ['--allow-escape-sequences'];
async function jobLog(path) {
  for (let attempt = 1; ; attempt += 1) {
    try { return await gh([...colours, path], 1); } catch (error) {
      if (colours.length && /unknown flag/.test(String(error.stderr))) { colours = []; continue; }
      if (attempt >= 5) throw error;
      await new Promise((done) => setTimeout(done, attempt * 3_000));
    }
  }
}

function suiteDue(jobs) {
  return process.env.FULL_CI !== 'false' && !jobs.some(job => job.name === 'suite' && job.conclusion === 'skipped');
}

export function learn({ jobs, known, dirs, run, base, event }) {
  // A legitimate no-op count is not evidence for replacing the baseline.
  if (!suiteDue(jobs)) throw new Error('Not a whole run: suite skipped');
  const learned = judge({ jobs, known: { ...known, standing: [], intermittent: [], byDesign: [], unhandled: [] }, dirs, event });
  const incomplete = [...learned.unread, ...learned.notRun];
  if (incomplete.length) throw new Error(`Not a whole run: ${incomplete.join('; ')}`);
  // Never turn a conditional exception into a permanent one on the next refresh.
  const conditional = new Set([...(known.byDesign ?? []), ...(known.intermittent ?? []), ...(known.open ?? [])].map(row => plain(row.title)));
  const reviewRows = (known.standing ?? []).filter(row => row.reviewOnly);
  const tracked = new Map(reviewRows.map(row => [plain(row.title), row.tracking]));
  // One clean run is not a decision to waive a tracked fault on its return.
  const rows = new Map(reviewRows.map(row => [failureKey(row), row]));
  for (const failure of learned.own) {
    if (failure.file === undefined || conditional.has(failure.title)) continue;
    if (failure.suite || failure.errors.some(shown => !shown.error)) throw new Error('Cannot learn a suite or a missing error: ' + failure.title);
    for (const shown of failure.errors) {
      const row = { title: failure.title, error: errorShape(shown.error), file: failure.file, at: shown.at };
      if (!hasEvidence(row)) throw new Error('Cannot learn a failure without a source location: ' + row.title);
      if (tracked.has(plain(row.title))) Object.assign(row, { reviewOnly: true, tracking: tracked.get(plain(row.title)) });
      rows.set(failureKey(row), row);
    }
  }
  const standing = [...rows.values()].sort((one, two) => one.title < two.title ? -1 : one.title > two.title ? 1 : 0);

  const unhandled = [...new Set(learned.own.filter(row => row.title.startsWith('outside any test')).map(row => legacyShape(row.error)))];
  return {
    list: checkKnown({ ...known, open: known.open?.filter(row => !learned.cleared.includes(row.title)), line: base || known.line, run: Number(run), standing, unhandled }),
    unnamed: learned.own.filter(row => row.title.startsWith('job ')),
  };
}

// pull_requests[].base.sha moves with the line. The called workflow's merge commit does not.
async function testedBase(repo, number, head, workflows = []) {
  const merge = workflows.find(w => w.ref === `refs/pull/${number}/merge`
    && w.path === `${repo}/.github/workflows/fix-line-ci.yml@${w.sha}`)?.sha;
  if (!/^[a-f0-9]{40}$/.test(merge ?? '')) return null;
  const { parents } = JSON.parse(await gh([`repos/${repo}/git/commits/${merge}`, '--jq', '{parents}']));
  return parents.length === 2 && parents[1].sha === head ? parents[0].sha : null;
}

async function main() {
  const { values } = parseArgs({ options: { run: { type: 'string' }, repo: { type: 'string', default: process.env.GITHUB_REPOSITORY },
    pr: { type: 'string' }, base: { type: 'string', default: '' }, line: { type: 'string', default: 'fix-line' }, out: { type: 'string' }, post: { type: 'string' }, learn: { type: 'string' },
    root: { type: 'string', default: fileURLToPath(new URL('../..', import.meta.url)) },
    known: { type: 'string', default: fileURLToPath(new URL('./known-reds.json', import.meta.url)) } } });
  const known = checkKnown(JSON.parse(readFileSync(values.known, 'utf8')));
  const packages = (await exec('git', ['-C', values.root, 'ls-files', 'package.json', '*/package.json'])).stdout.trim().split('\n');
  const dirs = Object.fromEntries(packages.map((path) => [JSON.parse(readFileSync(join(values.root, path), 'utf8')).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));
  const { repo, run } = values;
  const listed = (await gh([`repos/${repo}/actions/runs/${run}/jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion,status,labels,steps:((.steps // [])|map(.number))}|@json']))
    .trim().split('\n').filter(Boolean).map((line) => JSON.parse(line)).filter((job) => isJob(job) && (!SELF.test(job.name) || job.conclusion != null));
  if (!listed.length) throw new Error((values.learn ? 'Not a whole run: ' : '') + 'No workflow jobs found for run ' + run);
  const info = JSON.parse(await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '{id,event,path,head_sha,pull_requests,referenced_workflows}']));
  // Bind the dispatch exemption to the requested run, not the calling process's event.
  const event = String(info.id) === run && !values.pr && info.path === '.github/workflows/fix-line-ci.yml'
    ? info.event : undefined;
  const changes = values.pr ? (await gh([`repos/${repo}/pulls/${values.pr}/files?per_page=100`, '--paginate',
    '--jq', '.[]|{filename,status,previous_filename}|@json'])).trim().split('\n').filter(Boolean).map(line => JSON.parse(line)) : [];
  const files = changes.filter(change => change.status !== 'removed').map(change => change.filename);
  const ownTests = files.filter(file => holdsTests(file) || BROWSER.test(file));
  let pr;
  if (values.pr && String(info.id) === run) {
    const match = info.pull_requests?.find(p => String(p.number) === values.pr && p.base.ref === values.line);
    if (info.event === 'pull_request' && info.path === '.github/workflows/count-start.yml' && match) {
      const live = JSON.parse(await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '{head:{sha:.head.sha},labels,changed_files}']));
      if (match.head.sha === live.head.sha) {
        const base = await testedBase(repo, values.pr, match.head.sha, info.referenced_workflows);
        // The selector uses --no-renames: removals affect the lanes but do not require a file result.
        const changedPaths = changes.flatMap(c => c.previous_filename ? [c.previous_filename, c.filename] : [c.filename]);
        pr = { base, head: match.head.sha, files, changedPaths, fullCi: !base || live.changed_files >= 3000 || live.labels.some(label => label.name === 'full-ci') };
      }
    }
  }
  // A file skipped by a general lane can have a real result in a dedicated job, even when that job is green.
  const wanted = listed.filter(job => job.conclusion === 'failure' || job.conclusion === 'success');
  for (let index = 0; index < wanted.length; index += 6) {
    await Promise.all(wanted.slice(index, index + 6).map(async (job) => {
      job.log = await jobLog(`repos/${repo}/actions/jobs/${job.id}/logs`).catch((error) => { job.logError = String(error.stderr || error.message).trim().slice(0, 120); return ''; });
    }));
  }
  if (values.learn) {
    const { list, unnamed } = learn({ jobs: listed, known, dirs, run, base: values.base, event });
    writeFileSync(values.learn, JSON.stringify(list, null, 1) + '\n');
    console.log(`${list.standing.length} standing errors; jobs without a title: ${unnamed.map(row => row.job + ': ' + row.error).join(' | ') || 'none'}`);
    return;
  }
  const verdict = judge({ jobs: listed, known, ownTests, dirs, pr, event });
  // The status names the commit of the line that the run stands on, so that a reader sees whether the line has moved since.
  const commit = info.head_sha;
  // A run speaks only for a head that is part of the commit it tested; a late start can name another one.
  const head = values.pr ? process.env.HEAD_SHA || (await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '.head.sha'])).trim() : '';
  const held = head && (await gh([`repos/${repo}/compare/${head}...${commit}`, '--jq', '.merge_base_commit.sha'], 2).catch(() => '')).trim();
  if (held !== head) { verdict.unread.unshift(`the run does not hold ${head.slice(0, 8)}`); verdict.state = 'pending'; }
  const tip = pr?.base || values.base || (await gh([`repos/${repo}/compare/${values.line}...${commit}`, '--jq', '.merge_base_commit.sha'], 1).catch(() => '')).trim() || 'unknown';
  const line = describe(verdict, run, tip);
  const text = report(verdict, line);
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.out) writeFileSync(values.out, JSON.stringify({ line, ...verdict }, null, 1));
  if (values.post && values.pr) {
    const now = (await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '.head.sha'])).trim();
    if (now !== head || held !== head) { console.log(`The head is ${now.slice(0, 8)}, and the run ${held === head ? 'stands on' : 'does not hold'} ${head.slice(0, 8)}; nothing posted.`); return; }
    await gh(['-X', 'POST', `repos/${repo}/statuses/${head}`, '-f', `state=${verdict.state}`, '-f', `context=${values.post}`, '-f', `description=${line}`]);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await main();
