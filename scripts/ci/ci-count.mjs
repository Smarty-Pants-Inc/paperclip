#!/usr/bin/env node
/**
 * ci-count.mjs: which red tests of a full run belong to the change under test?
 *
 * The line itself has red tests. This job reads every failed job of the run, takes each failing title with its
 * error, and compares them with scripts/ci/known-reds.json:
 *   standing      red on the line's own full run; the same title is enough, another error than there is reported
 *   intermittent  red by chance; the whole title (with its file), the error AND the failing line of the test have to match.
 *                 A number that the test expected is part of the error. No row for a line that asks whether a message is there
 *   byDesign      red on purpose; matched the same way, and the named twin has to be green in this run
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
import { offByList, unitTestFiles } from './unit-gate.mjs';
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { promisify, parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const SELF = /^Count of own reds/;
const JOURNEYS = /(?:^| \/ )fork journeys \(own server\)(?: \/ e2e native(?: \(\d+\/\d+\))?)?$/;
const JOURNEY_CONFIGS = JSON.parse(readFileSync(new URL('../../tests/e2e/native-configs.json', import.meta.url), 'utf8'))
  .configs.filter(entry => entry.journeys).map(entry => entry.config);
const EDITED = /(?:^| \/ )edited flows \(own server\)(?: \/ e2e native(?: \(\d+\/\d+\))?)?$/;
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
    || !Array.isArray(pr.files) || pr.files.some(changesGate)) return null;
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

// A whole run has no file inventory. Read the hosted fallback matrices beside the trusted reader,
// not the workflow under test, the unscaled task matrix or the denominators of the jobs that survived.
function fullServerLanes() {
  const workflow = readFileSync(new URL('../../.github/workflows/fix-line-ci.yml', import.meta.url), 'utf8');
  const blocks = workflow.split(/^  (?=\w+:$)/m);
  const ids = ['general_tests', 'verify_paperclip_runner', 'verify_serialized_server', 'verify_runner_e2e_support', 'sandbox_provider_tests'];
  return ids.flatMap(id => {
    const block = blocks.find(text => text.startsWith(id + ':'));
    const name = /^    name: (.+)$/m.exec(block)?.[1];
    if (!name) throw new Error(`Missing job ${id}`);
    if (id === 'sandbox_provider_tests') return [name];
    const label = /\$\{\{ matrix\.(\w+) \}\}/.exec(name);
    const hosted = /^      matrix: .*?needs\.gate\.outputs\.runner == 'ubuntu-latest' && '([^']+)'/m.exec(block);
    if (!label || !hosted) throw new Error(`Missing hosted matrix for ${id}`);
    const { include } = JSON.parse(hosted[1]);
    if (!include?.length || include.some(row => !row[label[1]])) throw new Error(`Missing lanes for ${id}`);
    return include.map(row => name.replace(label[0], row[label[1]]));
  });
}

// A selected file needs a result, not just a mention, an all-skipped row or another file in the same shard.
function countServer(jobs, didRun, skipped, changed, verdict, pr, off, full) {
  const gate = jobs.find(job => GATE.test(job.name) && job.conclusion === 'success');
  const log = strip(gate?.log ?? '');
  const lines = [...log.matchAll(/^ci-count: server plan (.+)$/gm)];
  const announced = /^(\d+) server test files are near the change or always run; (\d+) wait for the landing/m.exec(log);
  const whole = /^The whole suite runs: .+/m.test(log);
  if (!lines.length) {
    if (announced || (pr && !whole)) verdict.unread.push('Missing server test inventory');
    if (full) {
      // The job loop already reports cancelled and unfinished jobs. Only absent or skipped lanes are silent.
      const present = new Set(jobs.filter(job => job.conclusion !== 'skipped').map(job => job.name.replace(/^suite \/ /, '')));
      try {
        for (const lane of fullServerLanes()) if (!present.has(lane)) verdict.unread.push(`${lane}: no finished job`);
      } catch (error) {
        verdict.unread.push(`Unreadable full server plan: ${error.message}`);
      }
    }
    return;
  }
  if (whole || pr?.fullCi || pr?.files.some(changesGate)) {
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

/** What the gate's log says about the edited flows: null without a line, {} if the line can't be read. */
function flowPlan(jobs) {
  const gate = jobs.find(job => GATE.test(job.name) && job.conclusion === 'success');
  const lines = [...strip(gate?.log ?? '').matchAll(/^ci-count: edited flows (.+)$/gm)];
  if (!lines.length) return null;
  try {
    const { flows, report } = JSON.parse(lines[0][1]);
    const names = list => Array.isArray(list) && list.every(flow => typeof flow === 'string');
    return lines.length === 1 && names(flows) && names(report) ? { flows, report } : {};
  } catch { return {}; }
}

/**
 * A flow that the base lists as "report" has reds of its own. They stay a warning, unless they stand in a test file that
 * the change adds or edits: those are read like any other red, also if the job ended green. A flow that failed
 * without a failing test never got as far as its known reds, so it counts by name. Returns the log without these flows.
 */
function reportFlows(job, report, ownTests, dirs, verdict, seen) {
  let rest = '', from = 0;
  const log = strip(job.log);
  for (const mark of log.matchAll(ENDED)) {
    const text = log.slice(from, mark.index + mark[0].length);
    from = mark.index + mark[0].length;
    if (!report.includes(mark[1])) { rest += text; continue; }
    const failures = readFailures(text, dirs);
    if (mark[2] !== '0' && !failures.length) {
      const error = text.split('\n').find(line => /^\s*\w*Error\b/.test(line))?.trim().slice(0, 300) ?? 'it failed';
      verdict.own.push({ title: mark[1], error: `no test of this edited flow failed, but the flow did: ${error}`, job: job.name });
    }
    for (const failure of failures) {
      if (!ownTests.includes(failure.file)) verdict.warned.push({ ...failure, job: job.name });
      else if (!seen.has(failure.title)) seen.set(failure.title, { ...failure, job: job.name });
    }
  }
  return rest + log.slice(from);
}

/**
 * The flows with a server of their own that the change adds or edits (scripts/ci/edited-flows.mjs). The gate names them,
 * and each has to come to its end: one whose machine was cut off or never started counts against the change, by name.
 */
function countFlows(jobs, verdict, pr, finished) {
  const plan = flowPlan(jobs);
  // A run from before this choice has no such list. That only matters if the change touches a flow.
  if (!plan && !pr?.files?.some(file => file.startsWith('tests/e2e/'))) return;
  if (!plan?.flows) { verdict.unread.push('Missing list of the edited flows'); return; }
  const { flows } = plan;
  const mine = jobs.filter(job => EDITED.test(job.name));
  const ended = new Set(mine.filter(job => job.conclusion === 'success' || job.conclusion === 'failure')
    .flatMap(job => [...strip(job.log ?? '').matchAll(ENDED)].map(mark => mark[1])));
  const config = flow => flow.split(' ')[0];
  const missing = flows.filter(flow => !ended.has(flow));
  for (const flow of flows) if (!missing.some(other => config(other) === config(flow))) finished.add(config(flow));
  // A log that can't be read, or a job still at work, says nothing yet. The job loop reports both.
  if (mine.some(job => job.logError || !job.conclusion)) return;
  for (const flow of missing) verdict.own.push({ title: flow, error: 'the change adds or edits this flow, and no log shows its end', job: 'edited flows (own server)' });
}

const ENDED = /^ci-count: (.+) ended with (\d+)$/gm;
const strip = (text) => text.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z ?/gm, '');
/** One spelling for a title: single spaces, no line numbers, no durations. */
export const plain = (title) => title.replace(/\s+/g, ' ').replace(/:\d+:\d+(?= ›)/, '').replace(/ \((?:retry #\d+|[\d.]+m?s)\)/g, '').trim();
/** The made-up parts of a temporary path; what the path names stays: /tmp/#/t/native-restart-#/idle-close-state/#/runner. */
const tempPath = (path) => path.split('/').map((part) => part.replace(/^pv-.*/, '#').replace(/-[A-Za-z0-9]{6}$/, '-#')).join('/');
const MADE_UP = /[0-9a-f]{8}-[0-9a-f-]{27}|\b[0-9a-f]{12,}\b|\d{4}-\d\d-\d\dT[\d:.]+Z?|\d+(?:\.\d+)?/g;
/**
 * Errors differ in ids, times and paths between runs; compare what is left. What a test expected keeps its numbers, and a
 * length says on which side it missed: 15 of 16 calls may be a slow machine, 17 of 16 is a call that ran twice.
 */
export const errorShape = (error) => {
  const text = error.replace(/\/tmp\/[^\s'"`]+/g, tempPath).replace(/\s+/g, ' ').trim();
  const [, seen, wanted] = /^(.*?Error: expected\b.*?)( (?:not )?to (?:be|have|deeply|equal|match|contain|include)\b.*)$/.exec(text) ?? [null, text, ''];
  return seen.replace(MADE_UP, '#') + wanted
    .replace(/( to have a length of (\d+) but got )\+?(\d+)/, (_, words, want, got) => `${words}${Number(got) < Number(want) ? 'fewer' : 'more'}`)
    .replace(MADE_UP, (found) => (/^\d{1,4}$/.test(found) ? found : '#'));
};
/** Is this the error that the row names? A # in the row stands for any number. */
const covers = (row, error) => new RegExp(row.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/#/g, '[#\\d.]+')).test(errorShape(error));

const ERROR_LINE = /(?:^|\s)(?:\w*Error\b|Error:|Test timeout|expected |Hook timed out|Unhandled)/;
/** What Playwright prints under an error to explain it. Any other paragraph there is an error of its own ("Tearing down ... exceeded"). */
const DETAIL = /^(?:Error Context|attachment #|Call [Ll]og|(?:Locator|Expected|Received|Timeout)\b[^:]{0,40}:(?!\S)|Usage|Retry #|expect\((?:received|locator)\)|at |- |tests\/|─|>|\||\d+ \|)/;
/** A changed file with tests, and the ones among them whose run no log shows: Cargo, Python and Go print no path here. */
export const holdsTests = (file) => /\.(?:test|spec|journey)\.[cm]?[jt]sx?$|\.rs$|(?:^|\/)(?:test_[^/]*|[^/]*_test)\.(?:py|go)$|(?:^|\/)tests?\/.*\.(?:py|go|sh|bats)$/.test(file);
const COMMON = /\b(?:to[A-Z]\w*|expect|locator|failed|AssertionError|TypeError|Error|expected|received|to|be|not|have|deeply|equal|a|length|of|but|got|Object|is|equality|Test|timed|out|in|ms|less|greater|than|null|undefined|true|false)\b|[\W_]/g;

/** Does the row say more than "something was not as expected"? */
export const telling = (row) => (row.at ?? '').replace(/\.(?:not\.)?to\w+\([^)]*\);?|\bawait\b|\s/g, '').length >= 8 || Boolean(row.error && errorShape(row.error).replace(COMMON, '').length >= 6);

/** `dirs` maps a package name to its folder. Vitest prints the project and a path inside it, or a path below the folder it runs in. */
const placed = (project, path, root, dirs) => (dirs[project] !== undefined ? [dirs[project], path] : [root, path]).filter(Boolean).join('/');

/**
 * Failing titles of one job's log, each with its file and every error under it: its text and the line of the test it stands on.
 * Vitest gives each error a heading of its own; Playwright prints several under one.
 */
export function readFailures(log, dirs = {}) {
  const lines = strip(log).split('\n');
  const found = new Map();
  let root = '';
  let suites = false;
  const heading = /^\s*FAIL\s|^\s+\d+\) \[|^✖ /;
  const errorsAfter = (index, browser) => {
    const errors = [];
    let open = null;
    let source = '';
    for (let next = index + 1; next < lines.length && (browser || next < index + 70); next += 1) {
      const line = lines[next];
      if (heading.test(line)) { if (errors.length || browser) break; continue; }
      if (browser && /^\s+\d+ (?:failed|flaky|passed|skipped|did not run|interrupted)\b|^##\[/.test(line)) break;
      const starts = browser ? /^ {4}\S/.test(line) && !DETAIL.test(line.trim()) && (!lines[next - 1].trim() || /^ {4}\w*Error\b/.test(line)) : !errors.length && next < index + 30 && ERROR_LINE.test(line);
      if (starts) {
        const text = line.trim().slice(0, 300);
        // "toBeVisible() failed", then "element(s) not found": one error in two lines. Every other line starts one of its own,
        // and an error without a code frame, such as a timeout before the known one, stays without a line and is never known.
        if (open && /^Error: element\(s\) not found/.test(text)) open.error = `${open.error} | ${text}`.slice(0, 400);
        else errors.push(open = { error: text, at: '' });
        continue;
      }
      // The code frame: the failing source line, with a caret below it. The hosted log mixes in lines of the other stream.
      source = /^\s*>?\s*\d+\s*\|\s*(.*)$/.exec(line)?.[1].trim() ?? source;
      if (open && /^\s+\|\s+\^/.test(line)) { open.at = plain(source); open = null; if (!browser) break; }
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
    const file = vitest ? placed(vitest[2], vitest[3], root, dirs) : browser ? browser[2] : '';
    const errors = errorsAfter(index, Boolean(browser));
    const before = found.get(title)?.errors.filter((shown) => shown.error) ?? [];
    const all = [...before, ...errors.filter((shown) => shown.error || !before.length)];
    found.set(title, { title, file, error: all[0].error, errors: all, suite: Boolean(vitest) && suites });
  });
  return [...found.values()];
}

/** Folder a Vitest command runs in, from its own headline, below the checkout. */
function runRoot(line) {
  const hit = /^\s*RUN\s+v\S+\s+(\/\S+)/.exec(line);
  return hit ? hit[1].replace(/^\/home\/runner\/work\/[^/]+\/[^/]+\/?/, '') : undefined;
}

/** Test files of which at least one test ran in this log. A file whose tests were all skipped is not among them. */
export function filesRun(log, dirs = {}, skipped = new Set()) {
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
    }
    const browser = /^\s*[✓✘]\s+\d+ \[[^\]]+\] › (\S+?):\d+:\d+ › /.exec(line);
    if (browser) ran.add(browser[1]);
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

/**
 * Every error of the failure has to be one that a row for exactly this title names. A suite whose set-up or clean-up failed
 * is never known by chance: its tests may not have run at all.
 */
const matching = (rows, failure) => {
  if (failure.suite) return [];
  const mine = rows.filter((row) => plain(row.title) === failure.title);
  const fits = (row, { error, at }) => error && at && covers(row.error, error) && plain(row.at ?? '') === at;
  return mine.length && failure.errors.every((shown) => mine.some((row) => fits(row, shown))) ? mine : [];
};

/** A row that can't tell faults apart would wave through a new one: refuse the whole list. */
export function checkKnown(known) {
  const loose = [...(known.intermittent ?? []), ...(known.byDesign ?? [])].filter((row) => !row.title || !row.error || !row.at || /length of #|to deeply equal \{[^}]*: #/.test(row.error) || !telling(row));
  if (loose.length) throw new Error(`Rows that would cover other faults too: ${loose.map((row) => `${row.title}: ${row.error ?? 'no error'}`).join('; ')}`);
  return known;
}

/**
 * @param {{ jobs: { name: string, conclusion: string | null, log?: string, logError?: string }[], known: object, ownTests?: string[], dirs?: Record<string, string>, pr?: {base:string, head:string, files:string[], fullCi:boolean} }} input
 */
export function judge({ jobs, known, ownTests = [], dirs = {}, pr }) {
  const standing = new Map((known.standing ?? []).map((entry) => [plain(entry.title), entry.error]));
  const verdict = { own: [], unread: [], standing: 0, changed: [], chance: [], byDesign: [], notRun: [], warned: [], titles: 0 };
  const seen = new Map();
  const ran = new Set(), skipped = new Set();
  // The workflow supplies its gate. By hand, count a full run unless count-start skipped the suite itself.
  const full = !!pr || (process.env.FULL_CI !== 'false' && !jobs.some(job => job.name === 'suite' && job.conclusion === 'skipped'));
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
      // The serial run can move to any shard. It does not replace that shard's regular journeys.
      const config = 'fork-journeys.playwright.config.ts';
      if (shards.every(s => s.ended.has('journeys')) && shards.some(s => s.ended.has('serial-journeys'))) {
        finished.add(config);
      } else if (changed.includes('tests/e2e/' + config) || ownTests.includes('tests/e2e/' + config)) {
        verdict.unread.push(config + ': incomplete journey results');
      }
    }
  }
  if (pr && !jobs.some(job => GATE.test(job.name) && job.conclusion === 'success')) verdict.unread.push('Missing or unsuccessful suite plan');
  if (full && !jobs.some(job => JOURNEYS.test(job.name))) verdict.unread.push('fork journeys (own server): missing job');
  for (let job of jobs) {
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
    if (job.log) for (const file of filesRun(job.log, dirs, skipped)) ran.add(file);
    if (job.log && EDITED.test(job.name)) job = { ...job, log: reportFlows(job, flowPlan(jobs)?.report ?? [], ownTests, dirs, verdict, seen) };
    if (job.conclusion === 'success' || job.conclusion === 'skipped') continue;
    // The edited flows are asked for by name below, also when their machine was cut off.
    if (job.conclusion && job.conclusion !== 'failure' && EDITED.test(job.name)) continue;
    if (job.conclusion !== 'failure') { verdict.unread.push(`${job.name}: ${job.conclusion ?? 'not finished'}`); continue; }
    if (known.summaryJobs?.includes(job.name)) continue;
    if (!job.log) { verdict.unread.push(`${job.name}: no log`); continue; }
    // The watchdog of a stuck file cancels the rest of the run (scripts/ci/stalled-file-reporter.mjs).
    if (/^\[stalled-file-reporter\] stopping the run/m.test(strip(job.log))) { verdict.unread.push(`${job.name}: stopped at a stuck file`); continue; }
    for (const failure of readFailures(job.log, dirs)) if (!seen.has(failure.title)) seen.set(failure.title, { ...failure, job: job.name });
    for (const error of outsideErrors(job.log)) {
      if (!known.unhandled?.some((text) => covers(errorShape(text), error))) verdict.own.push({ title: `outside any test in ${job.name}`, error, job: job.name });
    }
    const parts = redParts(job.log);
    for (const part of parts.length ? parts : [{ name: '', text: job.log }]) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      const errors = jobErrors(part.text).filter((line) => !/^Process completed with exit code/.test(line));
      const row = (known.jobs ?? []).find((entry) => new RegExp(entry.job).test(job.name));
      // Every error of the part has to be a known one: a second, new error must not hide behind the first.
      const fresh = errors.filter((line) => !row?.errors.some((text) => covers(errorShape(text), line)));
      if (row && errors.length && !fresh.length) continue;
      // The Node policy script prints a list of violations, but only the exit code is annotated.
      const violation = /^Node version policy check failed:\r?\n- (.+)$/m.exec(part.text)?.[1];
      const shown = fresh[0] ?? errors[0] ?? violation ?? part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title';
      verdict.own.push({ title: `job ${job.name}${part.name ? `: ${part.name}` : ''}`, error: shown.slice(0, 300), job: job.name });
    }
  }
  countFlows(jobs, verdict, pr, finished);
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
  /** "path/of/file > group > title": the file ran, and no failing title carries the twin's. A green title is not printed by itself. */
  const twinGreen = (twin) => {
    const [file, ...title] = twin.split(' > ');
    return didRun(file) && ![...seen.values()].some((failure) => failure.file === file && failure.title.includes(plain(title.at(-1) ?? '')));
  };
  for (const failure of seen.values()) {
    if (standing.has(failure.title)) {
      verdict.standing += 1;
      const before = standing.get(failure.title);
      if (before && failure.error && !covers(errorShape(before), failure.error)) verdict.changed.push(failure);
      continue;
    }
    if (matching(known.byDesign ?? [], failure).some((row) => row.twin && twinGreen(row.twin))) { verdict.byDesign.push(failure); continue; }
    // A chance failure in a file the change itself edits is read by a person.
    if (matching(known.intermittent ?? [], failure).length && !ownTests.includes(failure.file)) { verdict.chance.push(failure); continue; }
    // Beside a known error the new one is what a person has to read.
    verdict.own.push({ ...failure, error: [...new Set(failure.errors.map((shown) => shown.error))].join(' ; also: ').slice(0, 600) });
  }
  for (const file of new Set([...ownTests, ...changed])) {
    if (off.has(file)) continue;
    const config = BROWSER.test(file) && file.endsWith('.config.ts');
    if (!(config ? finished.has(file.slice('tests/e2e/'.length)) : didRun(file))) verdict.notRun.push(file);
  }
  countServer(jobs, file => ran.has(file), skipped, new Set([...ownTests, ...(pr?.files ?? [])]), verdict, pr, off, full);
  verdict.state = verdict.unread.length ? 'pending' : verdict.own.length || verdict.notRun.length ? 'failure' : 'success';
  return verdict;
}

export function describe(verdict, runId, tip) {
  const head = `run ${runId} on tip ${tip.slice(0, 8)}: `;
  const text = verdict.state === 'pending' ? `no verdict, ${verdict.unread.length} job(s) without a result: ${verdict.unread[0]}`
    : verdict.state === 'success' ? `0 OWN (${verdict.standing} standing, ${verdict.chance.length} known by chance)`
      : verdict.own.length ? `${verdict.own.length} to read: ${verdict.own.map((entry) => entry.title.split(/ [>›] /).at(-1)).join('; ')}`
        : `no log shows that this ran: ${verdict.notRun.map((file) => file.split('/').at(-1)).join('; ')}`;
  return (head + text).slice(0, 140);
}

export function report(verdict, line) {
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}` : `- ${row.title}\n  - \`${row.error || 'no error line found'}\` (${row.job})`)), ''] : []);
  const server = verdict.server;
  return [`## ${line}`, '', `${verdict.titles} failing titles, ${verdict.standing} of them standing on the line.`, '',
    ...(server ? [`Server files: ${server.chosen} chosen, ${server.reallyRun} really run, ${server.missing.length} missing, ${server.excused.length} skipped with a reason, ${server.held} held back.`, '',
      ...list('Not chosen by a server lane', server.omitted), ...list('All cases skipped with a reason', server.excused)] : []),
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Required files without results', verdict.notRun), ...list('Known by chance (title and error match)', verdict.chance),
    ...list('Red in an edited flow that the line lists as report, in a file the change leaves alone: a warning', verdict.warned),
    ...list('Red by design (twin green)', verdict.byDesign), ...list('Standing, but with another error than on the line', verdict.changed)].join('\n');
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
  const listed = (await gh([`repos/${repo}/actions/runs/${run}/jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion}|@json']))
    .trim().split('\n').filter(Boolean).map((line) => JSON.parse(line)).filter((job) => !SELF.test(job.name));
  const files = values.pr ? (await gh([`repos/${repo}/pulls/${values.pr}/files?per_page=100`, '--paginate', '--jq', '.[]|select(.status!="removed")|.filename'])).trim().split('\n') : [];
  const ownTests = files.filter(file => holdsTests(file) || BROWSER.test(file));
  let pr;
  if (values.pr) {
    const info = JSON.parse(await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '{event,path,pull_requests,referenced_workflows}']));
    const match = info.pull_requests?.find(p => String(p.number) === values.pr && p.base.ref === values.line);
    if (info.event === 'pull_request' && info.path === '.github/workflows/count-start.yml' && match) {
      const live = JSON.parse(await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '{head:{sha:.head.sha},labels,changed_files}']));
      if (match.head.sha === live.head.sha) {
        const base = await testedBase(repo, values.pr, match.head.sha, info.referenced_workflows);
        pr = { base, head: match.head.sha, files, fullCi: !base || live.changed_files >= 3000 || live.labels.some(label => label.name === 'full-ci') };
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
    const learned = judge({ jobs: listed, known: { ...known, standing: [], intermittent: [], byDesign: [], unhandled: [] }, dirs });
    const incomplete = [...learned.unread, ...learned.notRun];
    if (incomplete.length) throw new Error(`Not a whole run: ${incomplete.join('; ')}`);
    const standing = learned.own.filter((entry) => entry.file !== undefined).map(({ title, error }) => ({ title, error }))
      .sort((one, two) => (one.title < two.title ? -1 : 1));
    writeFileSync(values.learn, `${JSON.stringify({ ...known, line: values.base || known.line, run: Number(run), standing,
      unhandled: [...new Set(learned.own.filter((entry) => entry.title.startsWith('outside any test')).map((entry) => errorShape(entry.error)))] }, null, 1)}\n`);
    console.log(`${standing.length} standing titles; jobs without a title: ${learned.own.filter((entry) => entry.title.startsWith('job ')).map((entry) => `${entry.job}: ${entry.error}`).join(' | ') || 'none'}`);
    return;
  }
  const verdict = judge({ jobs: listed, known, ownTests, dirs, pr });
  // The status names the commit of the line that the run stands on, so that a reader sees whether the line has moved since.
  const commit = (await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '.head_sha'])).trim();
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
