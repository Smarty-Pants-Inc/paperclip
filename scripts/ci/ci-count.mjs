#!/usr/bin/env node
/**
 * ci-count.mjs: which red tests of a full run belong to the change under test?
 *
 * The line itself has red tests. This job reads every failed job of the run, takes each failing title with its file and
 * every error, and compares them with the last fifteen finished runs of the line in which no job was cut off,
 * read in the same way. Nobody keeps a list of them.
 * A red passes only if the line shows the same title with the same error on the same line of the test. A number that the test
 * expected is part of the error. Some need more:
 *   an error without a failing line, such as a time-out or a failed step: in each of the line's newest three runs
 *   an error that says no more than "something was not as expected": in each of the newest three
 *   a red in a test file that the change itself edits: in each of the newest three
 *   a suite whose set-up or clean-up failed: in each of the newest three, because its tests may not have run at all
 *   a line under `guards` in known-reds.json, which asks for privacy, a person's message, an edit or a limit: in all fifteen
 *   a crashed test process, or an error outside any test that names no test file: never, a person reads it
 *   an AggregateError: never by the line's runs, because its text is the same whatever failed inside it
 *   a line under `guards` with `never`: not by the line's runs and not by a green second look, a person reads it each time
 * When red parts ran a second time, a title that is red twice with the same error is the change's own, unless each of the
 * line's newest three runs shows it. Red once and green once is cleared and named in the report; a crashed test process and a
 * `never` line are not.
 * A run speaks only for a head that is part of the commit it tested.
 * scripts/ci/known-reds.json holds only what the line's runs can't tell:
 *   summaryJobs   jobs that only repeat the result of others
 *   guards        title and failing line of a test that is never known by chance; seen again and again, it has to be mended.
 *                 With `never` it doesn't pass either when the line always shows it
 *   byDesign      red on purpose; title, error and failing line have to match, and the named twin has to be green in this run: its
 *                 file ran without a skipped test, still holds the words of the twin on the line, and isn't changed here.
 *                 Without that a person reads it, also when the line always shows it
 *   read          a red that a person has read and that isn't the change's; title, error and failing line have to match. With `pr`
 *                 it holds for that pull request alone, and a `never` line takes no other row
 *   elsewhere     tests and jobs that this run leaves out on purpose: the start of a path, or "job NAME", and where they run
 * A row comes by a reviewed pull request, and the count takes the list as it stands on fix-line, never the change's own.
 * A change to the suite's own workflow is counted too. Then every log is read, also those of green jobs, and what ran in the
 * line's newest run has to run here as well: every test file that is still there, and every job that isn't one part of several.
 * Whatever is left is the change's own until a person has read it. A job that was cut off, a log that is missing, or a line
 * without three finished runs that can be read gives no verdict at all: an unread result is never a green one. Every command
 * of a failed job has to account for its own exit: a known red in one never covers a start that failed in another.
 *
 * Usage: node scripts/ci/ci-count.mjs --run ID [--repo OWNER/REPO] [--pr N] [--line BRANCH] [--base REF] [--root CHECKOUT] [--out FILE] [--store DIR]
 * --store keeps what the line's runs show, one file for each run: each is two requests, and GitHub limits the requests an hour.
 * Needs `gh` with a token that may read Actions. It writes nothing on GitHub: count-sign.yml on `master` signs.
 */
import { execFile } from 'node:child_process';
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify, parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const SELF = /^Count of own reds/;
/** What decides which jobs and tests a run has. */
const SUITE = /^\.github\/(?:workflows\/(?:count-start|fix-line-ci)\.yml$|actions\/)/;
/** How many of the line's runs are read. A test that is red once in eight runs is missed by three runs two times in three. */
const LINE_RUNS = 15;
/** What each of the newest three shows stands on the line now. A line with fewer runs than this gives no verdict. */
const NEWEST = 3;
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
  const [, seen, wanted] = /^(.*?Error: expected .*?)( (?:not )?to (?:be|have|deeply|equal|match|contain|include)\b.*)$/.exec(text) ?? [null, text, ''];
  return seen.replace(MADE_UP, '#') + wanted
    .replace(/( to have a length of (\d+) but got )\+?(\d+)/, (_, words, want, got) => `${words}${Number(got) < Number(want) ? 'fewer' : 'more'}`)
    .replace(MADE_UP, (found) => (/^\d{1,4}$/.test(found) ? found : '#'));
};
/** Is this the error that the row names? A # in the row stands for any number. */
const covers = (row, error) => new RegExp(row.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/#/g, '[#\\d.]+')).test(errorShape(error));

const ERROR_LINE = /(?:^|\s)(?:\w*Error\b|Error:|Test timeout|expected |Hook timed out|Unhandled)/;
/** What Playwright prints under an error to explain it. Any other paragraph there is an error of its own ("Tearing down ... exceeded"). */
const DETAIL = /^(?:Error Context|attachment #|Call [Ll]og|(?:Locator|Expected|Received|Timeout)\b[^:]{0,40}:(?!\S)|Usage|Retry #|expect\((?:received|locator)\)|at |- |tests\/|─|>|\||\d+ \|)/;
/** A changed file that holds tests. For Python and Go no log here shows that they ran. */
export const holdsTests = (file) => /\.(?:test|spec|journey)\.[cm]?[jt]sx?$|\.rs$|(?:^|\/)(?:test_[^/]*|[^/]*_test)\.(?:py|go)$|(?:^|\/)tests?\/.*\.(?:py|go|sh|bats)$/.test(file);
const COMMON = /\b(?:to[A-Z]\w*|expect|locator|failed|AssertionError|TypeError|Error|expected|received|to|be|not|have|deeply|equal|a|length|of|but|got|Object|is|equality|Test|timed|out|in|ms|less|greater|than|null|undefined|true|false)\b|[\W_]/g;

/** Does the row say more than "something was not as expected"? */
export const telling = (row) => (row.at ?? '').replace(/\.(?:not\.)?to\w+\([^)]*\);?|\bawait\b|\s/g, '').length >= 8 || Boolean(row.error && errorShape(row.error).replace(COMMON, '').length >= 6);

/** A test or a hook that only ran out of time. The line it names is the test's own first one. */
const timedOut = ({ error }) => /^(?:\w*Error: )?(?:Test timed out|Hook timed out|Test timeout of)[^|]*$/.test(error);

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

/** The program that holds a Rust file's tests, as the Runner's scripts/run-check-runner.mjs names it: one under `tests/` or `src/bin/`, or the crate itself. */
const cargoTarget = (file) => {
  const [, crate, own] = /\/crates\/([^/]+)\/(?:(?:tests|src\/bin)\/(?!support\/)([^/.]+))?.*\.rs$/.exec(file) ?? [];
  return crate && `cargo ${own ?? `paperclip_${crate.replaceAll('-', '_')} (lib)`}`;
};

/**
 * Test files of which at least one test ran in this log. A file whose tests were all skipped is not among them. A path with a *
 * stands for every file that it names, and "cargo NAME" for a Rust test program with at least one green test.
 */
export function filesRun(log, dirs = {}) {
  const ran = new Set();
  let root = '';
  let step = '';
  let named = [];
  let commands = 0;
  let totals = [];
  /** Node doesn't say which file a result belongs to. One command without a skipped test proves every file that it names. */
  const endStep = () => {
    if (commands === 1 && totals.filter(([name]) => name === 'pass').length === 1 && totals.every(([name, count]) => (name === 'pass') === (count !== '0'))) for (const file of named) ran.add(file);
  };
  for (const line of strip(log).split('\n')) {
    if (/^##\[group\]Run /.test(line)) { endStep(); step = 'text'; named = []; commands = 0; totals = []; }
    if (step === 'text' && /^(?!##).*\bnode\b.*(?:--test|CI_NODE_TEST)/.test(line)) commands += 1;
    if (step === 'text') {
      named.push(...(line.match(/[\w./*-]+\.test\.m?js\b/g) ?? []).map((path) => path.replace(/^\.\//, '')));
      if (/^##\[endgroup\]/.test(line)) step = 'output';
    }
    root = runRoot(line) ?? root;
    // A program under test can write into the same line, before the mark.
    const vitest = /(?:^|\s)[✓❯✘×]\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) \(\d+ tests?(?: \|[^)]*)?\)/.exec(line);
    if (vitest) ran.add(placed(vitest[1], vitest[2], root, dirs));
    const browser = /^\s*[✓✘]\s+\d+ \[[^\]]+\] › (\S+?):\d+:\d+ › /.exec(line);
    if (browser) ran.add(browser[1]);
    totals.push(...[...line.matchAll(/^ℹ (pass|cancelled|skipped|todo) (\d+)$/g)].map(([, name, count]) => [name, count]));
    const cargo = /^\[check:runner\] (?:PASS|FAIL) (\S+(?: \(lib\))?) \([\d.]+s\) — test result: \w+\. [1-9]\d* passed/.exec(line);
    if (cargo) ran.add(`cargo ${cargo[1]}`);
    // With one file in the step, a skipped test beside a green one is no matter.
    const [only, ...others] = new Set(named);
    if (/^ℹ pass [1-9]/.test(line) && only && !others.length && !only.includes('*')) ran.add(only);
  }
  endStep();
  return ran;
}

/** Test files with a green test and a skipped one: here the log doesn't say which case it was. */
export function filesWithSkips(log, dirs = {}) {
  const found = new Set();
  let root = '';
  for (const line of strip(log).split('\n')) {
    root = runRoot(line) ?? root;
    const vitest = /(?:^|\s)[✓❯✘×]\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) \(\d+ tests?[^)]*\| \d+ (?:skipped|todo)/.exec(line);
    if (vitest) found.add(placed(vitest[1], vitest[2], root, dirs));
  }
  return found;
}

/** The green titles that Playwright prints, one by one. */
const greenTitles = (log) => strip(log).split('\n').filter((line) => /^\s*✓\s+\d+ \[/.test(line)).map((line) => plain(line.replace(/^\s*✓\s+\d+ /, '')));

/**
 * The red parts of a job's log that have an exit of their own: every step; in it every command that ends with
 * "ci-count: NAME ended with N"; and every child of the Runner's static checks, which starts with "--- NAME (1.2s, exit=N) ---".
 */
export function redParts(log) {
  const parts = [];
  for (const step of strip(log).split(/^(?=##\[group\]Run )/m)) {
    const name = (/^##\[group\]Run (.*)/.exec(step)?.[1] ?? 'set-up').slice(0, 80);
    const ends = [...step.matchAll(/^ci-count: (.+) ended with (\d+)$/gm)];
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

/**
 * Errors outside any test: every one that Vitest puts under a banner of its own, and what its or Playwright's total names beyond them.
 * `file` is the test file that Vitest names for it. A crashed test process gets none.
 */
export function outsideErrors(log) {
  const lines = strip(log).split('\n');
  const errors = lines.flatMap((line, index) => {
    if (!/^⎯{2,} [A-Z][\w ]*(?:Error|Exception|Rejection) ⎯{2,}$/.test(line.trim())) return [];
    // Up to the next banner or the totals: the test file is named below the stack.
    const end = lines.findIndex((next, at) => at > index && /^⎯{2,} [A-Z]|^Test Files /.test(next.trim()));
    const text = lines.slice(index + 1, end < 0 ? undefined : end);
    const error = text.find((next) => next.trim())?.trim().slice(0, 300) ?? 'no text';
    // "Worker exited unexpectedly [...] while running test file X": which of its tests never ran is for a person to see.
    const crash = text.map((next) => next.trim()).find((next) => /Worker exited/.test(next));
    if (crash || error.includes('[vitest-pool')) return [{ error: [...new Set([error, crash ?? error])].join(' | ').slice(0, 400), file: '' }];
    return [{ error, file: text.map((next) => /^This error originated in "([^"]+)" test file/.exec(next.trim())?.[1]).find(Boolean) ?? '' }];
  });
  const total = lines.reduce((sum, line) => sum + Number(/^\s+Errors\s+(\d+) errors?$/.exec(line)?.[1] ?? 0), 0);
  if (total > errors.length) errors.push({ error: `${total - errors.length} more in Vitest's total than were read`, file: '' });
  return [...errors, ...lines.filter((line) => /^\s+\d+ errors? (?:was|were) not a part of any test/.test(line)).map((line) => ({ error: line.trim(), file: '' }))];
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
  const loose = [...(known.byDesign ?? []), ...(known.read ?? [])].filter((row) => !row.title || !row.error || !row.at || /length of #|to deeply equal \{[^}]*: #/.test(row.error) || !telling(row));
  if (loose.length) throw new Error(`Rows that would cover other faults too: ${loose.map((row) => `${row.title}: ${row.error ?? 'no error'}`).join('; ')}`);
  const wide = (known.elsewhere ?? []).filter((row) => !row.where || !/^job .{4}|^[^/]+\/.{4}/.test(row.path));
  if (wide.length) throw new Error(`Rows that leave out too much, or don't say where it runs: ${wide.map((row) => row.path).join('; ')}`);
  const forAll = (known.read ?? []).filter((row) => !row.pr && known.guards?.some((guard) => guard.never && plain(guard.title) === plain(row.title) && plain(guard.at) === plain(row.at)));
  if (forAll.length) throw new Error(`Rows for a line that is read for each change, without the pull request they were read in: ${forAll.map((row) => row.title).join('; ')}`);
  return known;
}

/**
 * What the finished jobs of one run show. The run under test and the line's runs are both read with this.
 * `reds`: by title, every failing test, every error outside a test and every red step without a test title, each with its file and
 * all its errors. `person` marks one that no other run can explain. `cut`: by job, why it has no whole result. `missing`: logs that
 * weren't there. `whole`: by name, the jobs that ran to their end, with the log and the test files that ran. With `every`, a red test
 * in a green job counts too.
 */
export function readRun({ jobs, summaryJobs = [], dirs = {}, every = false }) {
  const reds = new Map();
  const cut = new Map();
  const missing = [];
  const whole = new Map();
  const add = (red) => {
    const before = reds.get(red.title);
    // The same title in a second job adds the errors that could be read: each of them has to be explained.
    const read = [...before?.errors ?? [], ...red.errors].filter(({ error }) => error);
    if (before) Object.assign(before, { errors: read.length ? read : red.errors, person: before.person || red.person, suite: before.suite || red.suite });
    else reds.set(red.title, red);
  };
  for (const job of jobs) {
    // Without a log that was asked for there's no evidence, in a green job neither.
    if (job.logError) { missing.push(`${job.name}: no log (${job.logError})`); continue; }
    if (!['success', 'skipped', 'failure'].includes(job.conclusion)) { cut.set(job.name, job.conclusion ?? 'not finished'); continue; }
    whole.set(job.name, { green: job.conclusion === 'success', skipped: job.conclusion === 'skipped', ran: job.log ? filesRun(job.log, dirs) : new Set(), partly: job.log ? filesWithSkips(job.log, dirs) : new Set(), log: job.log ?? '' });
    if (job.conclusion !== 'failure' && !(every && job.log)) continue;
    if (summaryJobs.includes(job.name)) continue;
    if (!job.log) { missing.push(`${job.name}: no log`); continue; }
    // The watchdog of a stuck file cancels the rest of the run (scripts/ci/stalled-file-reporter.mjs).
    if (/^\[stalled-file-reporter\] stopping the run/m.test(strip(job.log))) { whole.delete(job.name); cut.set(job.name, 'stopped at a stuck file'); continue; }
    for (const failure of readFailures(job.log, dirs)) add({ ...failure, job: job.name });
    for (const { error, file } of outsideErrors(job.log)) add({ title: `outside any test in ${file || job.name}`, file, errors: [{ error, at: '' }], job: job.name, person: !file });
    if (job.conclusion !== 'failure') continue;
    const parts = redParts(job.log);
    for (const part of parts.length ? parts : [{ name: '', text: job.log }]) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      const errors = jobErrors(part.text).filter((line) => !/^Process completed with exit code/.test(line));
      const shown = errors.length ? errors : [part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title'];
      add({ title: `job ${job.name}${part.name ? `: ${part.name}` : ''}`, file: '', errors: shown.map((error) => ({ error: error.slice(0, 300), at: '' })), job: job.name, person: !errors.length });
    }
  }
  return { reds, cut, missing, whole };
}

const same = (one, two) => Boolean(one.error) && errorShape(one.error) === errorShape(two.error) && one.at === two.at;

/**
 * Is there proof that this title was green in that look? A green job is. In a red job that ran to its end, Playwright prints each
 * green title; Vitest prints only the file, so there the file has to have run, and no hook around the test may have failed.
 */
function wasGreen({ reds, whole }, { title, file, job }) {
  const { green, ran, log } = whole.get(job) ?? {};
  if (!whole.has(job) || reds.has(title)) return false;
  if (green || !file) return Boolean(green);
  if (title.startsWith('[')) return greenTitles(log).includes(title);
  return ran.has(file) && ![...reds.values()].some((red) => red.file === file && (title.startsWith(`${red.title} >`) || red.title.endsWith(' ]')));
}

const allRan = ({ whole }) => new Set([...whole.values()].flatMap(({ ran }) => [...ran]));

/** The looks at one run: its first attempt, and what ran again in each later one. A title that was red once and green once goes to `once`. */
export function joinLooks(looks) {
  const joined = { reds: new Map(), once: [], cut: new Map(), missing: looks.flatMap((look) => look.missing), ran: new Set(), partly: new Set(), greens: new Set(), ended: new Set() };
  for (const look of looks) {
    // What counts is the last time a job ran: one that was cut off then has no result.
    for (const [name, { skipped }] of look.whole) { joined.cut.delete(name); if (!skipped) joined.ended.add(name); }
    for (const [name, why] of look.cut) joined.cut.set(name, why);
    for (const file of allRan(look)) joined.ran.add(file);
    for (const { partly, log } of look.whole.values()) {
      for (const file of partly) joined.partly.add(file);
      for (const title of greenTitles(log)) joined.greens.add(title);
    }
  }
  for (const title of new Set(looks.flatMap((look) => [...look.reds.keys()]))) {
    const shown = looks.map((look) => look.reds.get(title)).filter(Boolean);
    const red = { ...shown.at(-1), errors: shown.flatMap((one) => one.errors), suite: shown.some((one) => one.suite) };
    red.twice = shown.some((one, index) => shown.slice(index + 1).some((later) => one.errors.some((error) => later.errors.some((other) => same(error, other)))));
    if (shown.length === 1 && !red.person && looks.some((look) => wasGreen(look, red))) joined.once.push({ ...red, error: red.errors[0].error }); else joined.reds.set(title, red);
  }
  return joined;
}

/** In how many of the line's runs does this title show this error, on the same line of the test? */
const timesShown = (line, title, error) => line.filter((run) => run.reds.get(title)?.errors.some((shown) => same(error, shown))).length;

/**
 * `run` comes from joinLooks, each entry of `line` from readRun, with the `id` of its run. `before` is what the line's newest run
 * showed, with every log read, for a change to the suite itself; `there` says whether a path is still in the tree that was tested.
 * `inFile` says whether a test file on the line holds these words. `line` begins with the newest run. `pr` is the number of the pull request.
 * @param {{ run: ReturnType<typeof joinLooks>, pr?: string, line: { id: number, reds: Map<string, object>, cut: Map<string, string>, missing: string[] }[], known: object, ownTests?: string[], before?: ReturnType<typeof readRun>, there?: (path: string) => boolean, inFile?: (file: string, words: string) => boolean, changed?: string[] }} input
 */
export function judge({ run: { reds, once: both, cut, missing, ran, partly, greens, ended }, pr, line, known, ownTests = [], changed = ownTests, before, there = () => true, inFile = () => true }) {
  const guard = (red, { at }) => known.guards?.find((row) => plain(row.title) === red.title && plain(row.at) === at);
  const never = (red) => red.errors.some((error) => guard(red, error)?.never);
  const once = both.filter((red) => !never(red));
  const read = known.read?.filter((row) => !row.pr || String(row.pr) === pr) ?? [];
  const list = (jobs) => [...jobs].map(([name, why]) => `${name}: ${why}`);
  const verdict = { own: [], unread: [...list(cut), ...missing], standing: 0, chance: [], once, byDesign: [], read: [], notRun: [], elsewhere: [], gone: [], titles: reds.size + both.length - once.length,
    compared: line.map((run) => `run ${run.id}: ${run.reds.size} reds${run.cut.size ? `; without a whole result: ${list(run.cut).join(', ')}` : ''}`) };
  if (line.length < NEWEST) verdict.unread.push(`the line has ${line.length} whole runs, not ${NEWEST}`);
  for (const run of line) verdict.unread.push(...run.missing.map((entry) => `the line's run ${run.id}, ${entry}`));
  const wide = [...ran].filter((path) => path.includes('*')).map((path) => new RegExp(`^${path.split('*').map((part) => part.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('[^/]*')}$`));
  const didRun = (file) => ran.has(file) || ran.has(cargoTarget(file)) || wide.some((path) => path.test(file)) || [...reds.values()].some((red) => red.file === file);
  const elsewhere = (path) => known.elsewhere?.some((row) => path.startsWith(row.path));
  /**
   * "path/of/file > words of its title > more of them", each as it stands in the file: the file ran, and no failing title has them all.
   * Playwright prints each green title. Vitest prints only how many of a file were skipped: then this could be one of them. A case that
   * was renamed or taken out is red nowhere either, so its words have to be in the file still.
   */
  const twinGreen = (twin) => {
    const [file, ...words] = twin.split(' > ');
    const its = (title) => words.every((part) => title.includes(part));
    if (!words.length || changed.includes(file) || !words.every((part) => inFile(file, part)) || [...reds.values()].some((red) => red.file === file && (red.suite || its(red.title)))) return false;
    return ran.has(file) && (file.startsWith('tests/e2e/') ? [...greens].some((title) => title.includes(file) && its(title)) : !partly.has(file));
  };
  for (const red of [...reds.values(), ...both.filter(never)]) {
    const byDesign = matching(known.byDesign ?? [], red);
    if (byDesign.some((row) => row.twin && twinGreen(row.twin))) { verdict.byDesign.push(red); continue; }
    if (matching(read, red).length && !ownTests.includes(red.file)) { verdict.read.push(red); continue; }
    const shown = red.errors.map((error) => {
      const unknown = red.person || /^AggregateError\b/.test(error.error);
      return { ...error, times: unknown ? 0 : timesShown(line, red.title, error), stands: !unknown && timesShown(line.slice(0, NEWEST), red.title, error) === NEWEST };
    });
    // On the line now, or by chance: then not twice here, no failed suite, not in a test file that the change edits, and with a
    // failing line and an error that tell it apart. A guard is never red by chance: all of the runs, or a person reads it.
    const passes = (error) => !byDesign.length && (guard(red, error) ? !guard(red, error).never && error.times >= LINE_RUNS
      : error.stands || (error.times > 0 && error.at && !red.twice && !red.suite && telling(error) && !timedOut(error) && !ownTests.includes(red.file)));
    const open = shown.filter((error) => !passes(error));
    if (!open.length) {
      if (shown.every((error) => error.stands)) verdict.standing += 1; else verdict.chance.push(red);
      continue;
    }
    // Beside a known error the new one is what a person has to read, with what the line shows under the same title.
    const words = (errors) => [...new Set(errors)].join(' ; also: ').slice(0, 600);
    verdict.own.push({ ...red, error: words(open.map(({ times, ...error }) => [error.error, times && `(in ${times} of the line's ${line.length} runs)`, guard(red, error)?.never && '(a line that a person reads each time)', byDesign.length && `(red on purpose, and nothing shows that its twin is green here: ${byDesign[0].twin})`].filter(Boolean).join(' '))),
      line: words(line.flatMap((run) => run.reds.get(red.title)?.errors ?? []).map(({ error }) => error)) });
  }
  for (const file of ownTests) if (!didRun(file)) (elsewhere(file) ? verdict.elsewhere : verdict.notRun).push(file);
  // A red step or a cut-off job explains what didn't run after it: that comes first.
  if (before && !verdict.own.length && !cut.size) {
    // A suite in several parts may be cut differently: there the files count, and elsewhere the job's name.
    const suite = (name) => name.replace(/ \(\d+\/\d+\)/, '');
    const here = new Set([...ended, ...cut.keys()].map(suite));
    const jobs = [...before.whole].filter(([name, { skipped }]) => !skipped && suite(name) === name && !here.has(name)).map(([name]) => `job ${name}`);
    const files = [...allRan(before)].filter((file) => !didRun(file) && (/[* ]/.test(file) || there(file)));
    verdict.gone.push(...[...jobs, ...files].filter((path) => !elsewhere(path)));
    verdict.unread.push(...before.missing.map((entry) => `the line's newest run, ${entry}`));
  }
  /** The jobs that are worth a second look. */
  verdict.again = [...new Set([...verdict.own.map((red) => red.job), ...cut.keys()])];
  verdict.state = verdict.unread.length ? 'pending' : verdict.own.length || verdict.notRun.length || verdict.gone.length ? 'failure' : 'success';
  return verdict;
}

export function describe(verdict, runId, tip) {
  const head = `run ${runId} on tip ${tip.slice(0, 8)}: `;
  const text = verdict.state === 'pending' ? `no verdict, ${verdict.unread.length} without a result: ${verdict.unread[0]}`
    : verdict.state === 'success' ? `0 OWN (${verdict.standing} standing, ${verdict.chance.length} known by chance, ${verdict.once.length} red once and green once)`
      : verdict.own.length ? `${verdict.own.length} to read: ${verdict.own.map((entry) => entry.title.split(/ [>›] /).at(-1)).join('; ')}`
        : verdict.gone.length ? `${verdict.gone.length} that ran on the line did not run here: ${verdict.gone.map((path) => path.split('/').at(-1)).join('; ')}`
        : `no log shows that this ran: ${verdict.notRun.map((file) => file.split('/').at(-1)).join('; ')}`;
  return (head + text).slice(0, 140);
}

export function report(verdict, line) {
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}`
    : `- ${row.title}\n  - \`${row.error || 'no error line found'}\` (${row.job})${row.line ? `\n  - on the line: \`${row.line}\`` : ''}`)), ''] : []);
  return [`## ${line}`, '', `${verdict.titles} reds, ${verdict.standing} of them with the same error in each of the line's newest ${NEWEST} runs. ${verdict.compared.length} of its runs were read.`, '',
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Own test files of which no log shows that they ran', verdict.notRun),
    ...list('Ran on the line and not here, and the change is to the suite itself', verdict.gone), ...list('Own test files that run elsewhere', verdict.elsewhere),
    ...list('Read by a person before', verdict.read), ...list('By chance: the same error in at least one of the line\'s runs', verdict.chance),
    ...list('Red once and green once: cleared', verdict.once),
    ...list('Red by design (twin green)', verdict.byDesign), ...list('Compared with these runs of the line', verdict.compared)].join('\n');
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

/** The jobs of a run (or of one attempt of it), without the count's own. */
async function listJobs(repo, run, attempt) {
  return (await gh([`repos/${repo}/actions/runs/${run}/${attempt ? `attempts/${attempt}/` : ''}jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion,started_at,completed_at}|@json']))
    .trim().split('\n').map((line) => JSON.parse(line))
    // count-start.yml calls the suite as its job `suite`, and GitHub puts that name in front. Its own job is no part of the suite.
    .filter((job) => job.name !== 'Is a run due').map((job) => ({ ...job, name: job.name.replace(/^suite \/ /, '') }))
    .filter((job) => !SELF.test(job.name));
}

/** Adds the logs of the red jobs, and with `green` of the green ones: six at a time. */
async function addLogs(repo, jobs, green = false) {
  const wanted = jobs.filter((job) => !job.log && (job.conclusion === 'failure' || (green && job.conclusion === 'success')));
  for (let index = 0; index < wanted.length; index += 6) {
    await Promise.all(wanted.slice(index, index + 6).map(async (job) => {
      job.log = await jobLog(`repos/${repo}/actions/jobs/${job.id}/logs`).catch((error) => { job.logError = String(error.stderr || error.message).trim().slice(0, 120); return ''; });
    }));
  }
  return jobs;
}

/**
 * Adds the logs of a finished run's red jobs with one request: GitHub packs a run's logs into a zip, one text file for each job.
 * A job that isn't in it, as after a second attempt, is asked for by itself.
 */
async function addPacked(repo, id, jobs) {
  const dir = mkdtempSync(join(tmpdir(), 'line-run-'));
  try {
    const { stdout } = await exec('gh', ['api', `repos/${repo}/actions/runs/${id}/logs`], { encoding: 'buffer', maxBuffer: 1 << 28 });
    writeFileSync(join(dir, 'logs.zip'), stdout);
    await exec('unzip', ['-q', join(dir, 'logs.zip'), '-d', dir], { maxBuffer: 1 << 24 });
    // "0_Build.txt", "-3_e2e shard (1_5).txt": a number, and the name with _ for what a file name can't hold.
    const files = new Map(readdirSync(dir).filter((name) => name.endsWith('.txt')).map((name) => [name.replace(/^-?\d+_|\.txt$/g, ''), name]));
    for (const job of jobs.filter(({ conclusion }) => conclusion === 'failure')) {
      const name = files.get(job.name.replace(/[/:]/g, '_'));
      if (name) job.log = readFileSync(join(dir, name), 'utf8');
    }
  } catch (error) { console.error(`run ${id}: no packed logs (${String(error.stderr || error.message).trim().slice(0, 120)}); one by one`); }
  finally { rmSync(dir, { recursive: true, force: true }); }
  return addLogs(repo, jobs);
}

/** What a run of the line shows: from the store, or from its logs. Nothing if a job was cut off: its reds would be missing, and look like chance. */
async function lineRun(repo, id, store, options) {
  const path = store && join(store, `${id}.json`);
  const keep = (shown) => {
    if (!path) return;
    mkdirSync(store, { recursive: true });
    writeFileSync(path, JSON.stringify(shown));
    // Both lines share the store. A hundred hold fifteen of the slower one too.
    for (const old of readdirSync(store).sort((one, two) => parseInt(two, 10) - parseInt(one, 10)).slice(100)) rmSync(join(store, old));
  };
  if (path && existsSync(path)) {
    const { reds, cut } = JSON.parse(readFileSync(path, 'utf8'));
    return reds && { id, reds: new Map(reds), cut: new Map(cut), missing: [] };
  }
  const jobs = await listJobs(repo, id);
  if (jobs.some((job) => !['success', 'skipped', 'failure'].includes(job.conclusion))) { keep({}); return undefined; }
  const read = readRun({ jobs: await addPacked(repo, id, jobs), ...options });
  if (!read.missing.length) keep({ reds: [...read.reds], cut: [...read.cut] });
  return { id, ...read };
}

/**
 * The line's finished runs that began before this run and had ended when its last job did, the newest first: a later count of it finds
 * the same. More than half of all runs are cancelled by the next landing, so those are not asked for.
 */
async function lineRuns(repo, line, run, { created_at: start, end }) {
  const pages = await Promise.all(['failure', 'success'].map((status) => gh([
    `repos/${repo}/actions/workflows/fix-line-ci.yml/runs?branch=${line}&event=push&status=${status}&per_page=50&created=${encodeURIComponent(`<=${start}`)}`,
    '--jq', '[.workflow_runs[]|{id,updated_at}]'])));
  return pages.flatMap((page) => JSON.parse(page)).filter(({ id, updated_at: ended }) => id < Number(run) && ended <= end)
    .sort((one, two) => two.id - one.id).map(({ id }) => id);
}

async function main() {
  const { values } = parseArgs({ options: { run: { type: 'string' }, repo: { type: 'string', default: process.env.GITHUB_REPOSITORY },
    pr: { type: 'string' }, base: { type: 'string', default: '' }, line: { type: 'string' }, out: { type: 'string' }, store: { type: 'string' },
    root: { type: 'string', default: fileURLToPath(new URL('../..', import.meta.url)) },
    known: { type: 'string', default: fileURLToPath(new URL('./known-reds.json', import.meta.url)) } } });
  const known = checkKnown(JSON.parse(readFileSync(values.known, 'utf8')));
  const packages = (await exec('git', ['-C', values.root, 'ls-files', 'package.json', '*/package.json'])).stdout.trim().split('\n');
  const dirs = Object.fromEntries(packages.map((path) => [JSON.parse(readFileSync(join(values.root, path), 'utf8')).name, path.replace(/\/?package\.json$/, '')]).filter(([name]) => name));
  const options = { summaryJobs: known.summaryJobs, dirs };
  const { repo, run } = values;
  const about = JSON.parse(await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '{event,created_at,head_branch,head_sha,run_attempt,merge:([.referenced_workflows[]|select(.path|contains("/fix-line-ci.yml@"))|.sha][0])}']));
  // The pull request's own line; without one, the line that this run was started for.
  const pull = values.pr ? JSON.parse(await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '{line:.base.ref,head:.head.sha,changed:.changed_files}'])) : undefined;
  const branch = values.line ?? pull?.line ?? (about.event === 'push' ? about.head_branch : 'fix-line');
  const changes = pull ? (await gh([`repos/${repo}/pulls/${values.pr}/files?per_page=100`, '--paginate', '--jq', '.[]|[.status,.filename,.previous_filename]|@tsv'])).trim().split('\n').map((row) => row.split('\t')) : [];
  const listed = changes.length;
  const files = changes.flatMap(([, ...paths]) => paths);
  const ownTests = changes.filter(([status, file]) => status !== 'removed' && holdsTests(file)).map(([, file]) => file);
  // A change to the suite itself could leave out a test, or take a red one for green.
  const every = files.some((file) => SUITE.test(file));
  // Else green logs are needed only to see that the change's own tests ran and that a twin is green.
  const green = Boolean(every || ownTests.length || known.byDesign?.length);
  const looks = [];
  const jobs = new Map();
  for (let attempt = 1; attempt <= about.run_attempt; attempt += 1) {
    // A later attempt lists every job; one that didn't run again has its old start.
    const fresh = (await listJobs(repo, run, attempt)).filter((job) => jobs.get(job.name)?.started_at !== job.started_at);
    for (const job of fresh) jobs.set(job.name, job);
    looks.push(readRun({ jobs: await addLogs(repo, fresh, green), ...options, every }));
  }
  const end = [...jobs.values()].map((job) => job.completed_at ?? '').sort().at(-1);
  const line = [];
  for (const id of await lineRuns(repo, branch, run, { ...about, end })) {
    if (line.length === LINE_RUNS) break;
    const read = await lineRun(repo, id, values.store, options);
    if (read) line.push(read);
  }
  // A run on a pull request names that request's head as its commit; the merge stands with the suite that count-start.yml calls.
  const commit = about.merge ?? about.head_sha;
  const before = every && line.length ? readRun({ jobs: await addLogs(repo, await listJobs(repo, line[0].id), true), ...options }) : undefined;
  const tree = before && new Set((await gh([`repos/${repo}/git/trees/${commit}?recursive=1`, '--jq', 'if .truncated then error("not the whole tree") else .tree[].path end'])).split('\n'));
  const inFile = (file, words) => existsSync(join(values.root, file)) && readFileSync(join(values.root, file), 'utf8').includes(words);
  const verdict = judge({ run: joinLooks(looks), pr: values.pr, line, known, ownTests, changed: files, before, there: (path) => tree.has(path), inFile });
  // The status names the commit of the line that the run stands on, so that a reader sees whether the line has moved since.
  const tip = values.base || (await gh([`repos/${repo}/compare/${branch}...${commit}?per_page=1`, '--jq', '.merge_base_commit.sha'], 1).catch(() => '')).trim() || 'unknown';
  const head = pull ? process.env.HEAD_SHA || pull.head : '';
  const held = head && (await gh([`repos/${repo}/compare/${head}...${commit}?per_page=1`, '--jq', '.merge_base_commit.sha'], 2).catch(() => '')).trim();
  if (held !== head) { verdict.unread.unshift(`the run does not hold ${head.slice(0, 8)}`); verdict.state = 'pending'; }
  if (pull && listed < pull.changed) { verdict.unread.unshift(`GitHub lists ${listed} of ${pull.changed} changed files`); verdict.state = 'pending'; }
  const status = describe(verdict, run, tip);
  const text = report(verdict, status);
  console.log(text);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  if (values.out) writeFileSync(values.out, JSON.stringify({ line: status, ...verdict, again: verdict.again.map((name) => jobs.get(name)?.id) }, null, 1));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await main();
