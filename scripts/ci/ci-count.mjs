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
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { promisify, parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';

const exec = promisify(execFile);
const SELF = /^Count of own reds/;
// Actions includes checks attached to the same commit by other workflows.
// Skipped jobs still matter: a skipped required journey is not a pass.
const isJob = job => job.conclusion === 'skipped' || job.labels?.length || job.steps?.length;
const JOURNEYS = /(?:^| \/ )fork journeys \(own server\)(?: \/ e2e native)?$/;
const JOURNEY_CONFIGS = JSON.parse(readFileSync(new URL('../../tests/e2e/native-configs.json', import.meta.url), 'utf8'))
  .configs.filter(entry => entry.journeys).map(entry => entry.config);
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
  const [, seen, wanted] = /^(.*?Error: expected .*?)( (?:not )?to (?:be|have|deeply|equal|match|contain|include)\b.*)$/.exec(text) ?? [null, text, ''];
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

export const failureKey = ({ title, error, at, file }) => error?.trim()
  ? JSON.stringify([file ?? '', plain(title), errorShape(error), plain(at ?? '')]) : null;

const keyFor = ({ title, file }, shown) => failureKey({ title, file, ...shown });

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
export const telling = (row) => (row.at ?? '').replace(/^\d+: /, '').replace(/\.(?:not\.)?to\w+\([^)]*\);?|\bawait\b|\s/g, '').length >= 8 || Boolean(row.error && legacyShape(row.error.split(' | detail ')[0]).replace(COMMON, '').length >= 6);

/** `dirs` maps a package name to its folder. Vitest prints the project and a path inside it, or a path below the folder it runs in. */
const placed = (project, path, root, dirs) => (dirs[project] !== undefined ? [dirs[project], path] : [root, path]).filter(Boolean).join('/');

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
  const errorsAfter = (index, browser) => {
    const errors = [];
    let open = null;
    let source = '';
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
          ? !collecting && /^\s*\w*Error(?: \[\w+\])?:/.test(line)
          : next < index + 30 && ERROR_LINE.test(line);
      if (starts) {
        const raw = line.trim();
        const normalized = errorShape(raw);
        const text = normalized.length > 300 ? normalized.slice(0, 300) + ' … ' + fingerprint(raw) : normalized;
        // "toBeVisible() failed", then "element(s) not found": one error in two lines. Every other line starts one of its own,
        // and an error without a code frame cannot match a row with an assertion.
        if (browser && open && /^Error: element\(s\) not found/.test(text)) open.error = `${open.error} | ${text}`.slice(0, 400);
        else {
          errors.push(open = { error: text, at: '', detail: [] });
          inCause = false;
          source = '';
          collecting = true;
        }
        continue;
      }
      if (!open) continue;
      if (/^\s*Caused by:/.test(line)) {
        inCause = true;
        collecting = true;
      }
      const stack = /^\s*(?:❯|at)\s+/.test(line);
      const frame = /^\s*>?\s*(\d+)\s*\|\s*(.*)$/.exec(line);
      if (stack || frame || /^\s*\|\s*\^/.test(line)) collecting = false;
      if (open && /^\s*Test Files\s+\d+ failed/.test(line)) collecting = false;
      // Preserve multiline values, not just the +/- headings. Do not include
      // browser attachments or elapsed call-log timings in the comparison.
      if (browser && /^\s*(?:Call [Ll]og|Error Context|attachment #)/.test(line)) collecting = false;
      if (collecting && line.trim()) open.detail.push(line);
      if (inCause) continue;
      if (stack && !open.at) {
        const site = /([^/\\\s()]+\.[cm]?[jt]sx?):(\d+):\d+\)?\s*$/.exec(line);
        if (site) open.at = site[1] + ':' + site[2];
      }
      if (frame) source = frame[1] + ': ' + plain(frame[2]);
      if (source && /^\s+\|\s+\^/.test(line)) {
        open.at = source;
        if (browser) open = null;
        else source = '';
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
        const path = /file:\/\/\/home\/runner\/work\/[^/]+\/[^/]+\/(.+):\d+:\d+/.exec(frame)?.[1];
        if (path?.endsWith('/' + nodePath)) { nodePath = path; break; }
      }
    }
    const file = vitest ? placed(vitest[2], vitest[3], root, dirs) : browser ? browser[2] : nodePath || '';
    const errors = errorsAfter(index, Boolean(browser)).map(({ error, at, detail }) => ({
      error: detail?.some(line => !/^\s*(?:[-+] (?:Expected|Received):?|\+ actual - expected)\s*$/.test(line))
        ? error + ' | detail ' + fingerprint(detail.join('\n')) : error,
      at: at || (browser && /:(\d+):\d+ ›/.exec(hit[1])?.[1]) || '',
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
  return hit ? hit[1].replace(/^\/home\/runner\/work\/[^/]+\/[^/]+\/?/, '') : undefined;
}

/** Test files of which at least one test ran in this log. A file whose tests were all skipped is not among them. */
export function filesRun(log, dirs = {}, complete = new Map()) {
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
    const vitest = /^\s*([✓❯✘×↓])\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) \((\d+) tests?( \|[^)]*)?\)/.exec(line);
    if (vitest) {
      const [, mark, project, path, count, partial] = vitest;
      const file = placed(project, path, root, dirs);
      if (mark !== '↓' && Number(count) > 0) ran.add(file);
      // Vitest normally prints only the file total. A skipped/todo case
      // could be the very counterpart we need, even under a green check.
      const allPassed = mark === '✓' && Number(count) > 0 && !partial;
      complete.set(file, allPassed && complete.get(file) !== false);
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

// A bare assertion heading is not evidence, nor is a hash of just two labels.
const hasEvidence = row => Boolean(row.at?.trim() || / \| detail [a-f0-9]{20}$/.test(row.error ?? ''));

/** A row that can't tell faults apart would wave through a new one: refuse the whole list. */
export function checkKnown(known) {
  for (const row of known.standing ?? []) {
    if (!row.title?.trim() || !row.error?.trim() || !hasEvidence(row)) throw new Error('Missing error, assertion or values: ' + row.title);
  }
  const exceptions = [...(known.intermittent ?? []).filter(row => !row.reviewOnly), ...(known.byDesign ?? [])];
  const loose = exceptions.filter(row => !row.title || !row.error || !row.at || /length of #|to deeply equal \{[^}]*: #/.test(row.error) || !telling(row));
  if (loose.length) throw new Error(`Rows that would cover other faults too: ${loose.map((row) => `${row.title}: ${row.error ?? 'no error'}`).join('; ')}`);
  return known;
}

// Only the signer supplies a verified PR and the workflow's bare job names. A skipped job
// has no log of its own, so require independent evidence from this same tested merge.
function verifiedSkippedJobIds(jobs, pr) {
  if (!pr || typeof pr.fullCi !== 'boolean' || ![pr.base, pr.head].every(sha => /^[a-f0-9]{40}$/.test(sha))
    || !Array.isArray(pr.files) || pr.files.some(file => /^\.github\/workflows\/(?:count-start|fix-line-ci|e2e-native)\.yml$/.test(file))) return [];

  const unique = job => Number.isSafeInteger(job.id) && job.id > 0 && !job.logError && job.status === 'completed'
    && jobs.filter(other => other.id === job.id || other.name === job.name).length === 1;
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
  // The line leaves the upstream selection plan empty and runs its own count only outside PRs.
  const allowed = new Set(['Select Vitest files', 'Count of own reds']);
  const release = proof('Check release inputs');
  if (release?.merge === gate.merge && /^No release inputs changed; skipping Canary Dry Run\.\r?$/m.test(release.log)) {
    allowed.add('Canary Dry Run');
  }
  return jobs.filter(job => job.conclusion === 'skipped' && !job.steps?.length && allowed.has(job.name) && unique(job))
    .map(job => job.id);
}

/**
 * @param {{ jobs: { id?: number, status?: string, steps?: unknown[], name: string, conclusion: string | null, log?: string, logError?: string }[], known: object, ownTests?: string[], dirs?: Record<string, string>, pr?: {base:string, head:string, files:string[], fullCi:boolean} }} input
 */
export function judge({ jobs, known, ownTests = [], dirs = {}, pr }) {
  const standing = new Set((known.standing ?? []).filter(hasEvidence).map(failureKey).filter(Boolean));
  const review = new Set((known.standing ?? []).filter(row => row.reviewOnly).map(failureKey));
  const tracked = new Map([...(known.standing ?? []), ...(known.intermittent ?? [])]
    .filter(row => row.tracking).map(row => [plain(row.title), row.tracking]));
  // A recorded observation is not permission to ignore a missing message or an unread assertion.
  const chance = new Set((known.intermittent ?? []).filter(row => !row.reviewOnly && row.at).map(failureKey).filter(Boolean));
  const listed = new Set((known.standing ?? []).map(row => plain(row.title)));
  const verdict = { own: [], unread: [], standing: 0, changed: [], chance: [], byDesign: [], notRun: [], titles: 0,
    verifiedSkippedJobIds: verifiedSkippedJobIds(jobs, pr) };
  const seen = new Map();
  const ran = new Set();
  const complete = new Map();
  // The workflow supplies its gate. By hand, count a full run unless count-start skipped the suite itself.
  const full = process.env.FULL_CI !== 'false' && !jobs.some(job => job.name === 'suite' && job.conclusion === 'skipped');
  if (full && !jobs.some(job => JOURNEYS.test(job.name))) verdict.unread.push('fork journeys (own server): missing job');
  for (const job of jobs) {
    // Without a log that was asked for there's no evidence, in a green job neither.
    if (job.logError) { verdict.unread.push(`${job.name}: no log (${job.logError})`); continue; }
    if (full && JOURNEYS.test(job.name)) {
      if (job.conclusion === 'skipped') verdict.unread.push(`${job.name}: skipped`);
      // A known red only accounts for its own exit. A killed script may never reach the remaining configs.
      if (job.conclusion === 'success' || job.conclusion === 'failure') {
        const finished = new Set([...strip(job.log ?? '').matchAll(ENDED)].map(mark => mark[1]));
        for (const config of JOURNEY_CONFIGS) if (!finished.has(config)) verdict.notRun.push(config);
      }
    }
    if (job.log && job.conclusion !== 'skipped') for (const file of filesRun(job.log, dirs, complete)) ran.add(file);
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
      const shown = fresh[0] ?? errors[0] ?? part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title';
      verdict.own.push({ title: `job ${job.name}${part.name ? `: ${part.name}` : ''}`, error: shown.slice(0, 300), job: job.name });
    }
  }
  verdict.titles = seen.size;
  const didRun = (file) => ran.has(file) || [...seen.values()].some((failure) => failure.file === file);
  const twinGreen = (twin) => {
    const [file, ...title] = twin.split(' > ');
    return Boolean(title.at(-1)?.trim()) && complete.get(file) === true &&
      ![...seen.values()].some(failure => failure.file === file);
  };
  for (const failure of seen.values()) {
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
    if (!failure.suite && !ownTests.includes(failure.file) && keys.every(key => key && chance.has(key))) {
      verdict.chance.push(failure);
      continue;
    }
    // Beside a known error the new one is what a person has to read.
    verdict.own.push({ ...failure, error: [...new Set(failure.errors.map((shown) => shown.error))].join(' ; also: ').slice(0, 600) });
  }
  for (const file of ownTests) if (!didRun(file)) verdict.notRun.push(file);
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
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}` : `- ${row.title}${row.tracking ? ' (' + row.tracking + ')' : ''}\n  - \`${row.error || 'no error line found'}\` (${row.job})`)), ''] : []);
  return [`## ${line}`, '', `${verdict.titles} failing titles, ${verdict.standing} of them standing on the line.`, '',
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Own test files of which no log shows that they ran', verdict.notRun), ...list('Known by chance (title and error match)', verdict.chance),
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

export function learn({ jobs, known, dirs, run, base }) {
  const learned = judge({ jobs, known: { ...known, standing: [], intermittent: [], byDesign: [], unhandled: [] }, dirs });
  const incomplete = [...learned.unread, ...learned.notRun];
  if (incomplete.length) throw new Error(`Not a whole run: ${incomplete.join('; ')}`);
  // Never turn a conditional exception into a permanent one on the next refresh.
  const conditional = new Set([...(known.byDesign ?? []), ...(known.intermittent ?? [])].map(row => plain(row.title)));
  const reviewRows = (known.standing ?? []).filter(row => row.reviewOnly);
  const tracked = new Map(reviewRows.map(row => [plain(row.title), row.tracking]));
  // One clean run is not a decision to waive a tracked fault on its return.
  const rows = new Map(reviewRows.map(row => [failureKey(row), row]));
  for (const failure of learned.own) {
    if (failure.file === undefined || conditional.has(failure.title)) continue;
    if (failure.suite || failure.errors.some(shown => !shown.error)) throw new Error('Cannot learn a suite or a missing error: ' + failure.title);
    for (const shown of failure.errors) {
      const row = { title: failure.title, error: errorShape(shown.error), file: failure.file, at: shown.at };
      if (!hasEvidence(row)) throw new Error('Cannot learn a failure without a line or values: ' + row.title);
      if (tracked.has(plain(row.title))) Object.assign(row, { reviewOnly: true, tracking: tracked.get(plain(row.title)) });
      rows.set(failureKey(row), row);
    }
  }
  const standing = [...rows.values()].sort((one, two) => one.title < two.title ? -1 : one.title > two.title ? 1 : 0);

  const unhandled = [...new Set(learned.own.filter(row => row.title.startsWith('outside any test')).map(row => legacyShape(row.error)))];
  return {
    list: checkKnown({ ...known, line: base || known.line, run: Number(run), standing, unhandled }),
    unnamed: learned.own.filter(row => row.title.startsWith('job ')),
  };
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
  const listed = (await gh([`repos/${repo}/actions/runs/${run}/jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion,labels,steps:((.steps // [])|map(.number))}|@json']))
    .trim().split('\n').filter(Boolean).map((line) => JSON.parse(line)).filter((job) => isJob(job) && !SELF.test(job.name));
  if (!listed.length) throw new Error('No workflow jobs found for run ' + run);
  const files = values.pr ? (await gh([`repos/${repo}/pulls/${values.pr}/files?per_page=100`, '--paginate', '--jq', '.[]|select(.status!="removed")|.filename'])).trim().split('\n') : [];
  const ownTests = files.filter(holdsTests);
  // The journeys log must account for every marked config, even on a green job.
  const wanted = listed.filter((job) => job.conclusion === 'failure' ||
    (job.conclusion === 'success' && (JOURNEYS.test(job.name) || ownTests.length || known.byDesign?.length)));
  for (let index = 0; index < wanted.length; index += 6) {
    await Promise.all(wanted.slice(index, index + 6).map(async (job) => {
      job.log = await jobLog(`repos/${repo}/actions/jobs/${job.id}/logs`).catch((error) => { job.logError = String(error.stderr || error.message).trim().slice(0, 120); return ''; });
    }));
  }
  if (values.learn) {
    const { list, unnamed } = learn({ jobs: listed, known, dirs, run, base: values.base });
    writeFileSync(values.learn, JSON.stringify(list, null, 1) + '\n');
    console.log(`${list.standing.length} standing errors; jobs without a title: ${unnamed.map(row => row.job + ': ' + row.error).join(' | ') || 'none'}`);
    return;
  }
  const verdict = judge({ jobs: listed, known, ownTests, dirs });
  // The status names the commit of the line that the run stands on, so that a reader sees whether the line has moved since.
  const commit = (await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '.head_sha'])).trim();
  // A run speaks only for a head that is part of the commit it tested; a late start can name another one.
  const head = values.pr ? process.env.HEAD_SHA || (await gh([`repos/${repo}/pulls/${values.pr}`, '--jq', '.head.sha'])).trim() : '';
  const held = head && (await gh([`repos/${repo}/compare/${head}...${commit}`, '--jq', '.merge_base_commit.sha'], 2).catch(() => '')).trim();
  if (held !== head) { verdict.unread.unshift(`the run does not hold ${head.slice(0, 8)}`); verdict.state = 'pending'; }
  const tip = values.base || (await gh([`repos/${repo}/compare/${values.line}...${commit}`, '--jq', '.merge_base_commit.sha'], 1).catch(() => '')).trim() || 'unknown';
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
