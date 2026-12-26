#!/usr/bin/env node
/**
 * ci-count.mjs: which red tests of a full run belong to the change under test?
 *
 * The line itself has red tests. This job reads every failed job of the run, takes each failing title with its file and
 * every error, and compares them with the last fifteen finished runs of the line. An unreadable result
 * can't move an older run into the window or into the newest three. Nobody keeps a list of them.
 * A history match needs the same title with the same message at the same assertion site: up to the first stack frame,
 * including what was expected and received, apart from reporter progress. Some need more:
 *   an error without a failing line, such as a time-out: in each of the line's newest three runs
 *   an error that says no more than "something was not as expected": in each of the newest three
 *   a red in an edited test file: a person reads it; next to edited source: in each of the newest three
 *   a suite that failed to load or a failed step without a test: a person reads it, regardless of history
 *   a line under `guards` in known-reds.json, which asks for privacy, a person's message, an edit or a limit: in all fifteen
 *   a crashed test process, or an error outside any test that names no test file: never, a person reads it
 *   an AggregateError: never by the line's runs, because its text is the same whatever failed inside it
 *   a line under `guards` with `never`: not by the line's runs and not by a green second look, a person reads it each time
 * When red parts ran a second time, a title that is red twice, even with different causes, is the change's own unless each of the
 * line's newest three runs shows it. A later pass must name the case or show the same full Vitest file count with no skips.
 * A crash, a Node failure, a `never` line and a failure that requires a twin cannot be cleared by a repeat.
 * A run of the line whose log can't be read is left out and named. With fewer than three whole ones there is no verdict.
 * A run speaks only for a head that is part of the commit it tested.
 * scripts/ci/known-reds.json holds only what the line's runs can't tell:
 *   summaryJobs   jobs that only repeat the result of others
 *   guards        title and failing line of a test that is never known by chance; seen again and again, it has to be mended.
 *                 With `never` it doesn't pass either when the line always shows it
 *   byDesign      red on purpose; title, error and failing line have to match, and the named twin has to be green in this run: its
 *                 file passed with the reviewed number of tests, still holds the words of the twin, and isn't changed here.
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
import { appendFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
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
/** Under Expected and Received even a UUID, a port or a temporary path can be the value being tested. */
const clocks = (text) => text.replace(/\b\d{4}-\d\d-\d\dT[\d:.]+Z\b/g, '#').replace(/\b\d{1,2}:\d\d(?::\d\d)? [AP]M\b/g, '#');
const VALUES = /^\s*(?:[-+] )?(?:Expected|Received)\b/;
export function errorShape(error) {
  const text = clocks(error);
  if (VALUES.test(error)) return text;
  return text.replace(/\b[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}\b/gi, '#')
    .replace(/\b(localhost|127\.0\.0\.1):\d+\b/g, '$1:#')
    // Check the delimiter after choosing the last suffix. A filename like invoice-100002.pdf must not
    // cause a fallback to masking an earlier directory in the path that used to be compared literally.
    .replace(/(\/tmp\/[\w./-]*-)([A-Za-z\d]{6})(?=([^\w-]|$))/g, (path, prefix, end, next) =>
      /[a-z]/.test(end) && /[A-Z]/.test(end) && (!next || /[/"' ]/.test(next)) ? prefix + '#' : path)
    .replace(/\s+/g, ' ').trim()
    .replace(/(\b(?:elapsed|after|took) )\d+(?:\.\d+)?(?= ?(?:ms|seconds?)\b)/g, '$1#');
}

/** Only Playwright's own locator description prints a generated id. Stop at the end of the opening tag. */
function detailShape(text, browser, values) {
  if (values) return clocks(text);
  const line = errorShape(text);
  if (!browser) return line;
  return line.replace(/^(?:- )?(?:\d+ × )?locator resolved to <[a-zA-Z][\w:-]*\s[^<>]*>/, (tag) =>
    tag.replace(/\bradix-_r_[\da-z]+_\b/g, 'radix-#'))
    .replace(/^(- )?\d+ × (?=locator resolved to |unexpected value )/, '$1# × ');
}

/** Titles in a workspace can be relative to different RUN roots. Keep the displayed title separate from the key. */
const keyOf = ({ file, title }) => JSON.stringify([file, title]);

const ERROR_LINE = /^(?:\w*Error\b|Test timeout|expected |Hook timed out|Unhandled)/;
/** A class such as AgentLifecycleConflict need not end in Error. A label alone is not proof of a class. */
const CLASS_LINE = /^(?:[A-Za-z_$][\w$]*(?: \[\w+\])?|Unknown Error):(?:\s|$)/;
/** What stands below an assertion's first line to explain it, not a second error. */
const LABEL = /^(?:Number of calls|Call [Ll]og|Caused by|Serialized Error)\b/;
/** Vitest writes its progress and totals on another stream, so they can land inside a message. */
const PROGRESS = new RegExp([/^\s*[✓↓×✘❯] .*\(\d+ tests?\b[^)]*\)(?: \d+m?s)?$/, /^\s+[✓↓×✘] .* \d+m?s$/, /^PAPERCLIP_TEST_TIMING /, /^##\[warning\]/,
  /^\s*(?:Test Files|Tests|Errors)\s+\d+ (?:failed|passed|skipped|errors?)\b/, /^\s*Start at\s+\d\d:\d\d:\d\d\s*$/, /^\s*Duration\s+[\d.]+m?s \(/,
  /^\s*Import\s.* modules were evaluated /, /^\s*~[\d.]+m?s faster with /, /^\s*ERROR  run failed: command /].map(({ source }) => source).join('|'));
/** The first frame of the stack ends a message: Vitest's "❯ name file:1:2", Playwright's code frame or "at name (file:1:2)". An "at" line
 * above Vitest's own frame belongs to an error that the application printed. */
const STACK = { vitest: /^\s*❯ .*:\d+:\d+$/, browser: /^\s*(?:>\s*\d+ \||at .*:\d+:\d+\)?$)/ };
const NUMBERED = /^\s*\d+ *\|/;
const CARET = /^\s+\|\s+\^/;
/** Numbered rows are also legal table data. Check each block once for Playwright's marked source line. */
function browserFrame(lines, index) {
  if (!NUMBERED.test(lines[index]) || NUMBERED.test(lines[index - 1])) return false;
  while (NUMBERED.test(lines[index])) index++;
  return /^\s*>\s*\d+ \|/.test(lines[index]) || CARET.test(lines[index]);
}
/** What Playwright prints under an error to explain it. Any other paragraph there is an error of its own ("Tearing down ... exceeded"). */
const DETAIL = /^(?:Error Context|attachment #|Call [Ll]og|(?:Locator|Expected|Received|Timeout)\b[^:]{0,40}:(?!\S)|Usage|Retry #|expect\((?:received|locator)\)|at |- |tests\/|─|>|\||\d+ \|)/;
/** A changed file that holds tests. For Python and Go no log here shows that they ran. */
export const holdsTests = (file) => /\.(?:test|spec|journey)\.[cm]?[jt]sx?$|\.rs$|(?:^|\/)(?:test_[^/]*|[^/]*_test)\.(?:py|go)$|(?:^|\/)tests?\/.*\.(?:py|go|sh|bats)$/.test(file);
// Restoring a path or an id to the comparison must not make a weak error qualify on a single hit.
const COMMON = /\/tmp\/[\w./-]*-[A-Za-z\d]{6}|\bradix-_r_[\da-z]+_|\b(?:to[A-Z]\w*|expect|locator|failed|AssertionError|TypeError|Error|expected|received|to|be|not|have|deeply|equal|a|length|of|but|got|Object|is|equality|Test|timed|out|in|ms|less|greater|than|null|undefined|true|false)\b|[\W_]/g;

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
export function readFailures(log, dirs = {}, gaps = []) {
  const lines = strip(log).split('\n');
  const found = new Map();
  let root = '';
  let suites = false;
  let tests = 0;
  let suitesSeen = 0;
  let browsers = 0;
  let expected = 0;
  let totals = 0;
  const nodeResults = new Map();
  const nodeGroups = [];
  const nodeFailed = (title) => nodeResults.set(title, (nodeResults.get(title) ?? 0) + 1);
  const checkTotal = (total, seen, kind) => {
    if (total > seen) gaps.push(`${kind}: read ${seen} of ${total} failures`);
  };
  const heading = /^\s*FAIL\s|^\s+\d+\) \[|^✖ /;
  const errorsAfter = (index, browser, node, project) => {
    const errors = [];
    let open = null;
    let source;
    let site;
    let interleaved = false;
    /** Keep the message up to the first frame, apart from reporter progress. */
    let message = true;
    let values = false;
    const neighbours = [];
    // Vitest can interleave a whole file of progress on stdout between a FAIL and its diagnostic on stderr.
    for (let next = index + 1; next < lines.length; next += 1) {
      const line = lines[next];
      if (!browser && /^⎯{2,}/.test(line)) break;
      // A command annotation may precede the diagnostic. After it, stop before the annotations repeat other errors.
      if (!browser && errors.length && /^##\[error\]/.test(line)) break;
      if (!browser && !errors.length && /^##\[error\]/.test(line)) continue;
      if (node && /^(?:test at |ℹ |##\[)/.test(line)) break;
      if (heading.test(line)) { if (errors.length || browser) break; continue; }
      if (browser && /^\s+\d+ (?:failed|flaky|passed|skipped|did not run|interrupted)\b|^##\[/.test(line)) break;
      // Vitest writes progress and diagnostics on separate streams. Ignore its progress, but never
      // let application output (for example "Status: running") become a shared failure signature.
      if (!browser && !node && !errors.length && line.trim()) {
        if (/^(?:\s*[✓↓❯×✘]\s|PAPERCLIP_TEST_TIMING |##\[warning\])/.test(line)) continue;
        if (!ERROR_LINE.test(line) && (!CLASS_LINE.test(line) || /^(?:warn|info|debug|status):/i.test(line))) {
          interleaved = true;
          if (!CLASS_LINE.test(line)) continue;
        }
      }
      const starts = browser ? /^ {4}\S/.test(line) && !DETAIL.test(line.trim()) && (!lines[next - 1].trim() || /^ {4}\w*Error\b/.test(line))
        : !errors.length && (node ? line.trim() !== '' : ERROR_LINE.test(line) || CLASS_LINE.test(line));
      if (VALUES.test(line)) values = true;
      // Playwright's own header is level with Expected and Received, not indented inside a printed value.
      if (browser && /^ {4}Call [Ll]og:\s*$/.test(line)) values = false;
      if (starts) {
        const text = line.trim();
        // A paragraph break inside a value can look like a fresh error. Only Playwright's fixed second line
        // of "toBeVisible() failed" is unambiguous here.
        if (values && message && open && text !== 'Error: element(s) not found') interleaved = true;
        if (open && /^Error: element\(s\) not found/.test(text)) open.error = `${open.error} | ${text}`;
        else errors.push(open = { error: text, at: '' });
        message = true;
        continue;
      }
      if (STACK[browser ? 'browser' : 'vitest'].test(line) || (browser && message && browserFrame(lines, next))) message = false;
      // An application can print an error of its own right above the diagnostic. Which of the two failed the test, the log doesn't say.
      // Below "- Expected" stand only the values that were compared.
      if (open && message && !values && !browser && !node && (ERROR_LINE.test(line) || (/^[A-Z]/.test(line) && CLASS_LINE.test(line) && !LABEL.test(line)))) interleaved = true;
      // A label can look like a class. Prefer the actual diagnostic, but don't replace an
      // established error with an ordinary continuation such as "params: 7".
      if (open && !browser && !node && !site && !ERROR_LINE.test(open.error) &&
          (ERROR_LINE.test(line) || CLASS_LINE.test(line)) && !/^(?:Expected|Received):/.test(line)) {
        interleaved = true;
        open.error = line.trim();
        continue;
      }
      // "Failed query: ..." says the same for every reason; the reason stands below the frame.
      const cause = !browser && errors.length && /^(?:Caused by: |\s+\[?cause\]?: )(.*)$/.exec(line);
      if (cause) { errors[0].cause = `${errors[0].cause ?? ''}\n${detailShape(cause[1].trim(), false, values)}`; continue; }
      // Compare each line in its own context, before the assertion labels and locator tags lose their boundaries.
      if (open && !node && message ? line.trim() && !PROGRESS.test(line)
        : open && /^\s*(?:(?:Expected|Received)\b[^:]{0,40}:|[+-] (?!\d+ \|))/.test(line)) {
        open.detail = (open.detail ?? '') + '\n' + detailShape(line.trim(), browser, values);
      }
      const frame = /^\s*>?\s*(\d+)\s*\|\s*(.*)$/.exec(line);
      const location = /^\s*❯ (?:.* )?(\S+\.[cm]?[jt]sx?):\d+:\d+$/.exec(line);
      if (location && !site) site = placed(project, location[1], root, dirs);
      if (frame) {
        if (source && Number(frame[1]) === Number(source[1]) + 1) neighbours.push(source[2].trim());
        else neighbours.length = 0;
        source = frame;
      }
      if (open && source && CARET.test(line)) {
        open.at = source[2].trim();
        open.frame = source[1];
        if (site && neighbours.some(Boolean)) {
          open.site = site;
          open.neighbours = neighbours.slice(-2);
        }
        open = null;
        source = undefined;
      }
    }
    return { errors: errors.length ? errors : [{ error: '', at: '' }], interleaved };
  };
  /** Follows Node's tree. True for a line inside a group, and for the end of a group. */
  const nodeTree = (line) => {
    if (/^(?:ℹ tests |##\[)/.test(line)) nodeGroups.length = 0;
    const [, indent, mark, name] = /^(\s*)(▶|✔|✖|﹣) (.+?)(?: \([\d.]+ms\))?(?: # .*)?$/.exec(line) ?? [];
    if (!mark) return false;
    const group = nodeGroups.at(-1);
    const inside = Boolean(group) && indent.length === group.indent + 2;
    if (mark === '▶') {
      if (inside || !indent) nodeGroups.push({ name, indent: indent.length, failed: false });
      return true;
    }
    if (group && group.name === name && group.indent === indent.length) {
      nodeGroups.pop();
      if (mark !== '✖') return true;
      // Red with no red test in it: a hook or the group's own code, which the list names.
      if (!group.failed) nodeFailed(plain(name));
      if (nodeGroups.length) nodeGroups.at(-1).failed = true;
      return true;
    }
    if (!inside) return false;
    if (mark === '✖') { nodeFailed(plain(name)); group.failed = true; }
    return true;
  };
  lines.forEach((line, index) => {
    root = runRoot(line) ?? root;
    const banner = /^⎯+ Failed (Suites|Tests) (\d+) ⎯+$/.exec(line.trim());
    if (banner) {
      suites = banner[1] === 'Suites';
      if (suites) suitesSeen += Number(banner[2]);
      else expected += Number(banner[2]);
    }
    // stdout's totals can arrive before stderr's last FAIL headings, even mid-frame.
    totals += Number(/^\s*Tests\s+(\d+) failed\b/.exec(line)?.[1] ?? 0);
    const browserTotal = /^\s+(\d+) failed\s*$/.exec(line);
    if (browserTotal) {
      checkTotal(Number(browserTotal[1]), browsers, 'Playwright');
      browsers = 0;
    }
    // Vitest: " FAIL  project  file > suite > title", or " FAIL  project  file [ file ]" for a file that did not load.
    const vitest = /^\s*FAIL\s+((?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+)\s+(?:>.*|\[ .* \]))\s*$/.exec(line);
    // Playwright: "  1) [chromium] › file:10:3 › title ──".
    const browser = /^\s+\d+\) (\[[^\]]+\] › (\S+?)(?::\d+:\d+)? › .*?)\s*─*$/.exec(line);
    // node --test prints the file with the title only in its own list. A test that was cancelled has no duration there.
    const nodeFile = /^test at (.+):\d+:\d+$/.exec(lines[index - 1] ?? '')?.[1];
    const node = (nodeFile ? /^✖ (.+?)(?: \([\d.]+ms\))?$/ : /^✖ (?!failing tests)(.+?) \([\d.]+ms\)$/).exec(line);
    // Before that list it prints a tree. A group is red there when a test in it is, and then the list names only that test.
    if (!nodeFile && nodeTree(line)) return;
    const hit = vitest ?? browser ?? node;
    if (!hit) {
      if (heading.test(line) && !line.startsWith('✖ failing tests')) gaps.push('unread failure: ' + line.trim());
      return;
    }
    const title = plain(hit[1]);
    if (node && !nodeFile) {
      // Node prints the short result once, then repeats it under `test at` with the diagnostic.
      nodeFailed(title);
      return;
    }
    let file = vitest ? placed(vitest[2], vitest[3], root, dirs) : browser ? browser[2] : nodeFile;
    const suite = Boolean(vitest && (suites || !title.includes(' > ')));
    if (suite) suitesSeen -= 1;
    else if (vitest) tests += 1;
    if (browser) browsers += 1;
    const { errors, interleaved } = errorsAfter(index, browser, node, vitest?.[2]);
    if (node) {
      nodeResults.set(title, (nodeResults.get(title) ?? 0) - 1);
      let stack = index + 1;
      while (stack < lines.length && !/^(?:\s+at |test at |✖ )/.test(lines[stack])) stack++;
      if (stack < lines.length) {
        errors[0].detail = lines.slice(index + 1, stack).join('\n');
        const path = /\/home\/runner\/work\/[^/]+\/[^/]+\/(.+?):\d+:\d+/.exec(lines[stack])?.[1];
        if (path?.endsWith(nodeFile)) file = path;
      }
    }
    if (!errors[0].error) gaps.push('no diagnostic for ' + title);
    const key = keyOf({ title, file });
    const all = [...found.get(key)?.errors ?? [], ...errors];
    // The Node reporter can give two assertion sites or two groups the same leaf and message.
    found.set(key, { title, file, vitest: Boolean(vitest), error: all[0].error, errors: all, suite,
      person: Boolean(node || suite || interleaved || found.get(key)?.person) });
  });
  for (const [title, count] of nodeResults) if (count > 0) gaps.push('missing Node failure: ' + title);
  checkTotal(Math.max(expected, totals), tests, 'Vitest');
  if (suitesSeen > 0) gaps.push(suitesSeen + ' missing suite failures');
  return [...found.values()];
}

/** Folder a Vitest command runs in, from its own headline, below the checkout. */
function runRoot(line) {
  const hit = /^\s*RUN\s+v\S+\s+(\/\S+)/.exec(line);
  return hit ? hit[1].replace(/^\/home\/runner\/work\/[^/]+\/[^/]+\/?/, '') : undefined;
}

/** A named test or binary has its own result. Only an existing module may borrow its crate's library result. */
const cargoTarget = (file, modified) => {
  const target = /\/crates\/[^/]+\/(?:tests|src\/bin)\/([^/.]+)\.rs$/.exec(file)?.[1];
  if (target) return 'cargo ' + target;
  const crate = /\/crates\/([^/]+)\/src\/.+\.rs$/.exec(file)?.[1];
  return crate && modified.has(file) && 'cargo paperclip_' + crate.replaceAll('-', '_') + ' (lib)';
};

/**
 * Test files of which at least one test ran in this log. A file whose tests were all skipped is not among them. A path with a *
 * stands for every file that it names, and "cargo NAME" for a Rust test program with at least one green test.
 */
export function filesRun(log, dirs = {}, passed = new Map(), counts = new Map()) {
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
    if (step === 'text') {
      // Only credit explicit file arguments of an unfiltered command, not a shell variable, branch or comment.
      if (/^\s*node\s+--test(?:\s+[\w./*-]+\.test\.m?js)+\s*$/.test(line)) {
        commands += 1;
        named.push(...line.trim().split(/\s+/).slice(2).map((path) => path.replace(/^\.\//, '')));
      }
      if (/^##\[endgroup\]/.test(line)) step = 'output';
    }
    root = runRoot(line) ?? root;
    // A program under test can write into the same line, before the mark.
    const vitest = /(?:^|\s)[✓❯✘×]\s+(?:(\S+)\s+)?(\S+\.(?:test|spec)\.\w+) \((\d+) tests?(?: \|[^)]*)?\)/.exec(line);
    if (vitest) {
      const file = placed(vitest[1], vitest[2], root, dirs);
      ran.add(file);
      const count = Number(vitest[3]);
      // More than one collection of a file isn't evidence of a single full repeat.
      if (counts.has(file)) {
        counts.set(file, 0);
        passed.delete(file);
      } else {
        counts.set(file, count);
        if (count && /✓.* \(\d+ tests?\)$/.test(vitest[0])) passed.set(file, count);
      }
    }
    const browser = /^\s*[✓✘]\s+\d+ \[[^\]]+\] › (\S+?):\d+:\d+ › /.exec(line);
    if (browser) ran.add(browser[1]);
    totals.push(...[...line.matchAll(/^ℹ (pass|cancelled|skipped|todo) (\d+)$/g)].map(([, name, count]) => [name, count]));
    const cargo = /^\[check:runner\] (?:PASS|FAIL) (\S+(?: \(lib\))?) \([\d.]+s\) — test result: \w+\. [1-9]\d* passed/.exec(line);
    if (cargo) ran.add(`cargo ${cargo[1]}`);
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
    const error = text.find((next) => next.trim())?.trim() ?? 'no text';
    // "Worker exited unexpectedly [...] while running test file X": which of its tests never ran is for a person to see.
    const crash = text.map((next) => next.trim()).find((next) => /Worker exited/.test(next));
    if (crash || error.includes('[vitest-pool')) return [{ error: [...new Set([error, crash ?? error])].join(' | '), file: '' }];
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
  const mine = rows.filter((row) => plain(row.title) === failure.title && (row.file ?? row.title.split(' > ')[0]) === failure.file);
  const fits = (row, { error, at }) => error && at && errorShape(row.error) === errorShape(error) && plain(row.at ?? '') === at;
  const matches = failure.errors.map((shown) => mine.find((row) => fits(row, shown)));
  return matches.every(Boolean) ? matches : [];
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

/** A failed command can contain both a test failure and an independent diagnostic. GitHub echoes
 * the test errors as annotations; only those echoes and the usual exit 1 add nothing. */
function unexplained(text, errors) {
  const echoed = new Set(errors.map(({ error }) => error));
  const extra = jobErrors(text).filter((line) => !echoed.has(line)
    && !/^Process completed with exit code 1\.?$/.test(line)
    && !/^command \(.+\) .+ exited \(1\)$/.test(line));
  for (const line of text.split('\n')) {
    if (/^(?:Killed\b|.*: +\d+ Killed\b|ci-count: .+ ended with (?![01]$)\d+|.+ --- .+ \(.*exit=(?![01]\))\d+\) ---)/.test(line)) extra.push(line.trim());
    if (/^(?:\[check:runner\] FAILED .+ \(exit=\d+\)|thread '.+' .*panicked at )/.test(line)) extra.unshift(line.trim());
  }
  return extra;
}

/** A recognizable prefix with no ending isn't a complete log. The last browser shard has one more command. */
function logGap(name, text) {
  if (/^Current runner version:/m.test(text) && !/^Cleaning up orphan processes/m.test(text)) return 'log ended before runner cleanup';
  const exits = [...text.matchAll(/^ci-count: (.+) ended with (\d+)$/gm)].map((m) => m[1]);
  if (exits.length || /^rc=0; ended\(\) .*ci-count:/m.test(text)) {
    const last = /\((\d+)\/\1\)$/.test(name);
    const required = last ? ['specs', 'journeys', 'serial-journeys'] : ['specs', 'journeys'];
    for (const part of required) if (!exits.includes(part)) return 'no exit for ' + part;
  }
}

/** Index failures by resolved file and title; no other job, even with the same name, can fill a hole in this log. */
export function readRun({ jobs, summaryJobs = [], dirs = {}, every = false }) {
  const reds = new Map();
  const cut = new Map();
  const missing = [];
  const whole = new Map();
  const add = (red) => {
    const key = keyOf(red);
    const before = reds.get(key);
    if (before) {
      before.errors.push(...red.errors);
      before.person ||= red.person;
      before.suite ||= red.suite;
    } else reds.set(key, red);
  };
  for (const job of jobs) {
    const requested = job.conclusion === 'failure' || (job.conclusion === 'success' && job.log !== undefined);
    if (job.logError || (requested && !job.log?.trim())) {
      missing.push(`${job.name}: no log${job.logError ? ' (' + job.logError + ')' : ''}`);
      continue;
    }
    if (!['success', 'skipped', 'failure'].includes(job.conclusion)) { cut.set(job.name, job.conclusion ?? 'not finished'); continue; }
    const text = strip(job.log ?? '');
    const gap = logGap(job.name, text);
    if (gap) missing.push(job.name + ': ' + gap);
    if (/^\[stalled-file-reporter\] stopping the run/m.test(text)) {
      cut.set(job.name, 'stopped at a stuck file');
      continue;
    }
    if (whole.has(job.name)) missing.push(job.name + ': duplicate job name');
    const passed = new Map();
    const counts = new Map();
    whole.set(job.name, { skipped: job.conclusion === 'skipped', ran: filesRun(text, dirs, passed, counts),
      passed, partly: filesWithSkips(text, dirs), log: text });
    if (job.conclusion !== 'failure' && !(every && job.log)) continue;
    if (summaryJobs.includes(job.name)) continue;
    const gaps = [];
    const failures = readFailures(text, dirs, gaps);
    const outside = outsideErrors(text);
    missing.push(...gaps.map((reason) => job.name + ': ' + reason));
    for (const failure of failures) add({ ...failure, job: job.name, tests: counts.get(failure.file) });
    for (const { error, file } of outside) {
      if (error.includes("more in Vitest's total")) missing.push(job.name + ': ' + error);
      add({ title: 'outside any test in ' + (file || job.name), file, errors: [{ error, at: '' }], job: job.name, person: !file });
    }
    if (job.conclusion !== 'failure') continue;
    const parts = redParts(text);
    const extra = unexplained(text, [...failures.flatMap((f) => f.errors), ...outside]);
    // Command markers can precede the job's final exit and annotations. Read those even outside the parts.
    // The runner prints each failed cargo target and cargo names its failing cases in the same output.
    const cargo = [...text.matchAll(/^\[check:runner\] FAIL (.+?) \([\d.]+s\).*test result: FAILED|^test (.+) \.\.\. FAILED$/gm)]
      .map(([, target, test]) => target ?? test);
    const step = (name, errors) => add({ title: 'job ' + job.name + (name ? ': ' + name : ''), file: '', cargo,
      errors: errors.map((error) => ({ error, at: '' })), job: job.name, person: true });
    if (extra.length) step(parts.length === 1 ? parts[0].name : '', extra);
    for (const part of parts.length ? parts : [{ name: '', text }]) {
      if (readFailures(part.text, dirs).length || outsideErrors(part.text).length) continue;
      if (extra.length && parts.length <= 1) continue;
      step(part.name, [part.text.split('\n').find((line) => /^\s*\w*Error\b/.test(line))?.trim() ?? 'red without a test title']);
    }
  }
  return { reds, cut, missing, whole };
}

/** When lines move, require a unique block in the reader's checkout. A printed ellipsis is only a prefix.
 * No source, no context or a duplicate block: fall back to the original number. */
function uniqueFrame(root) {
  const cache = new Map();
  const base = realpathSync(root);
  return ({ site, neighbours, at }) => {
    const block = [...neighbours, at];
    const key = JSON.stringify([site, block]);
    if (cache.has(key)) return cache.get(key);
    let hits = 0;
    try {
      const file = realpathSync(join(base, site));
      if (!file.startsWith(base + '/')) return false;
      const lines = readFileSync(file, 'utf8').split('\n').map((line) => line.trim());
      for (let i = 0; i <= lines.length - block.length && hits < 2; i++) {
        if (block.every((part, offset) => part.endsWith('…')
          ? lines[i + offset].startsWith(part.slice(0, -1)) : lines[i + offset] === part)) hits++;
      }
    } catch { /* The frame may refer to a file absent from the line. */ }
    cache.set(key, hits === 1);
    return hits === 1;
  };
}

function same(one, two, unique) {
  if (!one.error || errorShape(one.error) !== errorShape(two.error) || one.at !== two.at ||
      one.detail !== two.detail || one.cause !== two.cause) return false;
  if (!one.neighbours || !two.neighbours) return one.frame === two.frame;
  if (one.site !== two.site || JSON.stringify(one.neighbours) !== JSON.stringify(two.neighbours)) return false;
  return one.frame === two.frame || Boolean(unique?.(one));
}

/** A later file result must belong to this same job and resolved file, with no failed hook or partial collection. */
function repeatEvidence({ reds, whole }, red) {
  const job = whole.get(red.job);
  if (!job || job.skipped || reds.has(keyOf(red))) return;
  if (!red.vitest) return red.title.startsWith('[') && greenTitles(job.log).includes(red.title) ? red : undefined;
  const passed = job.passed.get(red.file);
  if (!passed || job.partly.has(red.file) || [...reds.values()].some((failure) => failure.file === red.file)) return;
  if (red.tests !== undefined) return passed === red.tests ? red : undefined;
  // A failure-only reporter may omit the original total. Require independent evidence of the full size in judge.
  return { ...red, repeatCount: passed };
}

const allRan = ({ whole }) => new Set([...whole.values()].flatMap(({ ran }) => [...ran]));

/** The looks at one run: its first attempt, and what ran again in each later one. A title that was red once and green once goes to `once`. */
export function joinLooks(looks) {
  const joined = { reds: new Map(), once: [], cut: new Map(), missing: looks.flatMap((look) => look.missing), ran: new Set(), partly: new Set(), greens: new Set(), passed: new Map(), ended: new Set() };
  const latest = new Map();
  for (const look of looks) {
    // What counts is the last time a job ran: one that was cut off then has no result.
    for (const [name, { skipped }] of look.whole) if (!skipped) { joined.cut.delete(name); joined.ended.add(name); }
    for (const [name, why] of look.cut) joined.cut.set(name, why);
    for (const file of allRan(look)) joined.ran.add(file);
    for (const [name, job] of look.whole) latest.set(name, job);
  }
  for (const { partly, log, passed } of latest.values()) {
    for (const [file, count] of passed) joined.passed.set(file, count);
    for (const file of partly) joined.partly.add(file);
    for (const title of greenTitles(log)) joined.greens.add(title);
  }
  for (const key of new Set(looks.flatMap((look) => [...look.reds.keys()]))) {
    const shown = looks.map((look) => look.reds.get(key)).filter(Boolean);
    const red = { ...shown.at(-1), errors: shown.flatMap((one) => one.errors), person: shown.some((one) => one.person), suite: shown.some((one) => one.suite) };
    red.twice = shown.length > 1;
    const first = looks.findIndex((look) => look.reds.has(key));
    const repeat = shown.length === 1 && !red.person && looks.slice(first + 1).map((look) => repeatEvidence(look, red)).find(Boolean);
    if (repeat) joined.once.push({ ...repeat, error: red.errors[0].error });
    else joined.reds.set(key, red);
  }
  return joined;
}

/** In how many of the line's runs does this title show this error, on the same line of the test? */
const timesShown = (line, red, error, unique) => line.filter((run) => run.reds.get(keyOf(red))?.errors.some((shown) => same(error, shown, unique))).length;

/**
 * `run` comes from joinLooks, each entry of `line` from readRun, with the `id` of its run. `before` is what the line's newest run
 * showed, with every log read, for a change to the suite itself; `there` says whether a path is still in the tree that was tested.
 * `inFile` says whether a test file on the line holds these words. `line` begins with the newest run. `pr` is the number of the pull request.
 * @param {{ run: ReturnType<typeof joinLooks>, pr?: string, line: { id: number, reds: Map<string, object>, cut: Map<string, string>, missing: string[], whole?: Map<string, object> }[], known: object, root?: string, modified?: Set<string>, ownTests?: string[], before?: ReturnType<typeof readRun>, there?: (path: string) => boolean, inFile?: (file: string, words: string) => boolean, changed?: string[] }} input
 */
export function judge({ run: { reds, once: both, cut, missing, ran, partly, greens, passed, ended }, pr, line, known, root = '.', modified = new Set(), ownTests = [], changed = ownTests, before, there = () => true, inFile = () => true }) {
  const guard = (red, { at }) => known.guards?.find((row) => plain(row.title) === red.title && plain(row.at) === at);
  const never = (red) => red.errors.some((error) => guard(red, error)?.never);
  const needsTwin = (red) => known.byDesign?.find((row) => plain(row.title) === red.title && row.file === red.file);
  const unique = uniqueFrame(root);
  // Keep the fifteen-position ceiling even for unfinished jobs. As before, an attempt with an
  // unfinished job is not a finished suite. Among finished suites, never move past an unreadable log.
  const window = line.slice(0, LINE_RUNS);
  const newest = window.filter((run) => !run.unfinished).slice(0, NEWEST);
  const leftOut = [];
  line = window.filter((run) => {
    const reason = run.missing[0] ?? [...run.cut].map(([name, why]) => `${name}: ${why}`)[0]
      ?? (run.whole && ![...run.whole.values()].some((job) => !job.skipped) ? 'no completed suite job' : '');
    if (reason) leftOut.push(`run ${run.id}: ${reason}`);
    return !reason;
  });
  const complete = newest.length === NEWEST && newest.every((run) => line.includes(run));
  // For an unchanged file with no total in the failed log, all three recent whole runs must
  // independently show the same full collection as the later pass. They cannot supply that pass.
  const mustRead = (red) => never(red) || needsTwin(red) || (red.repeatCount &&
    (changed.includes(red.file) || !complete || !newest.every((run) =>
      run.whole?.get(red.job)?.passed.get(red.file) === red.repeatCount)));
  const once = both.filter((red) => !mustRead(red));
  const read = known.read?.filter((row) => !row.pr || String(row.pr) === pr) ?? [];
  const list = (jobs) => [...jobs].map(([name, why]) => `${name}: ${why}`);
  const verdict = { own: [], unread: [...list(cut), ...missing], leftOut, standing: 0, chance: [], once, byDesign: [], read: [], notRun: [], elsewhere: [], gone: [], titles: reds.size + both.length - once.length,
    newest: newest.map((run) => `${run.id}${line.includes(run) ? '' : ' (left out)'}`),
    compared: line.map((run) => `run ${run.id}: ${run.reds.size} reds`) };
  if (line.length < NEWEST) verdict.unread.push(`the line has ${line.length} whole runs, not ${NEWEST}`);
  if (!ended.size && !cut.size && !missing.length) verdict.unread.push('no completed suite job');
  const wide = [...ran].filter((path) => path.includes('*')).map((path) => new RegExp(`^${path.split('*').map((part) => part.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('[^/]*')}$`));
  const didRun = (file) => ran.has(file) || ran.has(cargoTarget(file, modified)) || wide.some((path) => path.test(file)) || [...reds.values()].some((red) => !red.suite && red.file === file);
  const elsewhere = (path) => known.elsewhere?.some((row) => path.startsWith(row.path));
  /**
   * "path/of/file > words of its title > more of them", each as it stands in the file: the file ran, and no failing title has them all.
   * Playwright prints each green title. Vitest prints only how many of a file were skipped: then this could be one of them. A case that
   * was renamed or taken out is red nowhere either, so its words have to be in the file still.
   */
  const twinGreen = ({ twin, twinTests }) => {
    const [file, ...words] = twin.split(' > ');
    const its = (title) => words.every((part) => title.includes(part));
    if (!words.length || changed.includes(file) || !words.every((part) => inFile(file, part)) || [...reds.values(), ...both].some((red) => red.file === file)) return false;
    return ran.has(file) && (file.startsWith('tests/e2e/') ? [...greens].some((title) => title.includes(file) && its(title)) : passed.has(file) && passed.get(file) === twinTests && !partly.has(file));
  };
  for (const red of [...reds.values(), ...both.filter(mustRead)]) {
    const byDesign = red.person ? [] : matching(known.byDesign ?? [], red);
    const required = needsTwin(red);
    if (byDesign.length && byDesign.every((row) => row.twin && twinGreen(row)) && !ownTests.includes(red.file)) {
      verdict.byDesign.push({ ...red, twin: byDesign[0].twin });
      continue;
    }
    if (!red.person && matching(read, red).length && !ownTests.includes(red.file)) { verdict.read.push(red); continue; }
    const shown = red.errors.map((error) => {
      const unknown = red.person || /^AggregateError\b/.test(error.error);
      return { ...error, times: unknown ? 0 : timesShown(line, red, error, unique), stands: !unknown && complete && timesShown(newest, red, error, unique) === NEWEST };
    });
    // On the line now, or by chance: then not twice here, no failed suite, not in a test file that the change edits, and with a
    // failing line and an error that tell it apart. A guard is never red by chance: all of the runs, or a person reads it.
    const related = changed.includes(red.file.replace(/\.(?:test|spec|journey)(?=\.[^.]+$)/, ''));
    const passes = (error) => !ownTests.includes(red.file) && !required && (guard(red, error) ? !guard(red, error).never && error.times >= LINE_RUNS
      : error.stands || (complete && error.times > 0 && error.at && !related && !red.twice && !red.suite && telling(error) && !timedOut(error)));
    const open = shown.filter((error) => !passes(error));
    if (!open.length) {
      if (shown.every((error) => error.stands)) verdict.standing += 1; else verdict.chance.push(red);
      continue;
    }
    // Beside a known error the new one is what a person has to read, with what the line shows under the same title.
    const words = (errors) => [...new Set(errors)].join(' ; also: ').slice(0, 600);
    verdict.own.push({ ...red, error: words(open.map(({ times, ...error }) => [error.error, times && `(in ${times} of the line's ${line.length} runs)`, guard(red, error)?.never && '(a line that a person reads each time)', required && `(check the original error and its twin: ${required.twin})`].filter(Boolean).join(' '))),
      line: words(line.flatMap((run) => run.reds.get(keyOf(red))?.errors ?? []).map(({ error }) => error)) });
  }
  for (const file of ownTests) if (!didRun(file)) (elsewhere(file) ? verdict.elsewhere : verdict.notRun).push(file);
  // A red step or a cut-off job explains what didn't run after it: that comes first.
  if (before && !line.includes(newest[0])) verdict.unread.push("the newest line run has no usable inventory");
  else if (before && !verdict.own.length && !cut.size) {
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

const displayTitle = (red) => red.cargo?.length ? `job ${red.job}: ${red.cargo.join(' — ')}` : red.title;

export function describe(verdict, runId, tip) {
  const head = `run ${runId} on tip ${tip.slice(0, 8)}: `;
  const text = verdict.state === 'pending' ? `no verdict, ${verdict.unread.length} without a result: ${verdict.unread[0]}`
    : verdict.state === 'success' ? `0 OWN (${verdict.standing} standing, ${verdict.chance.length} known by chance, ${verdict.once.length} red once and green once)`
      : verdict.own.length ? `${verdict.own.length} to read: ${verdict.own.map((entry) => displayTitle(entry).split(/ [>›] /).at(-1)).join('; ')}`
        : verdict.gone.length ? `${verdict.gone.length} that ran on the line did not run here: ${verdict.gone.map((path) => path.split('/').at(-1)).join('; ')}`
        : `no log shows that this ran: ${verdict.notRun.map((file) => file.split('/').at(-1)).join('; ')}`;
  return (head + text).slice(0, 140);
}

export function report(verdict, line) {
  const list = (name, rows) => (rows.length ? [`### ${name}`, ...rows.map((row) => (typeof row === 'string' ? `- ${row}`
    : `- ${displayTitle(row)}\n  - \`${row.error || 'no error line found'}\` (${row.job})${row.twin ? `\n  - twin: ${row.twin}` : ''}${row.line ? `\n  - on the line: \`${row.line}\`` : ''}`)), ''] : []);
  return [`## ${line}`, '', `${verdict.titles} reds, ${verdict.standing} standing. Newest ${NEWEST} runs of the line: ${verdict.newest.join(', ') || 'none'}. ${verdict.compared.length} of its runs were read.`, '',
    ...list('To read: the change\'s own until cleared', verdict.own), ...list('No result', verdict.unread),
    ...list('Own test files of which no log shows that they ran', verdict.notRun),
    ...list('Ran on the line and not here, and the change is to the suite itself', verdict.gone), ...list('Own test files that run elsewhere', verdict.elsewhere),
    ...list('Read by a person before', verdict.read), ...list('By chance: the same error in at least one of the line\'s runs', verdict.chance),
    ...list('Red once and green once: cleared', verdict.once),
    ...list('Red by design (twin green)', verdict.byDesign), ...list('Compared with these runs of the line', verdict.compared), ...list('Runs of the line that could not be read, and were left out', verdict.leftOut)].join('\n');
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
  return (await gh([`repos/${repo}/actions/runs/${run}/${attempt ? `attempts/${attempt}/` : ''}jobs?per_page=100`, '--paginate', '--jq', '.jobs[]|{id,name,conclusion,started_at,completed_at,run_attempt}|@json']))
    .trim().split('\n').filter(Boolean).map((line) => JSON.parse(line))
    // count-start.yml calls the suite as its job `suite`, and GitHub puts that name in front. Its own job is no part of the suite.
    .filter((job) => job.name !== 'Is a run due').map((job) => ({ ...job,
      run_attempt: job.run_attempt ?? attempt, archiveName: job.name.replace(/[/:]/g, '_'), name: job.name.replace(/^suite \/ /, ''),
    }))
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
async function addPacked(repo, id, jobs, green = false) {
  const attempt = jobs[0]?.run_attempt;
  if (!attempt || jobs.some((job) => job.run_attempt !== attempt)) return addLogs(repo, jobs, green);
  const dir = mkdtempSync(join(tmpdir(), 'line-run-'));
  try {
    const { stdout } = await exec('gh', ['api', ...colours, `repos/${repo}/actions/runs/${id}/attempts/${attempt}/logs`], { encoding: 'buffer', maxBuffer: 1 << 28 });
    writeFileSync(join(dir, 'logs.zip'), stdout);
    await exec('unzip', ['-q', join(dir, 'logs.zip'), '-d', dir], { maxBuffer: 1 << 24 });
    // "0_Build.txt", "-3_e2e shard (1_5).txt": a number, and the name with _ for what a file name can't hold.
    const files = new Map();
    for (const file of readdirSync(dir).filter((name) => name.endsWith('.txt'))) {
      const key = file.replace(/^-?\d+_|\.txt$/g, '');
      files.set(key, files.has(key) ? null : file);
    }
    for (const job of jobs) {
      if (job.conclusion !== 'failure' && !(green && job.conclusion === 'success')) continue;
      const file = files.get(job.archiveName);
      if (file && jobs.filter((entry) => entry.archiveName === job.archiveName).length === 1) job.log = readFileSync(join(dir, file), 'utf8');
    }
  } catch (error) { console.error(`run ${id}: no packed logs (${String(error.stderr || error.message).trim().slice(0, 120)}); one by one`); }
  finally { rmSync(dir, { recursive: true, force: true }); }
  return addLogs(repo, jobs, green);
}

/** Keep the position and reason for each excluded run, but never keep its reds. */
async function lineRun(repo, { id, run_attempt, updated_at }, store, options, inventory) {
  const gap = (why) => ({ id, reds: new Map(), cut: new Map(), missing: [why] });
  // A retry keeps its run ID. Use the attempt returned by the same listing that chose this run.
  const version = 7;
  const path = store && run_attempt && join(store, `${id}.json`);
  const keep = (shown) => {
    if (!path) return;
    mkdirSync(store, { recursive: true });
    writeFileSync(path, JSON.stringify(shown));
    // Both lines share the store. A hundred hold fifteen of the slower one too.
    for (const old of readdirSync(store).sort((one, two) => parseInt(two, 10) - parseInt(one, 10)).slice(100)) rmSync(join(store, old));
  };
  if (!inventory && path && existsSync(path)) {
    const saved = JSON.parse(readFileSync(path, 'utf8'));
    if (!saved.reds || saved.cut?.length) return gap('incomplete saved result');
    if (saved.version === version && saved.repo === repo && saved.id === id && saved.run_attempt === run_attempt && saved.updated_at === updated_at) {
      return { id, run_attempt, reds: new Map(saved.reds), cut: new Map(), missing: [] };
    }
  }
  const jobs = await listJobs(repo, id);
  if (!jobs.length) return gap('no jobs returned');
  if (!jobs.some((job) => job.conclusion !== 'skipped')) return gap('no completed suite job');
  for (const job of jobs) {
    if (!['success', 'skipped', 'failure'].includes(job.conclusion)) {
      return { ...gap(`${job.name}: ${job.conclusion ?? 'not finished'}`), unfinished: true };
    }
    if (job.run_attempt && job.run_attempt !== run_attempt) return gap('attempt changed');
  }
  const read = readRun({ jobs: await addPacked(repo, id, jobs, inventory), ...options });
  // A stricter inventory read must not change a later ordinary comparison in the same store.
  if (!inventory && !read.cut.size && !read.missing.length) keep({ version, repo, id, run_attempt, updated_at, reds: [...read.reds] });
  return { id, run_attempt, reds: read.reds, cut: read.cut, missing: read.missing, whole: inventory ? read.whole : undefined };
}

/**
 * The line's finished runs that began before this run and had ended when its last job did, the newest first: a later count of it finds
 * the same. More than half of all runs are cancelled by the next landing, so those are not asked for.
 */
async function lineRuns(repo, line, run, { created_at: start, end }) {
  const pages = await Promise.all(['failure', 'success'].map((status) => gh([
    `repos/${repo}/actions/workflows/fix-line-ci.yml/runs?branch=${line}&event=push&status=${status}&per_page=50&created=${encodeURIComponent(`<=${start}`)}`,
    '--jq', '[.workflow_runs[]|{id,updated_at,run_attempt}]'])));
  const distinct = new Map(pages.flatMap((page) => JSON.parse(page)).map((entry) => [entry.id, entry]));
  return [...distinct.values()].filter(({ id, updated_at: ended }) => id < Number(run) && ended <= end)
    .sort((one, two) => two.id - one.id);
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
  const about = JSON.parse(await gh([`repos/${repo}/actions/runs/${run}`, '--jq', '{event,conclusion,created_at,head_branch,head_sha,run_attempt,merge:([.referenced_workflows[]|select(.path|contains("/fix-line-ci.yml@"))|.sha][0])}']));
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
    // A partial retry can copy an old job under a new ID and attempt number, with its original start.
    const listedJobs = await listJobs(repo, run, attempt);
    const fresh = listedJobs.filter((job) => {
      const previous = jobs.get(job.name);
      if (previous && (previous.id === job.id || (job.started_at && previous.started_at === job.started_at))) return false;
      return !job.run_attempt || job.run_attempt === attempt;
    });
    for (const job of fresh) jobs.set(job.name, job);
    const look = readRun({ jobs: await addPacked(repo, run, fresh, green), ...options, every });
    if (!listedJobs.length) look.missing.push(`attempt ${attempt}: no jobs returned`);
    looks.push(look);
  }
  const end = [...jobs.values()].map((job) => job.completed_at ?? '').sort().at(-1);
  const joined = joinLooks(looks);
  if (about.conclusion === 'cancelled') joined.missing.unshift('run cancelled');
  const verifyCount = joined.once.some((red) => red.repeatCount);
  const line = [];
  let finished = 0;
  for (const candidate of await lineRuns(repo, branch, run, { ...about, end })) {
    if (line.length === LINE_RUNS) break;
    const inventory = (every && !finished) || (verifyCount && finished < NEWEST);
    const read = await lineRun(repo, candidate, values.store, options, inventory);
    line.push(read);
    if (!read.unfinished) finished++;
  }
  // A run on a pull request names that request's head as its commit; the merge stands with the suite that count-start.yml calls.
  const commit = about.merge ?? about.head_sha;
  const before = every ? line.find((run) => !run.unfinished) : undefined;
  const tree = before && new Set((await gh([`repos/${repo}/git/trees/${commit}?recursive=1`, '--jq', 'if .truncated then error("not the whole tree") else .tree[].path end'])).split('\n'));
  const inFile = (file, words) => existsSync(join(values.root, file)) && readFileSync(join(values.root, file), 'utf8').includes(words);
  const modified = new Set(changes.filter(([status]) => status === 'modified').map(([, file]) => file));
  const verdict = judge({ run: joined, root: values.root, modified, pr: values.pr, line, known, ownTests, changed: files, before, there: (path) => tree.has(path), inFile });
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
