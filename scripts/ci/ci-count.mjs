// Failure reader from #4570 (380aec530979b1baec05e1a35def16be3b39389e).
// Only the log reader and key are needed here, not the line's job planner or CLI.
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { posix } from 'node:path';
import { fileURLToPath } from 'node:url';

const strip = (text) => text.replace(/\x1b\[[0-9;]*m/g, '').replace(/^\uFEFF?\d{4}-\d\d-\d\dT[\d:.]+Z ?/gm, '');
export const plain = (title) => title.replace(/\s+/g, ' ').replace(/:\d+:\d+(?= ›)/, '').replace(/ \((?:retry #\d+|[\d.]+m?s)\)/g, '').trim();
/** The made-up parts of a temporary path; what the path names stays: /tmp/#/t/native-restart-#/idle-close-state/#/runner. */
const tempPath = (path) => path.split('/').map((part) => part.replace(/^pv-.*/, '#').replace(/-([A-Za-z0-9]{6})$/, (suffix, id) => /[A-Z0-9]/.test(id) ? '-#' : suffix)).join('/');
export const errorShape = (text) => text.replace(/\/tmp\/[^\s'"`]+/g, tempPath)
  .replace(/\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b/gi, '<id>')
  .replace(/\b\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z\b/g, '<time>')
  .replace(/\bvt-\d+:resume:/g, 'vt-<pid>:resume:')
  .replace(/\b(trying again at )\d{1,2}:\d\d [AP]M\b/gi, '$1<time>')
  .replace(/(\/(?:sessions|bundles)\/)[0-9a-f]{32,}\b/g, '$1<digest>')
  .replace(/^(AssertionError: )[0-9a-f]{6}( succeeded - session=)/, '$1<id>$2')
  .replace(/\s+/g, ' ').trim();

export const failureKey = ({ title, error, at, file }) => error?.trim()
  ? JSON.stringify([file ?? '', plain(title), errorShape(error), at ?? '']) : null;
const fingerprint = (text) => createHash('sha256').update(errorShape(text)).digest('hex').slice(0, 20);

const ERROR_LINE = /(?:^|\s)(?:\w*Error\b|Error:|Test timeout|expected |Hook timed out|Unhandled)/;
/** What Playwright prints under an error to explain it. Any other paragraph there is an error of its own ("Tearing down ... exceeded"). */
const DETAIL = /^(?:Error Context|attachment #|Call [Ll]og|(?:Locator|Expected|Received|Timeout)\b[^:]{0,40}:(?!\S)|Usage|Retry #|expect\((?:received|locator)\)|at |- |tests\/|─|>|\||\d+ \|)/;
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

// One invocation per policy step. The companion checks have no exemptions.
const browser = 'scripts/__tests__/e2e-shard.test.mjs';
const release = 'scripts/__tests__/release-verify-workflow.test.mjs';
const companion = 'scripts/ci/browser-shards.fork.integration.test.mjs';
const caller = 'AssertionError [ERR_ASSERTION]: pr.yml must call the trusted workflow from CODEOWNERS-protected master';
// Link to the public signature headings, without embedding comment identifiers.
const signatures = 'https://github.com/Smarty-Pants-Inc/paperclip/pull/4468#:~:text=';
const signed = {
  [browser]: {
    tests: 12,
    hash: '19c2b3bdfe20331f4f6c327fa56400c6e8bfae458a227fc6280fbbf9f0b7a421',
    signature: signatures + encodeURIComponent('Three more known-failure rows, class C, for this pull request'),
    rows: [
      ['pr.yml calls the trusted PR workflow from master', 31, caller],
      ['the trusted PR workflow keeps a stable aggregate check named e2e over the shard matrix', 31, caller],
      ["the trusted PR workflow passes the shard's spec filter to Playwright without a literal --", 31, caller],
    ],
  },
  [release]: {
    tests: 73 + 2, // Original suite plus both required fork checks below.
    hash: '8792d0151898eb6a3a945dccf74b8951ca7125ec7b0fb3e96d1863cbe0d06aed',
    signature: signatures + encodeURIComponent('Known-failure rows, class C, for this pull request'),
    rows: [
      ['Docker Hub mirrors apply to both image builders without widening publication access', 53,
        'AssertionError [ERR_ASSERTION]: The input did not match the regular expression /outputs: type=image,name=ghcr\\.io\\/\\$\\{\\{ github\\.repository \\}\\},push-by-digest=true,name-canonical=true,push=true/. Input: | detail 0f4bf04cbf505caa7075'],
      ['source proof requires every source check and does not wait on image publication', 273,
        'AssertionError [ERR_ASSERTION]: The input did not match the regular expression /node --test scripts\\/cloud-source-verification.test.mjs/. Input: | detail 91cd29a42fc3e8f22457'],
    ],
  },
  [companion]: { tests: 3, rows: [] },
};

const digest = value => createHash('sha256').update(value).digest('hex');
// Node can abbreviate a large assertion input. Pin the relevant workflow lines
// even when they fall outside the printed diff.
function signedInput(line) {
  const lines = name => readFileSync('.github/workflows/' + name + '.yml', 'utf8').split('\n');
  if (line === 31) {
    const uses = lines('pr').filter(s => s.includes('uses: ') && s.includes('pr-trusted.yml'));
    return digest(uses.join('\n') + '\n') === '7847671c0599d388fa73dfde85240f5819c6f595651f1d33f6767a92f069df02';
  }
  if (line === 53) {
    const image = lines('docker').filter(s => /^  IMAGE_NAME:|^          (outputs: type=image|cache-(from|to): type=registry)/.test(s));
    return digest(image.join('\n') + '\n') === '306c073873433282fc939cb4e844d4c70d4ada70300f37cc17ebe6fd7847a1a5';
  }
  return line === 273 && lines('cloud-readiness').includes('        run: node scripts/ci-profile/node-test.mjs scripts/cloud-source-verification.test.mjs');
}

export function policyResult(file, log, status) {
  const { tests, hash, signature, rows } = signed[file];
  const failures = readFailures(log);
  const problems = [];
  const summary = [];
  const passed = [...log.matchAll(/^✔ (.+) \([\d.]+ms\)$/gm)].map(hit => hit[1]);
  const total = name => [...log.matchAll(new RegExp('^ℹ ' + name + ' (\\d+)$', 'gm'))].map(hit => hit[1]).join(',');
  const failed = failures.length;
  const titles = [...log.matchAll(/^✖ (.+) \([\d.]+ms\)$/gm)].map(hit => hit[1]);
  // The exit code alone cannot distinguish a known failure from a broken run.
  if (status !== (failed ? 1 : 0) || total('tests') !== String(tests) ||
      total('pass') !== String(passed.length) || total('fail') !== String(failed) ||
      passed.length + failed !== tests || new Set(passed).size !== passed.length ||
      titles.length !== 2 * failed || failures.some(item => titles.filter(t => t === item.title).length !== 2) ||
      ['skipped', 'cancelled', 'todo'].some(name => total(name) !== '0') ||
      !/^ℹ duration_ms [\d.]+$/m.test(log) || (failed && !log.endsWith('  }\n'))) {
    problems.push('Incomplete or inconsistent Node test results');
  }
  const unchanged = !hash || (existsSync(file) && digest(readFileSync(file)) === hash);
  if (!unchanged) problems.push('Signed test file changed');
  const pending = new Set(failures);
  for (const [title, line, error] of rows) {
    const failure = failures.find(item => item.title === title);
    let result = 'missing or different';
    if (!failure && passed.includes(title)) {
      result = 'passed — remove this row';
    } else if (unchanged && failure && !passed.includes(title) && !failure.suite &&
               failure.errors.length === 1 && signedInput(line) &&
               failureKey({ file: failure.file, title, ...failure.errors[0] }) ===
               failureKey({ file, title, error, at: line + ': ' + file + ':10' })) {
      result = 'known failure';
      pending.delete(failure);
    } else {
      problems.push(title);
    }
    summary.push('- ' + title + ' — **' + result + '** ([signature](' + signature + '))');
  }
  for (const failure of pending) problems.push('Unexpected failure: ' + failure.title);
  return { problems, summary };
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  const file = posix.normalize(args[0]);
  if (!Object.hasOwn(signed, file)) throw new Error('Not a policy suite: ' + file);
  // Run the assertions behind the two signed failures even when both fail.
  if (file === release) args.push('./scripts/ci/release-workflows.fork.integration.test.mjs');
  // Keep the normal selection and profiling path. Profiling already selects spec.
  const reporter = process.env.PAPERCLIP_CI_PROFILE === 'true' ? [] : ['--test-reporter=spec'];
  const run = spawnSync(process.execPath, ['scripts/ci-profile/node-test.mjs', ...reporter, ...args], {
    encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'], env: { ...process.env, FORCE_COLOR: '0' },
  });
  const log = run.stdout ?? '';
  process.stdout.write(log);
  if (run.error) throw run.error;
  const { problems, summary } = policyResult(file, log, run.status);
  if (summary.length) {
    const report = '### ' + file + '\n\n' + summary.join('\n') + '\n';
    console.log(report);
    if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, report);
  }
  if (problems.length) {
    console.error(file + ': ' + problems.join('; '));
    process.exitCode = 1;
  }
}
