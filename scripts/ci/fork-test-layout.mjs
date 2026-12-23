#!/usr/bin/env node
// Fork test layout: a pull request into the fork's lines may add end-to-end and black-box integration tests,
// but no new unit-shaped test file, unless the file arrived from upstream. No list admits one. A fix's RED is shown
// with an integration or e2e test (real database, real git, the real route), not a new unit test.
// Rule: prove a change end to end or black box; no new unit tests. It judges only files the pull
// request ADDS; files already on the line, moves and edits are not judged.
// Two more rules hold for an added integration test: it mocks none of our own modules, and if it needs the Runner's
// program it stands on the list of the lane that builds it. Both only report until STRICT_FROM, and refuse from then on.
//
// node scripts/ci/fork-test-layout.mjs --base <sha> --head <sha> [--upstream-ref <ref>] [--report-only] [--now <time>]
// Prints one line per added test file. Exit 1 when a file is refused, unless --report-only.
import { execFileSync } from "node:child_process";
import { posix } from "node:path";

const args = process.argv.slice(2);
const opt = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};
const base = opt("--base");
const head = opt("--head");
if (!base || !head) {
  console.error("usage: fork-test-layout.mjs --base <sha> --head <sha> [--upstream-ref <ref>] [--report-only]");
  process.exit(2);
}
const upstreamRef = opt("--upstream-ref");
const reportOnly = args.includes("--report-only");
const STRICT_FROM = "2026-12-28T00:00:00Z";
const strict = (opt("--now") ? Date.parse(opt("--now")) : Date.now()) >= Date.parse(STRICT_FROM);

const git = (...a) => execFileSync("git", a, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
const gitOk = (...a) => {
  try {
    execFileSync("git", a, { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
};

// The test formats this repository runs: JS/TS (vitest, node:test, Playwright), Rust (cargo test) and Python.
export const JS_TEST_FILE = /\.(test|spec)\.[cm]?[jt]sx?$/;
export const RUST_TEST_FILE = /(^|\/)tests\/.+\.rs$|(^|\/)(?:[^/]+_)?tests?\.rs$/;
export const PY_TEST_FILE = /(^|\/)test_[^/]*\.py$|_test\.py$/;
export const isTestFile = (path) => JS_TEST_FILE.test(path) || RUST_TEST_FILE.test(path) || PY_TEST_FILE.test(path);
// Browser and black-box suites that run the product from the outside.
export const E2E_DIRS = ["tests/e2e/", "tests/perf/"];
export const INTEGRATION_FILE = /\.integration\.test\.[cm]?[jt]sx?$/;

// Cargo builds each file directly in a crate's own tests/ directory (beside its Cargo.toml) as a separate crate
// that sees only the public API: Cargo's integration tests. Files in subdirectories of that tests/ directory
// (tests/common/mod.rs) are their shared support modules, so they count with them. A tests/ directory under
// src/ is a unit module.
function isCargoIntegrationTest(path, ref) {
  const parts = path.split("/");
  for (let i = 0; i < parts.length - 1; i += 1) {
    if (parts[i] !== "tests") continue;
    if (gitOk("cat-file", "-e", `${ref}:${posix.join(...parts.slice(0, i), "Cargo.toml")}`)) return true;
  }
  return false;
}

export function classify(path, ref = head) {
  if (E2E_DIRS.some((dir) => path.startsWith(dir))) return "e2e";
  if (INTEGRATION_FILE.test(path)) return "integration";
  if (path.endsWith(".rs") && isCargoIntegrationTest(path, ref)) return "integration";
  return "unit-shaped";
}

const show = (path) => {
  try {
    return execFileSync("git", ["show", `${head}:${path}`], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return "";
  }
};
// A relative path or one of our packages: vi.mock("../x.js"), vi.doMock(import("@paperclipai/db")).
const MOCKS_OWN_MODULE = /\bvi\s*\.\s*(?:do)?[mM]ock\(\s*(?:import\(\s*)?["'`]((?:\.{1,2}\/|@paperclipai\/)[^"'`]+)/g;
// These helpers skip a test, without a word, where the Runner's program isn't built.
const SKIPS_WITHOUT_RUNNER = /\b(?:realProcessIt|boxSupported|binariesAvailable)\b/;
const RUNNER_LISTS = ["scripts/run-vitest-stable-fork-native-suites.json", "scripts/run-vitest-stable.mjs"];
// A database, an HTTP call, a started process, real files. A script can't judge this (a helper or a client of ours may hold
// the real part), so a file that shows none is only named for the review, never refused.
const SHOWS_SOMETHING_REAL = /postgres|createDb|supertest|\bfetch\(|createServer|\.listen\(|\b(?:spawn|spawnSync|fork|exec|execFile|execFileSync|execSync)\(|https?:\/\/|WebSocket|new Worker\(|S3Client|realProcess|mkdtemp|writeFile/i;
/** What keeps an added integration test from proving what its name says; empty when nothing does. */
function weakness(path) {
  if (!JS_TEST_FILE.test(path)) return "";
  const text = show(path);
  const mocked = [...new Set([...text.matchAll(MOCKS_OWN_MODULE)].map((match) => match[1]))];
  if (mocked.length) return `mocks-own-module ${mocked.join(" ")}`;
  if (SKIPS_WITHOUT_RUNNER.test(text) && !RUNNER_LISTS.some((list) => show(list).includes(`"${path}"`))) return "needs-runner-but-unlisted";
  return "";
}

const mergeBase = git("merge-base", base, head).trim();
// -M: a moved test file is a rename, not a new file.
const added = git("diff", "--diff-filter=A", "-M", "--name-only", "-z", mergeBase, head)
  .split("\0")
  .filter((path) => path && isTestFile(path));

function addedFromUpstream(path) {
  if (!upstreamRef) return false;
  // The earliest commit in the range that adds this path; upstream's commits are reachable from its branch.
  const commits = git("log", "--diff-filter=A", "--format=%H", `${mergeBase}..${head}`, "--", path).trim().split("\n").filter(Boolean);
  const first = commits.at(-1);
  return Boolean(first) && gitOk("merge-base", "--is-ancestor", first, upstreamRef);
}

let refused = 0;
let weak = 0;
const lines = [];
for (const path of added) {
  const kind = classify(path);
  const why = kind === "integration" ? weakness(path) : "";
  let verdict;
  if (why && !addedFromUpstream(path)) {
    verdict = `${strict ? "REFUSE" : "REPORT"} ${why}`;
    weak += 1;
    if (strict) refused += 1;
  } else if (kind !== "unit-shaped") {
    verdict = `PASS ${kind}`;
    if (kind === "integration" && JS_TEST_FILE.test(path) && !SHOWS_SOMETHING_REAL.test(show(path)) && !addedFromUpstream(path)) verdict += " NOTE shows nothing real in this file; the review looks where it is";
  } else if (addedFromUpstream(path)) verdict = "PASS upstream";
  else {
    verdict = "REFUSE unit-shaped";
    refused += 1;
  }
  lines.push(`${verdict}\t${path}`);
}

// New cases in unit-shaped test files that already exist: reported, not refused, until the rule for them is decided.
// A case is counted in the file as a whole, before and after each of the pull request's own (non-upstream,
// non-merge) commits, so a renamed case or a moved one nets zero.
const CASE_LINE = {
  // it(, it.only(, it.skipIf(c)(, it.each(...)( and it.each`...`(; and (c ? it : it.skip)(.
  js: /^\s*(?:(?:it|test)(?:\.(?:only|skip|todo|concurrent|sequential|fails))*(?:\.(?:skipIf|runIf)\(.*?\))?(?:\.each)?\s*[(`]|\(\s*[^()]*\?\s*(?:it|test)\b[^()]*:\s*(?:it|test)\b[^()]*\)\s*\()/,
  rs: /^\s*#\[(?:[\w:]+::)?test\b/,
  py: /^\s*(?:async\s+)?def\s+test_/,
};
const caseLine = (path) => (path.endsWith(".rs") ? CASE_LINE.rs : path.endsWith(".py") ? CASE_LINE.py : CASE_LINE.js);
function countCases(ref, path) {
  let text;
  try {
    text = execFileSync("git", ["show", `${ref}:${path}`], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return 0;
  }
  const pattern = caseLine(path);
  return text.split("\n").filter((line) => pattern.test(line)).length;
}
const modified = git("diff", "--diff-filter=M", "--name-only", "-z", mergeBase, head)
  .split("\0")
  .filter((path) => path && isTestFile(path) && classify(path) === "unit-shaped");
// Counted per commit across all these files, so a case moved from one existing file to another nets zero.
const perFile = new Map();
const perCommit = new Map();
for (const path of modified) {
  const commits = git("log", "--no-merges", "--format=%H", `${mergeBase}..${head}`, "--", path).trim().split("\n").filter(Boolean)
    .filter((commit) => !(upstreamRef && gitOk("merge-base", "--is-ancestor", commit, upstreamRef)));
  for (const commit of commits) {
    const delta = countCases(commit, path) - countCases(`${commit}^`, path);
    perFile.set(path, (perFile.get(path) ?? 0) + delta);
    perCommit.set(commit, (perCommit.get(commit) ?? 0) + delta);
  }
}
let newCases = 0;
for (const delta of perCommit.values()) newCases += Math.max(0, delta);
for (const [path, count] of perFile) if (count !== 0) lines.push(`CASES ${count > 0 ? "+" : ""}${count}\t${path}`);

for (const line of lines) console.log(line);
console.log(`RESULT added_test_files=${added.length} refused=${refused} weak_integration_tests=${weak} new_cases_in_existing_unit_files=${newCases}${reportOnly ? " (report-only)" : ""}`);
if (refused > (strict ? weak : 0)) {
  console.log(
    "A refused file is a new unit-shaped test. Prove the change end to end (tests/e2e/) or with a black-box " +
      "*.integration.test.* file instead (real database, real git, the real route). A fix's RED is shown the same way.",
  );
}
if (weak > 0) {
  console.log(
    `mocks-own-module: an integration test runs our real modules; put a stand-in only at an outside edge (HTTP, a process, a provider). ` +
      `needs-runner-but-unlisted: without its line in ${RUNNER_LISTS[0]} this test is skipped in every run, and nobody sees it. ` +
      `${strict ? "Both are refused." : `Only reported until ${STRICT_FROM}, refused from then on.`}`,
  );
}
process.exit(refused > 0 && !reportOnly ? 1 : 0);
