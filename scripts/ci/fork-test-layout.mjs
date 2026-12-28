#!/usr/bin/env node
// Fork test layout: a pull request into the fork's lines may add end-to-end and black-box integration tests,
// but no new unit-shaped test file, unless the file arrived from upstream or is a copy of one that upstream has had.
// No list admits one. A fix's RED is shown with an integration or e2e test (real database, real git, the real route),
// not a new unit test. Rule: prove a change end to end or black box; no new unit tests. It judges only files the pull
// request ADDS; files already on the line, moves and edits are not judged.
//
// node scripts/ci/fork-test-layout.mjs --base <sha> --head <sha> [--upstream-ref <ref>] [--report-only]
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

// Upstream's file also arrives as a copy, in a commit of the fork's own. It counts as upstream's when its content is
// exactly one that upstream has had under the same path: today's or any earlier one, because the copy can be older.
// --find-object searches the whole history, side branches too; -m adds what only a merge wrote.
function sameAsUpstream(path) {
  if (!upstreamRef) return false;
  const blob = git("rev-parse", `${head}:${path}`).trim();
  return git("--literal-pathspecs", "log", "-1", "--format=%H", "-m", `--find-object=${blob}`, upstreamRef, "--", path).trim() !== "";
}

let refused = 0;
const lines = [];
for (const path of added) {
  const kind = classify(path);
  let verdict;
  if (kind !== "unit-shaped") verdict = `PASS ${kind}`;
  else if (addedFromUpstream(path)) verdict = "PASS upstream";
  else if (sameAsUpstream(path)) verdict = "PASS upstream-content";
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
console.log(`RESULT added_test_files=${added.length} refused=${refused} new_cases_in_existing_unit_files=${newCases}${reportOnly ? " (report-only)" : ""}`);
if (refused > 0) {
  console.log(
    "A refused file is a new unit-shaped test. Prove the change end to end (tests/e2e/) or with a black-box " +
      "*.integration.test.* file instead (real database, real git, the real route). A fix's RED is shown the same way.",
  );
}
process.exit(refused > 0 && !reportOnly ? 1 : 0);
