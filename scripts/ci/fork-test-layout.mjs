#!/usr/bin/env node
// Fork test layout: a pull request into the fork's lines may add end-to-end and black-box integration tests,
// but no new unit-shaped test file, unless the file arrived from upstream. No list admits one. A fix's RED is shown
// with an integration or e2e test (real database, real git, the real route), not a new unit test.
// Rule: prove a change end to end or black box; no new unit tests. It judges only files the pull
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
// that sees only the public API: Cargo's integration tests. A tests/ directory under src/ is a unit module.
function isCargoIntegrationTest(path, ref) {
  if (!/(^|\/)tests\/[^/]+\.rs$/.test(path)) return false;
  const crate = path.slice(0, path.lastIndexOf("tests/"));
  return gitOk("cat-file", "-e", `${ref}:${posix.join(crate, "Cargo.toml")}`);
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

let refused = 0;
const lines = [];
for (const path of added) {
  const kind = classify(path);
  let verdict;
  if (kind !== "unit-shaped") verdict = `PASS ${kind}`;
  else if (addedFromUpstream(path)) verdict = "PASS upstream";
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
  js: /^\s*(?:it|test)(?:\.(?:only|skip|todo|concurrent|sequential|fails))*(?:\.each)?\s*[(`]/,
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
let newCases = 0;
for (const path of modified) {
  const commits = git("log", "--no-merges", "--format=%H", `${mergeBase}..${head}`, "--", path).trim().split("\n").filter(Boolean)
    .filter((commit) => !(upstreamRef && gitOk("merge-base", "--is-ancestor", commit, upstreamRef)));
  let count = 0;
  for (const commit of commits) count += countCases(commit, path) - countCases(`${commit}^`, path);
  if (count > 0) {
    newCases += count;
    lines.push(`CASES +${count}\t${path}`);
  }
}

for (const line of lines) console.log(line);
console.log(`RESULT added_test_files=${added.length} refused=${refused} new_cases_in_existing_unit_files=${newCases}${reportOnly ? " (report-only)" : ""}`);
if (refused > 0) {
  console.log(
    "A refused file is a new unit-shaped test. Prove the change end to end (tests/e2e/) or with a black-box " +
      "*.integration.test.* file instead (real database, real git, the real route). A fix's RED is shown the same way.",
  );
}
process.exit(refused > 0 && !reportOnly ? 1 : 0);
