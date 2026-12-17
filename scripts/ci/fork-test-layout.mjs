#!/usr/bin/env node
// Fork test layout: a pull request into the fork's lines may add end-to-end and black-box integration tests,
// but no new unit-shaped test file, unless the file is a caught RED, keep-listed, or arrived from upstream.
// Rule: prove a change end to end or black box; no new unit tests. It judges only files the pull
// request ADDS; files already on the line, moves and edits are not judged.
//
// node scripts/ci/fork-test-layout.mjs --base <sha> --head <sha> [--body-file <path>] [--upstream-ref <ref>]
//   [--keep-list-ref <ref>] [--report-only]
// Prints one line per added test file. Exit 1 when a file is refused, unless --report-only.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const args = process.argv.slice(2);
const opt = (name) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};
const base = opt("--base");
const head = opt("--head");
if (!base || !head) {
  console.error("usage: fork-test-layout.mjs --base <sha> --head <sha> [--body-file <path>] [--upstream-ref <ref>] [--keep-list-ref <ref>] [--report-only]");
  process.exit(2);
}
const bodyFile = opt("--body-file");
const upstreamRef = opt("--upstream-ref");
const keepListRef = opt("--keep-list-ref") ?? base;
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

export const TEST_FILE = /\.(test|spec)\.[cm]?[jt]sx?$/;
// Browser and black-box suites that run the product from the outside.
export const E2E_DIRS = ["tests/e2e/", "tests/perf/"];
export const INTEGRATION_FILE = /\.integration\.test\.[cm]?[jt]sx?$/;
export const CAUGHT_RED_LINE = /^[\s>*-]*Caught RED:\s*\S+/im;
export const KEEP_LIST_PATH = "scripts/ci/fork-test-layout-keep.json";

export function classify(path) {
  if (E2E_DIRS.some((dir) => path.startsWith(dir))) return "e2e";
  if (INTEGRATION_FILE.test(path)) return "integration";
  return "unit-shaped";
}

function readKeepList() {
  // Read from the base (or a named ref), never from the pull request, so a pull request cannot admit itself.
  let text;
  try {
    text = execFileSync("git", ["show", `${keepListRef}:${KEEP_LIST_PATH}`], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    return new Map();
  }
  const entries = JSON.parse(text);
  return new Map(entries.map((entry) => [entry.path, entry.reason]));
}

const mergeBase = git("merge-base", base, head).trim();
// -M: a moved test file is a rename, not a new file.
const added = git("diff", "--diff-filter=A", "-M", "--name-only", "-z", mergeBase, head)
  .split("\0")
  .filter((path) => path && TEST_FILE.test(path));
const body = bodyFile ? readFileSync(bodyFile, "utf8") : "";
const caughtRed = body.match(CAUGHT_RED_LINE)?.[0].trim();
const keepList = readKeepList();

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
  else if (keepList.has(path)) verdict = `PASS keep-listed (${keepList.get(path)})`;
  else if (caughtRed) verdict = `PASS caught RED (${caughtRed})`;
  else {
    verdict = "REFUSE unit-shaped";
    refused += 1;
  }
  lines.push(`${verdict}\t${path}`);
}

// New cases in unit-shaped test files that already exist: reported, not refused, until the rule for them is decided.
// Only the pull request's own (non-upstream, non-merge) commits count.
const CASE_LINE = /^\+\s*(it|test)(\.(only|each\([^)]*\)|concurrent|sequential))?\s*\(/;
const modified = git("diff", "--diff-filter=M", "--name-only", "-z", mergeBase, head)
  .split("\0")
  .filter((path) => path && TEST_FILE.test(path) && classify(path) === "unit-shaped");
let newCases = 0;
for (const path of modified) {
  const commits = git("log", "--no-merges", "--format=%H", `${mergeBase}..${head}`, "--", path).trim().split("\n").filter(Boolean)
    .filter((commit) => !(upstreamRef && gitOk("merge-base", "--is-ancestor", commit, upstreamRef)));
  let count = 0;
  for (const commit of commits) {
    count += git("show", "-U0", "--format=", commit, "--", path).split("\n").filter((line) => CASE_LINE.test(line)).length;
  }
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
      "*.integration.test.* file instead. If the file is a caught RED (it fails on the base before the fix), add a " +
      "'Caught RED: <run URL or RED-first commit and its fix commit>' line to the pull request body.",
  );
}
process.exit(refused > 0 && !reportOnly ? 1 : 0);
