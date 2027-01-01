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

// Git paths are bytes, not necessarily UTF-8. Keep one code unit per byte until display.
const maxBuffer = 1024 * 1024 * 1024;
const git = (args, input) => execFileSync("git", args, { input, encoding: "latin1", maxBuffer });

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
const trees = new Map();
function isCargoIntegrationTest(path, ref) {
  const parts = path.split("/");
  for (let i = 0; i < parts.length - 1; i += 1) {
    if (parts[i] !== "tests") continue;
    if (!trees.has(ref)) trees.set(ref, new Set(git(["ls-tree", "-rtz", "--name-only", ref]).split("\0")));
    if (trees.get(ref).has(posix.join(...parts.slice(0, i), "Cargo.toml"))) return true;
  }
  return false;
}

export function classify(path, ref = head) {
  if (E2E_DIRS.some((dir) => path.startsWith(dir))) return "e2e";
  if (INTEGRATION_FILE.test(path)) return "integration";
  if (path.endsWith(".rs") && isCargoIntegrationTest(path, ref)) return "integration";
  return "unit-shaped";
}

// Git's raw list of changes. `state` is what the path became: the kind of file (100 is a regular one) and its blob.
// The header starts with \x01. With diff-tree --stdin, %P names the one parent we asked it to compare.
const COMMIT = "--format=%x01%H %P";
function* rawChanges(args, input) {
  const parts = git([...args, "--raw", "--no-abbrev", "-z"], input).split("\0");
  let commit, parent;
  for (let i = 0; i < parts.length; i += 1) {
    const part = parts[i].trim();
    if (part.startsWith("\x01")) [commit, parent = ""] = part.slice(1).split(" ");
    if (!part.startsWith(":")) continue;
    const [, mode, before, after, status] = part.split(" ");
    i += 1;
    yield { commit, parent, status, path: parts[i], state: `${mode.slice(0, 3)} ${after}`, before, after };
  }
}

const mergeBase = git(["merge-base", base, head]).trim();
// -M: a moved test file is a rename, not a new file.
const added = [...rawChanges(["diff", "--diff-filter=A", "-M", mergeBase, head])].filter(({ path }) => isTestFile(path));

// Upstream's file can arrive as a copy, in a commit of the fork's own. It counts as upstream's when it is exactly what
// upstream has had under the same path: today or at any earlier time, because the copy can be older.
// Asked once for all files: a merge of upstream adds more than a thousand, and one question for each takes minutes.
// The whole history is read, side branches too; -m adds what only a merge wrote.
function upstreamStates(paths) {
  const states = new Map(paths.map((path) => [path, new Set()]));
  for (const { path, state } of rawChanges(["log", "-m", "--no-renames", COMMIT, upstreamRef])) states.get(path)?.add(state);
  return states;
}

// Only a regular file can be upstream's: a link with the same text can point to another file here.
const unitShaped = added.filter(({ path, state }) => classify(path) === "unit-shaped" && state.startsWith("100 "));
const fromUpstream = upstreamRef && unitShaped.length ? upstreamStates(unitShaped.map(({ path }) => path)) : new Map();
const candidates = unitShaped.filter(({ path, state }) => fromUpstream.get(path)?.size && !fromUpstream.get(path).has(state))
  .map(({ path }) => path);
const modified = new Set([...rawChanges(["diff", "--diff-filter=M", mergeBase, head])].map(({ path }) => path)
  .filter((path) => isTestFile(path) && classify(path) === "unit-shaped"));

// Ask once for the diff against EACH parent, including merges. A commit date can't tell us
// which side supplied a file, or whether it survived all the way to the head.
function history() {
  const changed = new Set();
  const paths = new Set([...modified, ...candidates]);
  if (!paths.size) return { changed, own: [] };
  // An addition can reach upstream before the merge base. Only case counts stop at the base.
  const range = ["rev-list", "--topo-order", "--parents", candidates.length ? head : `${mergeBase}..${head}`];
  if (candidates.length) range.push("--boundary");
  if (upstreamRef) range.push("--not", upstreamRef);
  const beforeBase = new Set(candidates.length && modified.size ? git(["rev-list", mergeBase, "--not", upstreamRef]).trim().split("\n") : []);
  const upstream = new Set();
  const graph = new Map();
  const pairs = [];
  for (const line of git(range).trim().split("\n").filter(Boolean)) {
    const [commit, ...parents] = line.split(" ");
    if (commit.startsWith("-")) { // --boundary marks the first upstream commits
      upstream.add(commit.slice(1));
      continue;
    }
    if (!parents.length) parents.push(""); // root compared with the empty tree
    graph.set(commit, new Map(parents.map((parent) => [parent, new Map()])));
    for (const parent of parents) pairs.push(`${commit} ${parent}`.trim());
  }

  if (!pairs.length) return { changed, own: [] };
  const touched = [];
  const args = ["diff-tree", "--stdin", "--root", "-r", "--no-renames", COMMIT];
  for (const change of rawChanges(args, pairs.join("\n") + "\n")) {
    const { commit, parent, path } = change;
    if (!paths.has(path)) continue;
    const edges = graph.get(commit);
    edges.get(parent).set(path, change);
    if (edges.size === 1 && !beforeBase.has(commit) && modified.has(path)) touched.push(change);
  }

  // Where each commit's version of a new file comes from: "upstream", "fork" (our own, not a copy) or neither.
  // Only what the pull request itself takes over from upstream counts. A file that the base had and dropped again
  // doesn't come back, with cases of our own in it, because an old branch still has it.
  const fresh = candidates.length && upstream.size
    ? git(["rev-list", "--stdin"], [...upstream, "--not", mergeBase, ""].join("\n")).trim().split("\n").filter((commit) => upstream.has(commit)) : [];
  const [tip] = graph.keys();
  for (const path of candidates) {
    const from = new Map(fresh.map((commit) => [commit, "upstream"]));
    for (const [commit, edges] of [...graph].reverse()) { // parents first
      const parents = [...edges].map(([parent, diff]) => ({ from: from.get(parent), change: diff.get(path) }));
      const same = parents.filter(({ change }) => !change);
      const edited = parents.filter(({ change }) => change?.status === "M");
      // The commit took this very version over: one parent that has it from upstream is enough.
      if (same.length) from.set(commit, ["upstream", "fork"].find((origin) => same.some((parent) => parent.from === origin)));
      // It changed the file, or a merge made one of two: a parent with a test of our own spoils it.
      else if (edited.length) from.set(commit, ["fork", "upstream"].find((origin) => edited.some((parent) => parent.from === origin)));
      // It added the file, or put it in the place of a link or a folder.
      else if (!fromUpstream.get(path).has(parents[0].change.state)) from.set(commit, "fork");
    }
    if (from.get(tip) === "upstream") changed.add(path);
  }

  // Count the cases of existing files only in commits whose change is still there at the head.
  const kept = new Set();
  for (const path of new Set(touched.map((change) => change.path))) {
    const seen = new Set([tip]);
    for (const commit of seen) {
      const edges = graph.get(commit);
      if (!edges || beforeBase.has(commit)) continue;
      // Like git log -- <path>, follow an identical parent alone: the other side was dropped. Else follow both.
      const same = [...edges].find(([, diff]) => !diff.has(path));
      if (same) seen.add(same[0]);
      else for (const [parent, diff] of edges) {
        kept.add(diff.get(path));
        seen.add(parent);
      }
    }
  }
  return { changed, own: touched.filter((change) => kept.has(change)) };
}
const { changed, own } = history();

let refused = 0;
const lines = [];
for (const { path, state } of added) {
  const kind = classify(path);
  let verdict;
  if (kind !== "unit-shaped") verdict = `PASS ${kind}`;
  else if (fromUpstream.get(path)?.has(state)) verdict = "PASS upstream";
  else if (changed.has(path)) verdict = "PASS upstream-changed";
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
// The number of cases in each version of a file, all read by one `git cat-file`. Two files with the same content share
// one blob, and in another language other lines are cases: so a count belongs to the blob and the kind of line.
function countCases(own) {
  const kinds = new Map();
  for (const { path, before, after } of own)
    for (const blob of [before, after]) if (!/^0+$/.test(blob)) kinds.set(blob, (kinds.get(blob) ?? new Set()).add(caseLine(path)));
  const counts = new Map();
  if (kinds.size === 0) return () => 0;
  const out = execFileSync("git", ["cat-file", "--batch"], { input: [...kinds.keys()].join("\n"), maxBuffer });
  let at = 0;
  for (const [blob, patterns] of kinds) {
    const start = out.indexOf("\n", at) + 1;
    const [id, type, size] = out.toString("utf8", at, start).trim().split(" ");
    const end = start + Number(size);
    if (id !== blob || type !== "blob" || !/^\d+$/.test(size) || out[end] !== 10) {
      throw new Error(`git cat-file: missing or incomplete blob ${blob}`);
    }
    const lines = out.toString("utf8", start, end).split("\n");
    counts.set(blob, new Map([...patterns].map((pattern) => [pattern, lines.filter((line) => pattern.test(line)).length])));
    at = end + 1;
  }
  return (blob, path) => counts.get(blob)?.get(caseLine(path)) ?? 0;
}
const casesIn = countCases(own);
const perFile = new Map();
const perCommit = new Map();
for (const { commit, path, before, after } of own) {
  const delta = casesIn(after, path) - casesIn(before, path);
  perFile.set(path, (perFile.get(path) ?? 0) + delta);
  perCommit.set(commit, (perCommit.get(commit) ?? 0) + delta);
}
let newCases = 0;
for (const delta of perCommit.values()) newCases += Math.max(0, delta);
for (const [path, count] of perFile) if (count !== 0) lines.push(`CASES ${count > 0 ? "+" : ""}${count}\t${path}`);

for (const line of lines) console.log(Buffer.from(line, "latin1").toString("utf8"));
console.log(`RESULT added_test_files=${added.length} refused=${refused} new_cases_in_existing_unit_files=${newCases}${reportOnly ? " (report-only)" : ""}`);
if (refused > 0) {
  console.log(
    "A refused file is a new unit-shaped test. Prove the change end to end (tests/e2e/) or with a black-box " +
      "*.integration.test.* file instead (real database, real git, the real route). A fix's RED is shown the same way.",
  );
}
// Let Node flush every verdict and the summary even when CI reads the pipe slowly.
process.exitCode = refused > 0 && !reportOnly ? 1 : 0;
