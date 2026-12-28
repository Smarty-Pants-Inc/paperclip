import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// Runs the real check, as the workflow does, on two real repositories: upstream, and a fork that copies files from it.
const check = fileURLToPath(new URL("./fork-test-layout.mjs", import.meta.url));

function repositories(t) {
  const root = mkdtempSync(path.join(tmpdir(), "fork-test-layout-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const env = { ...process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1" };
  const at = (name) => {
    const cwd = path.join(root, name);
    const git = (...args) => execFileSync("git", ["-c", "user.name=Test", "-c", "user.email=test@example.test", ...args], { cwd, env, encoding: "utf8" }).trim();
    const commit = (message, files) => {
      for (const [file, text] of Object.entries(files)) {
        if (text === null) { rmSync(path.join(cwd, file)); continue; }
        mkdirSync(path.dirname(path.join(cwd, file)), { recursive: true });
        writeFileSync(path.join(cwd, file), text);
      }
      git("add", "-A");
      git("commit", "-q", "-m", message);
      return git("rev-parse", "HEAD");
    };
    return { cwd, git, commit };
  };
  mkdirSync(path.join(root, "upstream"));
  const upstream = at("upstream");
  upstream.git("init", "-q", "-b", "master");
  upstream.commit("start", { "README.md": "start" });
  execFileSync("git", ["clone", "-q", upstream.cwd, path.join(root, "fork")], { env });
  const fork = at("fork");
  const base = fork.git("rev-parse", "HEAD");
  const judge = (...options) => {
    fork.git("fetch", "-q", upstream.cwd, "master");
    const run = spawnSync(process.execPath, [check, ...(options.includes("--base") ? [] : ["--base", base]), "--head", "HEAD", ...options], { cwd: fork.cwd, env, encoding: "utf8" });
    return { status: run.status, lines: run.stdout.trim().split("\n"), stderr: run.stderr };
  };
  return { upstream, fork, judge };
}
const upstreamHead = ["--upstream-ref", "FETCH_HEAD"];

test("a copy passes in every state upstream has had under that path, and nothing else does", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("first state", { "server/src/moved-on.test.ts": "first", "server/src/dropped.test.ts": "dropped later" });
  upstream.commit("second state", { "server/src/moved-on.test.ts": "second", "server/src/today.test.ts": "today" });
  upstream.commit("one file goes", { "server/src/dropped.test.ts": null });

  fork.commit("copies of upstream's files", {
    "server/src/today.test.ts": "today",
    "server/src/moved-on.test.ts": "first",
    "server/src/dropped.test.ts": "dropped later",
  });
  const copies = judge(...upstreamHead);
  assert.equal(copies.status, 0, copies.stderr);
  assert.deepEqual(copies.lines, [
    "PASS upstream\tserver/src/dropped.test.ts",
    "PASS upstream\tserver/src/moved-on.test.ts",
    "PASS upstream\tserver/src/today.test.ts",
    "RESULT added_test_files=3 refused=0 new_cases_in_existing_unit_files=0",
  ]);

  fork.commit("files upstream never had", {
    "server/src/today.test.ts": "today, with one case more",
    "server/src/elsewhere.test.ts": "second",
    "server/src/ours.test.ts": "ours",
    "server/src/[a-z]*.test.ts": "first",
  });
  const own = judge(...upstreamHead);
  assert.equal(own.status, 1, own.stderr);
  assert.deepEqual(own.lines.filter((line) => line.startsWith("REFUSE")), [
    "REFUSE unit-shaped\tserver/src/[a-z]*.test.ts",
    "REFUSE unit-shaped\tserver/src/elsewhere.test.ts",
    "REFUSE unit-shaped\tserver/src/ours.test.ts",
    "REFUSE unit-shaped\tserver/src/today.test.ts",
  ]);
  assert.ok(own.lines.includes("PASS upstream\tserver/src/moved-on.test.ts"));
});

test("states from upstream's merges and side branches count too", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("start of both files", { "server/src/merged.test.ts": "start", "server/src/dropped-side.test.ts": "start" });
  upstream.git("checkout", "-q", "-b", "side");
  upstream.commit("side", { "server/src/merged.test.ts": "side", "server/src/dropped-side.test.ts": "side" });
  upstream.git("checkout", "-q", "master");
  upstream.commit("main", { "server/src/merged.test.ts": "main", "server/src/dropped-side.test.ts": "main" });
  // The merge writes a state of its own for one file, and for the other keeps master's.
  upstream.git("merge", "-q", "--no-commit", "-s", "ours", "side");
  upstream.commit("both", { "server/src/merged.test.ts": "main and side" });

  fork.commit("copies", { "server/src/merged.test.ts": "main and side", "server/src/dropped-side.test.ts": "side" });
  const run = judge(...upstreamHead);
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(run.lines.slice(0, 2), [
    "PASS upstream\tserver/src/dropped-side.test.ts",
    "PASS upstream\tserver/src/merged.test.ts",
  ]);
});

test("the kind of file counts: a link, or upstream's folder of that name, is no copy", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("a test and a folder", { "server/src/linked.test.ts": "elsewhere.ts", "server/src/folder.test.ts/note": "text" });
  mkdirSync(path.join(fork.cwd, "server/src"), { recursive: true });
  symlinkSync("elsewhere.ts", path.join(fork.cwd, "server/src/linked.test.ts"));
  fork.commit("a link and a file", { "server/src/folder.test.ts": "text" });
  const run = judge(...upstreamHead);
  assert.equal(run.status, 1, run.stderr);
  assert.deepEqual(run.lines.slice(0, 2), ["REFUSE unit-shaped\tserver/src/folder.test.ts", "REFUSE unit-shaped\tserver/src/linked.test.ts"]);
});

test("after a merge of upstream: its files pass, a changed one is named, the fork's own is refused", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("two tests", { "server/src/today.test.ts": "today", "server/src/resolved.test.ts": "upstream's" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "FETCH_HEAD");
  const merged = judge(...upstreamHead);
  assert.equal(merged.status, 0, merged.stderr);
  assert.deepEqual(merged.lines.slice(0, 2), ["PASS upstream\tserver/src/resolved.test.ts", "PASS upstream\tserver/src/today.test.ts"]);

  // The last name is a pattern that fits upstream's files too. It must be read as a name.
  fork.commit("after the merge", { "server/src/resolved.test.ts": "fitted to the fork", "server/src/ours.test.ts": "ours", "server/src/*.test.ts": "ours" });
  const changed = judge(...upstreamHead);
  assert.equal(changed.status, 1, changed.stderr);
  assert.deepEqual(changed.lines.slice(0, 4), [
    "REFUSE unit-shaped\tserver/src/*.test.ts",
    "REFUSE unit-shaped\tserver/src/ours.test.ts",
    "PASS upstream-changed\tserver/src/resolved.test.ts",
    "PASS upstream\tserver/src/today.test.ts",
  ]);

  const alone = judge();
  assert.equal(alone.status, 1);
  assert.ok(alone.lines.includes("REFUSE unit-shaped\tserver/src/today.test.ts"));
});

test("new cases in existing unit test files are counted, but not upstream's, moved ones or ones a merge dropped", (t) => {
  const { upstream, fork, judge } = repositories(t);
  const cases = (...names) => names.map((name) => `it("${name}", () => {});\n`).join("");
  upstream.commit("three files", { "a.test.ts": cases("a1", "a2"), "b.test.ts": cases("b1"), "c.test.ts": cases("c1") });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "FETCH_HEAD");
  const start = ["--base", fork.git("rev-parse", "HEAD")];
  fork.commit("two new, one moved", { "a.test.ts": cases("a1", "new 1", "new 2"), "b.test.ts": cases("b1", "a2") });
  fork.git("checkout", "-q", "-b", "side");
  fork.commit("dropped by the merge", { "a.test.ts": cases("a1", "new 1", "new 2", "dropped 1", "dropped 2") });
  fork.git("checkout", "-q", "-");
  fork.commit("something else", { "README.md": "changed" });
  fork.git("merge", "-q", "-s", "ours", "-m", "keep ours", "side");
  upstream.commit("a case of upstream's", { "c.test.ts": cases("c1", "c2") });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "-m", "upstream", "FETCH_HEAD");
  const run = judge(...upstreamHead, ...start);
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(run.lines, [
    "CASES +1\ta.test.ts",
    "CASES +1\tb.test.ts",
    "RESULT added_test_files=0 refused=0 new_cases_in_existing_unit_files=2",
  ]);
});
