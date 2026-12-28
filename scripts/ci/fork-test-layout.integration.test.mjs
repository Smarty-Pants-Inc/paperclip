import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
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
    const run = spawnSync(process.execPath, [check, "--base", base, "--head", "HEAD", ...options], { cwd: fork.cwd, env, encoding: "utf8" });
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
    "PASS upstream-content\tserver/src/dropped.test.ts",
    "PASS upstream-content\tserver/src/moved-on.test.ts",
    "PASS upstream-content\tserver/src/today.test.ts",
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
  assert.ok(own.lines.includes("PASS upstream-content\tserver/src/moved-on.test.ts"));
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
    "PASS upstream-content\tserver/src/dropped-side.test.ts",
    "PASS upstream-content\tserver/src/merged.test.ts",
  ]);
});

test("upstream's own commits still pass as before, and without upstream a copy is refused", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("a test", { "server/src/today.test.ts": "today" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "FETCH_HEAD");
  assert.equal(judge(...upstreamHead).lines[0], "PASS upstream\tserver/src/today.test.ts");
  const alone = judge();
  assert.equal(alone.status, 1);
  assert.equal(alone.lines[0], "REFUSE unit-shaped\tserver/src/today.test.ts");
});
