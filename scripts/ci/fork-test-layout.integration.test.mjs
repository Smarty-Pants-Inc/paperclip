import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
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
  // Give successive commits distinct dates, including commits in the two different repositories.
  let clock = 1700000000;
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
      env.GIT_AUTHOR_DATE = env.GIT_COMMITTER_DATE = `${clock++} +0000`;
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
  for (const repo of [upstream, fork]) {
    mkdirSync(path.join(repo.cwd, "server/src"), { recursive: true });
    symlinkSync("elsewhere.ts", path.join(repo.cwd, "server/src/same-link.test.ts"));
  }
  upstream.commit("a test, a folder and a link", { "server/src/linked.test.ts": "elsewhere.ts", "server/src/folder.test.ts/note": "text", "server/src/elsewhere.ts": "upstream's" });
  symlinkSync("elsewhere.ts", path.join(fork.cwd, "server/src/linked.test.ts"));
  // The last link is upstream's letter for letter, but here it leads to the fork's own cases.
  fork.commit("two links and a file", { "server/src/folder.test.ts": "text", "server/src/elsewhere.ts": "ours" });
  const run = judge(...upstreamHead);
  assert.equal(run.status, 1, run.stderr);
  assert.deepEqual(run.lines.slice(0, 3), [
    "REFUSE unit-shaped\tserver/src/folder.test.ts",
    "REFUSE unit-shaped\tserver/src/linked.test.ts",
    "REFUSE unit-shaped\tserver/src/same-link.test.ts",
  ]);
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

test("a folder, a deletion and a change of file kind break the link to an upstream addition", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("two tests and a directory", {
    "deleted.test.ts": "old",
    "folder.test.ts/child": "child",
    "link.test.ts": "other.ts",
  });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "--ff-only", "FETCH_HEAD");
  fork.commit("remove the imported test", { "deleted.test.ts": null });
  fork.git("rm", "-qr", "folder.test.ts", "link.test.ts");
  symlinkSync("other.ts", path.join(fork.cwd, "link.test.ts"));
  fork.commit("replace all three", { "deleted.test.ts": "new", "folder.test.ts": "new" });

  const run = judge(...upstreamHead);
  assert.equal(run.status, 1, run.stderr);
  assert.deepEqual(run.lines.slice(0, 4), [
    "REFUSE unit-shaped\tdeleted.test.ts",
    "REFUSE unit-shaped\tfolder.test.ts",
    "REFUSE unit-shaped\tlink.test.ts",
    "RESULT added_test_files=3 refused=3 new_cases_in_existing_unit_files=0",
  ]);
});

function deletedBeforeBase(t) {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("add test", { "old.test.ts": "it('first')\n" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "--ff-only", "FETCH_HEAD");
  const base = fork.commit("drop the test on the fork", { "old.test.ts": null });
  return { upstream, fork, judge: () => judge(...upstreamHead, "--base", base) };
}

test("a merge can restore a shortened upstream test that the fork deleted before the base", (t) => {
  const { upstream, fork, judge } = deletedBeforeBase(t);
  upstream.commit("extend the test", { "old.test.ts": "it('first')\nit('second')\n" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  assert.throws(() => fork.git("merge", "-q", "FETCH_HEAD"), { status: 1 });
  assert.equal(fork.git("status", "--porcelain"), "DU old.test.ts");
  fork.commit("keep only the second case", { "old.test.ts": "it('second')\n" });

  const run = judge();
  assert.equal(run.status, 0, run.stderr);
  assert.deepEqual(run.lines, [
    "PASS upstream-changed\told.test.ts",
    "RESULT added_test_files=1 refused=0 new_cases_in_existing_unit_files=0",
  ]);
});

test("a fork-only addition after the same deletion is not an upstream change", (t) => {
  const { fork, judge } = deletedBeforeBase(t);
  fork.commit("add our own test", { "old.test.ts": "it('second')\n" });
  const run = judge();
  assert.equal(run.status, 1, run.stderr);
  assert.equal(run.lines[0], "REFUSE unit-shaped\told.test.ts");
});

test("an upstream merge can itself introduce a test that the fork adapts", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.git("checkout", "-q", "-b", "side");
  upstream.commit("side", { "side.txt": "side" });
  upstream.git("checkout", "-q", "master");
  upstream.git("merge", "-q", "--no-ff", "--no-commit", "side");
  upstream.commit("add during merge", { "new.test.ts": "upstream" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "--ff-only", "FETCH_HEAD");
  fork.commit("adapt", { "new.test.ts": "adapted" });
  const run = judge(...upstreamHead);
  assert.equal(run.status, 0, run.stderr);
  assert.equal(run.lines[0], "PASS upstream-changed\tnew.test.ts");
});

for (const first of ["fork", "upstream"]) {
  test(`a new test of our own doesn't get in under the name of one of upstream's (${first} first)`, (t) => {
    const { upstream, fork, judge } = repositories(t);
    const sides = first === "fork" ? [fork, upstream] : [upstream, fork];
    for (const side of sides) side.commit("add", { "both.test.ts": side === fork ? "ours\n" : "theirs\n" });
    fork.git("fetch", "-q", upstream.cwd, "master");
    assert.throws(() => fork.git("merge", "-q", "FETCH_HEAD"), { status: 1 });
    assert.equal(fork.git("status", "--porcelain"), "AA both.test.ts");
    fork.commit("resolve", { "both.test.ts": "ours\ntheirs\n" });
    const run = judge(...upstreamHead);
    assert.equal(run.status, 1, run.stderr);
    assert.equal(run.lines[0], "REFUSE unit-shaped\tboth.test.ts");
  });
}

for (const way of ["merges the line and keeps its version", "merges an old branch"]) {
  test(`upstream's test that the line deleted doesn't come back with our own cases: the pull request ${way}`, (t) => {
    const { upstream, fork, judge } = repositories(t);
    upstream.commit("add", { "old.test.ts": "theirs\n" });
    fork.git("fetch", "-q", upstream.cwd, "master");
    fork.git("merge", "-q", "FETCH_HEAD");
    fork.git("checkout", "-q", "-b", "ours");
    fork.commit("our cases", { "old.test.ts": "theirs\nours\n" });
    fork.git("checkout", "-q", "-");
    const line = fork.git("symbolic-ref", "--short", "HEAD");
    const base = fork.commit("delete it", { "old.test.ts": null });
    if (way.startsWith("merges the line")) fork.git("checkout", "-q", "ours");
    assert.throws(() => fork.git("merge", "-q", way.startsWith("merges the line") ? line : "ours"), { status: 1 });
    fork.commit("keep it", { "old.test.ts": "theirs\nours\n" });
    const run = judge(...upstreamHead, "--base", base);
    assert.equal(run.status, 1, run.stderr);
    assert.equal(run.lines[0], "REFUSE unit-shaped\told.test.ts");
  });
}

// Both sides of a merge can hold the same state of upstream's file. Either can be the way that leads back to upstream.
const sameOnBothSides = {
  "a copy, then a merge of upstream": ({ fork, merge }) => {
    fork.commit("copy", { "new.test.ts": "upstream's" });
    merge();
  },
  "a merge of upstream, taken back and put in again, then a second one": ({ upstream, fork, merge }) => {
    merge();
    fork.git("revert", "-n", "-m", "1", "HEAD");
    fork.commit("take it back", {});
    fork.git("revert", "-n", "HEAD");
    fork.commit("put it in again", {});
    upstream.commit("something else", { "more.txt": "more" });
    merge();
  },
  "a copy on one line, a merge of upstream on it, then the join with the other line": ({ fork, merge }) => {
    fork.git("checkout", "-q", "-b", "other");
    fork.commit("copy", { "new.test.ts": "upstream's" });
    merge();
    fork.git("checkout", "-q", "-");
    fork.commit("something of this line's own", { "line.txt": "line" });
    fork.git("merge", "-q", "--no-ff", "-m", "join", "other");
  },
};
for (const [name, arrive] of Object.entries(sameOnBothSides)) {
  test(`an upstream test that the fork adapts passes: ${name}`, (t) => {
    const { upstream, fork, judge } = repositories(t);
    upstream.commit("add", { "new.test.ts": "upstream's" });
    fork.commit("the fork's own work", { "own.txt": "own" });
    const merge = () => {
      fork.git("fetch", "-q", upstream.cwd, "master");
      fork.git("merge", "-q", "--no-ff", "-m", "upstream", "FETCH_HEAD");
    };
    arrive({ upstream, fork, merge });
    fork.commit("adapt", { "new.test.ts": "adapted" });
    const run = judge(...upstreamHead);
    assert.equal(run.status, 0, run.stderr);
    assert.equal(run.lines[0], "PASS upstream-changed\tnew.test.ts");
  });
}

// A port and a squash of it are the same file. Only the port's history shows that it's upstream's.
for (const [name, resolved, verdict] of [
  ["the join changes nothing", "adapted", "PASS upstream-changed"],
  ["the join writes a third version", "adapted\nours\n", "REFUSE unit-shaped"],
]) {
  for (const from of ["port", "squash"]) {
    test(`an adapted upstream test joined with a squash of it, from the ${from}: ${name}`, (t) => {
      const { upstream, fork, judge } = repositories(t);
      upstream.commit("add", { "new.test.ts": "upstream's" });
      fork.git("branch", "squash");
      fork.git("checkout", "-q", "-b", "port");
      fork.git("fetch", "-q", upstream.cwd, "master");
      fork.git("merge", "-q", "--no-ff", "-m", "upstream", "FETCH_HEAD");
      fork.commit("adapt", { "new.test.ts": "adapted" });
      fork.git("checkout", "-q", "squash");
      fork.git("merge", "-q", "--squash", "port");
      fork.commit("squash", {});
      assert.equal(judge(...upstreamHead).lines[0], "REFUSE unit-shaped\tnew.test.ts");
      fork.git("checkout", "-q", from);
      fork.git("merge", "-q", "--no-ff", "--no-commit", from === "port" ? "squash" : "port");
      fork.commit("join", { "new.test.ts": resolved });
      const run = judge(...upstreamHead);
      assert.equal(run.status, verdict.startsWith("PASS") ? 0 : 1, run.stderr);
      assert.equal(run.lines[0], `${verdict}\tnew.test.ts`);
    });
  }
}

test("an old branch can't bring back the fork's own deleted test because upstream has another of that name", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("add", { "same.test.ts": "upstream's" });
  fork.commit("add our own", { "same.test.ts": "ours" });
  fork.git("branch", "old");
  const base = fork.commit("delete it", { "same.test.ts": null });
  fork.git("checkout", "-q", "old");
  fork.commit("change it on the old branch", { "same.test.ts": "ours, changed" });
  fork.git("checkout", "-q", "-");
  assert.throws(() => fork.git("merge", "-q", "old"), { status: 1 });
  fork.commit("keep the old branch's", { "same.test.ts": "ours, changed" });
  const run = judge(...upstreamHead, "--base", base);
  assert.equal(run.status, 1, run.stderr);
  assert.equal(run.lines[0], "REFUSE unit-shaped\tsame.test.ts");
});

test("a file that upstream got by a rename counts as upstream's under its new name", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("add", { "old.test.ts": "one line\nand another\n" });
  upstream.git("mv", "old.test.ts", "renamed.test.ts");
  upstream.commit("rename", {});
  fork.commit("copy", { "renamed.test.ts": "one line\nand another\n" });
  const run = judge(...upstreamHead);
  assert.equal(run.status, 0, run.stderr);
  assert.equal(run.lines[0], "PASS upstream\trenamed.test.ts");
});

test("a rename of an existing test is not an addition; a new path cannot inherit an upstream name", (t) => {
  const { upstream, fork, judge } = repositories(t);
  upstream.commit("original", { "old.test.ts": "upstream" });
  fork.git("fetch", "-q", upstream.cwd, "master");
  fork.git("merge", "-q", "--ff-only", "FETCH_HEAD");
  const imported = fork.git("rev-parse", "HEAD");
  fork.git("mv", "old.test.ts", "new.test.ts");
  fork.commit("move", {});

  const move = judge(...upstreamHead, "--base", imported);
  assert.equal(move.status, 0, move.stderr);
  assert.deepEqual(move.lines, ["RESULT added_test_files=0 refused=0 new_cases_in_existing_unit_files=0"]);
  const added = judge(...upstreamHead);
  assert.equal(added.status, 1, added.stderr);
  assert.equal(added.lines[0], "REFUSE unit-shaped\tnew.test.ts");

  fork.git("mv", "new.test.ts", "old.test.ts");
  fork.commit("move back with different content", { "old.test.ts": "ours" });
  const returned = judge(...upstreamHead);
  assert.equal(returned.status, 1, returned.stderr);
  assert.equal(returned.lines[0], "REFUSE unit-shaped\told.test.ts");
});

test("different path bytes do not make an exact copy even if both names decode to the same text", (t) => {
  const { upstream, fork, judge } = repositories(t);
  for (const repo of [upstream, fork]) {
    const bytes = repo === upstream ? Buffer.from([0xe9]) : Buffer.from("\ufffd");
    writeFileSync(Buffer.concat([Buffer.from(repo.cwd + "/caf"), bytes, Buffer.from(".test.ts")]), "same");
    repo.commit("add", {});
  }
  const run = judge(...upstreamHead);
  assert.equal(run.status, 1, run.stderr);
  assert.equal(run.lines[0], "REFUSE unit-shaped\tcaf\ufffd.test.ts");
});

test("a missing intermediate blob stops the check instead of shifting the remaining case counts", (t) => {
  const { fork, judge } = repositories(t);
  const base = fork.commit("existing tests", { "a.test.ts": "it('a')\n", "b.test.ts": "it('b')\n" });
  fork.commit("intermediate", { "a.test.ts": "it('a')\nit('new')\n" });
  const blob = fork.git("rev-parse", "HEAD:a.test.ts");
  fork.commit("edit both", { "a.test.ts": "it('renamed')\n", "b.test.ts": "it('b')\nit('another')\n" });
  const dir = path.join(fork.cwd, ".git");
  renameSync(path.join(dir, "objects", blob.slice(0, 2), blob.slice(2)), path.join(dir, blob));

  const run = judge("--base", base, "--report-only");
  assert.notEqual(run.status, 0);
  assert.ok(run.stderr.includes(blob), run.stderr);
  assert.ok(!run.lines.some((line) => line.startsWith("RESULT")));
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

test("two test files with the same content are each counted in their own language", (t) => {
  const { fork, judge } = repositories(t);
  const files = (text) => ({ "a.test.ts": text, "test_a.py": text, "tests.rs": text });
  const base = fork.commit("the same old content", files("# nothing yet\n"));
  fork.commit("the same new content", files("def test_one():\n    pass\nasync def test_two():\n    pass\n"));
  const python = judge("--base", base);
  assert.equal(python.status, 0, python.stderr);
  assert.deepEqual(python.lines, ["CASES +2\ttest_a.py", "RESULT added_test_files=0 refused=0 new_cases_in_existing_unit_files=2"]);

  fork.commit("another language's cases", files('it("one", () => {});\n#[test]\n'));
  const all = judge("--base", base);
  assert.equal(all.status, 0, all.stderr);
  assert.deepEqual(all.lines.slice(0, 2), ["CASES +1\ta.test.ts", "CASES +1\ttests.rs"]);
});
