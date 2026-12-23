import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const script = fileURLToPath(new URL("../image-cut.mjs", import.meta.url));
const identity = { GIT_AUTHOR_NAME: "test", GIT_AUTHOR_EMAIL: "test@example.invalid", GIT_COMMITTER_NAME: "test", GIT_COMMITTER_EMAIL: "test@example.invalid" };
const cut = (build, n, line = "future-line") => JSON.stringify({ build, cut: n, line });

// Black box: the program runs as the workflow runs it, in a real checkout of depth 1 that has only the pushed commit, with a real git and a real origin.
function lab(t) {
  const dir = mkdtempSync(join(tmpdir(), "image-cut-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const origin = join(dir, "origin");
  const git = (cwd, ...args) => {
    const done = spawnSync("git", args, { cwd, encoding: "utf8", env: { ...process.env, ...identity } });
    assert.equal(done.status, 0, done.stderr);
    return done.stdout.trim();
  };
  mkdirSync(join(origin, "release"), { recursive: true });
  git(origin, "init", "-q");
  git(origin, "config", "uploadpack.allowAnySHA1InWant", "true");
  let runs = 0;
  return {
    /** Lands this text of release/cut.json, or a commit without the file, and gives back the commit. */
    land(text) {
      if (text === null) rmSync(join(origin, "release/cut.json"), { force: true });
      else writeFileSync(join(origin, "release/cut.json"), text);
      git(origin, "add", "-A");
      git(origin, "commit", "-q", "--allow-empty", "-m", "land");
      return git(origin, "rev-parse", "HEAD");
    },
    push(before, after, line = "future-line") {
      const work = join(dir, `run-${(runs += 1)}`);
      mkdirSync(work);
      git(work, "init", "-q");
      git(work, "remote", "add", "origin", pathToFileURL(origin).href);
      git(work, "fetch", "-q", "--depth=1", "origin", after);
      git(work, "checkout", "-q", "FETCH_HEAD");
      const output = join(work, "output");
      writeFileSync(output, "");
      const done = spawnSync(process.execPath, [script], { cwd: work, encoding: "utf8", env: { ...process.env, BEFORE: before, AFTER: after, LINE: line, GITHUB_OUTPUT: output } });
      return { status: done.status, said: done.stdout.trim(), wrote: readFileSync(output, "utf8"), error: done.stderr };
    },
  };
}

const builds = (run) => assert.deepEqual([run.status, run.wrote, run.said.startsWith("cut: ")], [0, "build=true\n", true], JSON.stringify(run));
const doesNot = (run, why) => {
  assert.deepEqual([run.status, run.wrote], [0, "build=false\n"], JSON.stringify(run));
  assert.match(run.said, why);
};
const fails = (run, why) => {
  assert.notEqual(run.status, 0, JSON.stringify(run));
  assert.equal(run.wrote, "");
  assert.match(run.error, why);
};

test("a landed cut builds: the first one, the next try, and the next build", (t) => {
  const { land, push } = lab(t);
  const [none, first, again, next] = [land(null), land(cut(19, 0)), land(cut(19, 1)), land(cut(20, 0))];
  builds(push(none, first));
  builds(push(first, again));
  builds(push(again, next));
  builds(push(none, next)); // several commits in one push: the newest counts
});

test("a push that cuts nothing ends without an error and builds nothing", (t) => {
  const { land, push } = lab(t);
  const [none, first, again] = [land(null), land(cut(19, 1)), land(cut(19, 1))];
  doesNot(push(first, again), /did not change/); // more than 1,000 commits: GitHub starts the workflow whatever the path is
  doesNot(push(none, land(null)), /there is no/);
  doesNot(push(first, land(cut(19, 0))), /not higher than build 19, cut 1/); // a revert
  doesNot(push(first, land(cut(18, 9))), /not higher/);
  doesNot(push(first, land(JSON.stringify({ line: "future-line", cut: 1, build: 19 }, null, 2))), /not higher/); // only written in another way
  doesNot(push(first, land(cut(20, 0, "fix-line"))), /for fix-line, and this push is on future-line/); // one line merged into the other
  doesNot(push("0".repeat(40), first), /the line is new/);
});

test("a file that is not in its form is an error, and its repair can cut", (t) => {
  const { land, push } = lab(t);
  const first = land(cut(19, 1));
  let last;
  for (const text of ["", "{", "[]", "null", "19", JSON.stringify({ build: 19, cut: 2 }), JSON.stringify({ build: "19", cut: 2, line: "future-line" }), cut(19.5, 2), cut(0, 2), cut(19, -1),
    cut(19, 2, "main"), JSON.stringify({ build: 19, cut: 2, line: "future-line", force: true })]) {
    last = land(text);
    fails(push(first, last), /./);
  }
  builds(push(last, land(cut(19, 2))));
});

test("a commit that cannot be read is an error, not a missing file", (t) => {
  const { land, push } = lab(t);
  const first = land(cut(19, 1));
  fails(push("1".repeat(40), first), /git fetch ended with/);
  fails(push("", first), /BEFORE is not a full commit/);
});
