import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmdirSync, rmSync, statSync, symlinkSync, unlinkSync, utimesSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { CAPTURE_FINGERPRINT } from "./remote-workspace-transport.js";

let root: string;
const git = (...args: string[]) => execFileSync("git", ["-c", "user.name=a", "-c", "user.email=a@example.com", ...args], { cwd: root, stdio: "pipe" });
const at = (name: string) => path.join(root, name);
const look = () => JSON.parse(execFileSync(process.execPath, ["-e",
  `const fs=require("node:fs/promises"),path=require("node:path");${CAPTURE_FINGERPRINT};treeFingerprint(process.argv[1],60000).then(r=>process.stdout.write(JSON.stringify(r)));`,
  root]).toString()) as { digest: string; whole: string };
const digest = () => look().digest;

describe("the fingerprint of an unchanged workspace", () => {
  beforeEach(() => {
    root = mkdtempSync(path.join(os.tmpdir(), "unchanged-fingerprint-"));
    git("init", "-q", "-b", "main");
    mkdirSync(at("src/deep"), { recursive: true }); writeFileSync(at("src/a.txt"), "one\n"); writeFileSync(at("src/deep/c.txt"), "deep\n"); writeFileSync(at("b.txt"), "two\n");
    // Older than Git's index, or its next "git status" rewrites the index itself.
    const past = new Date(Date.now() - 60_000); for (const name of ["src/a.txt", "src/deep/c.txt", "b.txt"]) utimesSync(at(name), past, past);
    git("add", "-A"); git("commit", "-qm", "first"); git("status");
  });
  afterEach(() => rmSync(root, { recursive: true, force: true }));

  it.each<[string, () => void]>([
    ["git status, diff and log", () => { git("status"); git("diff"); git("status"); git("log", "-1"); }],
    ["a lock file that comes and goes in .git", () => { writeFileSync(at(".git/index.lock"), ""); unlinkSync(at(".git/index.lock")); }],
    ["a temporary file that comes and goes", () => { writeFileSync(at("src/x.tmp"), "x"); unlinkSync(at("src/x.tmp")); }],
    ["an empty folder that comes and goes", () => { mkdirSync(at("src/x")); rmdirSync(at("src/x")); }],
    ["FETCH_HEAD, which is never saved", () => writeFileSync(at(".git/FETCH_HEAD"), "x\n")],
  ])("stays the same after %s", (_name, act) => {
    const before = digest(); act(); expect(digest()).toBe(before);
  });

  it.each<[string, () => void]>([
    ["a folder moved away and back", () => { renameSync(at("src"), at("away")); renameSync(at("away"), at("src")); }],
    ["a Git folder moved away and back", () => { renameSync(at(".git"), at("away")); renameSync(at("away"), at(".git")); }],
    ["a folder in a folder moved away and back", () => { renameSync(at("src/deep"), at("away")); renameSync(at("away"), at("src/deep")); }],
    ["a temporary file that comes and goes", () => { writeFileSync(at("src/x.tmp"), "x"); unlinkSync(at("src/x.tmp")); }],
  ])("tells that the tree moved while a capture ran, after %s", (_name, act) => {
    const before = look(); act(); const after = look();
    expect(after.whole).not.toBe(before.whole); expect(after.digest).toBe(before.digest);
  });

  it.runIf(process.platform === "linux")("sees a file that a program has mapped for writing, and no other mapping", async () => {
    const mapped = () => execFileSync(process.execPath, ["-e",
      `const fs=require("node:fs/promises"),path=require("node:path");${CAPTURE_FINGERPRINT};mappedForWriting(process.argv[1]).then(r=>process.stdout.write(String(r)));`,
      root]).toString();
    for (const [access, expected] of [["ACCESS_WRITE", "true"], ["ACCESS_READ", "false"], ["ACCESS_COPY", "false"]]) {
      const program = spawn("python3", ["-c", `import mmap,sys\nf=open(sys.argv[1],"r+b");m=mmap.mmap(f.fileno(),0,access=mmap.${access});print("ready",flush=True);sys.stdin.read()`,
        at("b.txt")], { stdio: ["pipe", "pipe", "inherit"] });
      await once(program.stdout, "data");
      expect(mapped()).toBe(expected);
      program.stdin.end(); await once(program, "exit");
    }
    expect(mapped()).toBe("false");
  });

  it("stays the same when Git only learns the files' times anew, as after a restore", () => {
    git("read-tree", "HEAD"); const index = readFileSync(at(".git/index")), before = digest();
    git("status"); expect(readFileSync(at(".git/index")).equals(index)).toBe(false); expect(digest()).toBe(before);
  });

  it.each<[string, () => void, () => void]>([
    ["a staged file", () => writeFileSync(at("c.txt"), "c\n"), () => git("add", "c.txt")],
    ["a file taken back from the index", () => { writeFileSync(at("c.txt"), "c\n"); git("add", "c.txt"); }, () => git("rm", "-q", "--cached", "c.txt")],
    ["a tracked file that leaves the index only", () => undefined, () => git("rm", "-q", "--cached", "b.txt")],
    ["a changed permission in the index only", () => undefined, () => git("update-index", "--chmod=+x", "b.txt")],
    ["skip-worktree", () => undefined, () => git("update-index", "--skip-worktree", "b.txt")],
    ["assume-unchanged", () => undefined, () => git("update-index", "--assume-unchanged", "b.txt")],
    ["an empty file only announced, then staged", () => { writeFileSync(at("e.txt"), ""); git("add", "-N", "e.txt"); }, () => git("add", "e.txt")],
    ["a merge conflict in the index", () => undefined, () => execFileSync("git", ["-C", root, "update-index", "--index-info"], { input:
      ["1", "2", "3"].map(stage => `100644 ${git("rev-parse", "HEAD:b.txt").toString().trim()} ${stage}\tm.txt\n`).join("") })],
  ])("changes with what the index alone says: %s", (_name, prepare, act) => {
    prepare(); const before = digest(); act(); expect(digest()).not.toBe(before);
  });

  it.each([["before the first commit", false], ["after it", true]])("changes when an announced empty file is staged whose contents Git already has, %s", (_when, committed) => {
    if (!committed) { rmSync(at(".git"), { recursive: true }); git("init", "-q", "-b", "main"); }
    writeFileSync(at("e.txt"), ""); git("add", "-N", "e.txt"); const empty = git("hash-object", "-w", "e.txt").toString().trim();
    const before = digest(); expect(digest()).toBe(before);
    git("update-index", "--cacheinfo", `100644,${empty},e.txt`);
    expect(digest()).not.toBe(before);
  });

  it("gives the same whole digest while nothing happens", () => {
    const before = look(); expect(look()).toEqual(before);
  });

  it.each<[string, () => void]>([
    ["a changed file", () => writeFileSync(at("b.txt"), "three\n")],
    ["a changed file whose size and hour are put back", () => {
      const old = statSync(at("b.txt")); writeFileSync(at("b.txt"), "tWo\n"); utimesSync(at("b.txt"), old.atime, old.mtime);
    }],
    ["a new empty file", () => writeFileSync(at("src/new.txt"), "")],
    ["a deleted file", () => unlinkSync(at("src/a.txt"))],
    ["a new empty folder", () => mkdirSync(at("empty"))],
    ["a folder's permissions", () => chmodSync(at("src"), 0o700 ^ (statSync(at("src")).mode & 0o700 ? 0o010 : 0))],
    ["a new link", () => symlinkSync("b.txt", at("link"))],
    ["a staged file", () => { writeFileSync(at("c.txt"), "c\n"); git("add", "c.txt"); }],
    ["a commit", () => git("commit", "-q", "--allow-empty", "-m", "second")],
    ["a new branch", () => git("branch", "other")],
    ["a new branch called FETCH_HEAD", () => writeFileSync(at(".git/refs/heads/FETCH_HEAD"), readFileSync(at(".git/refs/heads/main")))],
    ["a Git setting", () => git("config", "core.pager", "cat")],
    ["a file called FETCH_HEAD outside of .git", () => writeFileSync(at("FETCH_HEAD"), readFileSync(at("b.txt")))],
  ])("changes with %s", (_name, act) => {
    const before = digest(); act(); expect(digest()).not.toBe(before);
  });
});
