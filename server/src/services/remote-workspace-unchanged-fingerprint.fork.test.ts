import { execFileSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmdirSync, rmSync, statSync, symlinkSync, unlinkSync, utimesSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { CAPTURE_FINGERPRINT } from "./remote-workspace-transport.js";

let root: string;
const git = (...args: string[]) => execFileSync("git", ["-c", "user.name=a", "-c", "user.email=a@example.com", ...args], { cwd: root, stdio: "pipe" });
const at = (name: string) => path.join(root, name);
const digest = () => JSON.parse(execFileSync(process.execPath, ["-e",
  `const fs=require("node:fs/promises"),path=require("node:path");${CAPTURE_FINGERPRINT};treeFingerprint(process.argv[1],60000).then(r=>process.stdout.write(JSON.stringify(r)));`,
  root]).toString()).digest as string;

describe("the fingerprint of an unchanged workspace", () => {
  beforeEach(() => {
    root = mkdtempSync(path.join(os.tmpdir(), "unchanged-fingerprint-"));
    git("init", "-q", "-b", "main");
    mkdirSync(at("src")); writeFileSync(at("src/a.txt"), "one\n"); writeFileSync(at("b.txt"), "two\n");
    // Older than Git's index, or its next "git status" rewrites the index itself.
    const past = new Date(Date.now() - 60_000); for (const name of ["src/a.txt", "b.txt"]) utimesSync(at(name), past, past);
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
    ["a Git setting", () => git("config", "core.pager", "cat")],
    ["a file called FETCH_HEAD outside of .git", () => writeFileSync(at("FETCH_HEAD"), readFileSync(at("b.txt")))],
  ])("changes with %s", (_name, act) => {
    const before = digest(); act(); expect(digest()).not.toBe(before);
  });
});
