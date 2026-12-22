import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { remoteWorkspaceArchiveScript } from "./remote-workspace-snapshot-archive.js";

const run = promisify(execFile);
const env = { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_AUTHOR_NAME: "Test", GIT_AUTHOR_EMAIL: "test@example.com", GIT_COMMITTER_NAME: "Test", GIT_COMMITTER_EMAIL: "test@example.com" };
const git = async (cwd: string, ...args: string[]) => (await run("git", args, { cwd, env })).stdout.trim();

/**
 * Ours: every Git stash keeps its name when a workspace is saved and restored into a new folder.
 * The archive helper runs as its own process, with the script that a sandbox gets, over real Git repositories.
 */
describe("a restored workspace has every Git stash by name", () => {
  let base: string, workspace: string, restored: string;
  beforeEach(async () => {
    base = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "stash-names-")));
    workspace = path.join(base, "workspace");
    restored = path.join(base, "restored");
    await fs.mkdir(workspace);
  });
  afterEach(async () => { await fs.rm(base, { recursive: true, force: true }); });

  const repository = async (repo: string) => {
    await fs.mkdir(repo, { recursive: true });
    await git(repo, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(repo, "notes.txt"), "committed\n");
    await git(repo, "add", "notes.txt");
    await git(repo, "commit", "-qm", "base");
  };
  const stash = async (repo: string, ...names: string[]) => {
    for (const name of names) {
      await fs.writeFile(path.join(repo, "notes.txt"), `${name}\n`);
      await git(repo, "stash", "push", "-q", "-m", name);
    }
  };
  /** Each stash as Git lists it, with the text that it holds. */
  const stashes = async (repo: string) => {
    const names = (await git(repo, "stash", "list")).split("\n").filter(Boolean);
    return Promise.all(names.map(async name => `${name} = ${await git(repo, "show", `${name.slice(0, name.indexOf(":"))}:notes.txt`)}`));
  };
  /** Save the workspace, delete it, and restore the save into a new folder. */
  const saveAndRestore = async () => {
    const helper = path.join(base, "archive.cjs"), archive = path.join(base, "workspace.pcws");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    const saved = JSON.parse((await run(process.execPath, [helper, "capture", workspace, archive])).stdout) as { manifestDigest: string };
    await fs.rm(workspace, { recursive: true });
    await run(process.execPath, [helper, "restore", archive, restored, saved.manifestDigest]);
  };

  it("in the workspace's repository, a nested repository and a linked worktree", async () => {
    await repository(workspace);
    await stash(workspace, "older", "newer");
    const nested = path.join(workspace, "nested"), outside = path.join(base, "outside");
    await repository(nested);
    await stash(nested, "nested older", "nested newer");
    await repository(outside);
    await git(outside, "worktree", "add", "-q", path.join(workspace, "linked"));
    await stash(path.join(workspace, "linked"), "linked older", "linked newer");

    await saveAndRestore();

    expect({ root: await stashes(restored), nested: await stashes(path.join(restored, "nested")), linked: await stashes(path.join(restored, "linked")) }).toEqual({
      root: ["stash@{0}: On main: newer = newer", "stash@{1}: On main: older = older"],
      nested: ["stash@{0}: On main: nested newer = nested newer", "stash@{1}: On main: nested older = nested older"],
      linked: ["stash@{0}: On linked: linked newer = linked newer", "stash@{1}: On linked: linked older = linked older"],
    });
    // The restored list works as before: Git can drop the newest, and the older one moves up.
    await git(restored, "stash", "drop", "-q");
    expect(await stashes(restored)).toEqual(["stash@{0}: On main: older = older"]);
  }, 120_000);

  it("when the repository borrows its objects from another one", async () => {
    const lender = path.join(base, "lender");
    await repository(lender);
    await git(base, "clone", "-q", "--shared", lender, workspace);
    await stash(workspace, "older", "newer");
    await git(workspace, "repack", "-q", "-d");

    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newer = newer", "stash@{1}: On main: older = older"]);
  }, 120_000);

  it("except one whose commit is gone, which does not stop the save", async () => {
    await repository(workspace);
    await stash(workspace, "oldest", "gone", "newest");
    const gone = await git(workspace, "rev-parse", "stash@{1}");
    await fs.rm(path.join(workspace, ".git", "objects", gone.slice(0, 2), gone.slice(2)));

    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newest = newest", "stash@{1}: On main: oldest = oldest"]);
    expect(await git(restored, "fsck", "--connectivity-only", "--no-dangling")).toBe("");
  }, 120_000);
});
