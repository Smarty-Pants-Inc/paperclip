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
  const save = async (PATH = process.env.PATH) => {
    const helper = path.join(base, "archive.cjs"), archive = path.join(base, "workspace.pcws");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    const saved = await run(process.execPath, [helper, "capture", workspace, archive], { env: { ...process.env, PATH } });
    return { helper, archive, manifestDigest: (JSON.parse(saved.stdout) as { manifestDigest: string }).manifestDigest };
  };
  /** Save the workspace, delete it, and restore the save into a new folder. */
  const saveAndRestore = async () => {
    const saved = await save();
    await fs.rm(workspace, { recursive: true });
    await run(process.execPath, [saved.helper, "restore", saved.archive, restored, saved.manifestDigest]);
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

  const borrowed = async () => {
    const lender = path.join(base, "lender");
    await repository(lender);
    await git(base, "clone", "-q", "--shared", lender, workspace);
    await stash(workspace, "older", "newer");
    await git(workspace, "repack", "-q", "-d");
  };

  it("when the repository borrows its objects from another one", async () => {
    await borrowed();
    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newer = newer", "stash@{1}: On main: older = older"]);
  }, 120_000);

  it("refuses the save if Git cannot fetch an intact older stash", async () => {
    await borrowed();
    // Let the mirror clone finish, then have Git itself disallow the local fetch.
    const bin = path.join(base, "bin"), real = (await run("sh", ["-c", "command -v git"])).stdout.trim();
    await fs.mkdir(bin);
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case " $* " in *" fetch "*) export GIT_ALLOW_PROTOCOL=https ;; esac
exec "${real}" "$@"
`, { mode: 0o755 });

    await expect(save(`${bin}:${process.env.PATH}`)).rejects.toMatchObject({ stderr: "remote_workspace_archive_failed: exit=128 program=git" });
    await saveAndRestore();
    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newer = newer", "stash@{1}: On main: older = older"]);
  }, 120_000);

  const looseObject = async (name: string) => {
    const id = await git(workspace, "rev-parse", name);
    return path.join(workspace, ".git", "objects", id.slice(0, 2), id.slice(2));
  };

  it("reports a corrupt older stash tree as an invalid Git repository", async () => {
    await repository(workspace);
    await stash(workspace, "older", "newer");
    const tree = await looseObject("stash@{1}^{tree}");
    await fs.chmod(tree, 0o600);
    await fs.writeFile(tree, "damaged");

    await expect(save()).rejects.toMatchObject({ stderr: "remote_workspace_archive_invalid_git_repository" });
  }, 120_000);

  it("except those whose commit or file is gone, which do not stop the save", async () => {
    await repository(workspace);
    await stash(workspace, "oldest", "file gone", "commit gone", "newest");
    for (const name of ["stash@{1}", "stash@{2}:notes.txt"]) await fs.rm(await looseObject(name));

    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newest = newest", "stash@{1}: On main: oldest = oldest"]);
    expect(await git(restored, "fsck", "--connectivity-only", "--no-dangling")).toBe("");
  }, 120_000);

  it("omits only the stashes with a missing file or commit even when Git reports a stale alternate", async () => {
    await repository(workspace);
    await stash(workspace, "oldest", "file gone", "commit gone", "newest");
    for (const name of ["stash@{1}", "stash@{2}:notes.txt"]) await fs.rm(await looseObject(name));
    await fs.writeFile(path.join(workspace, ".git", "objects", "info", "alternates"), `${path.join(base, "deleted", ".git", "objects")}\n`);

    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newest = newest", "stash@{1}: On main: oldest = oldest"]);
  }, 120_000);

  it("omits only the stash whose parent was lost when the lender deleted a branch and repacked", async () => {
    const source = path.join(base, "source"), lender = path.join(base, "lender.git");
    await repository(source);
    await git(source, "checkout", "-qb", "feature");
    await fs.writeFile(path.join(source, "feature.txt"), "feature\n");
    await git(source, "add", "feature.txt");
    await git(source, "commit", "-qm", "feature");
    await git(source, "checkout", "-q", "main");
    await git(base, "clone", "-q", "--bare", source, lender);
    await git(lender, "gc", "-q");
    await git(base, "clone", "-q", "--shared", lender, workspace);
    await stash(workspace, "oldest");
    await git(workspace, "checkout", "-q", "origin/feature");
    await stash(workspace, "borrowed");
    await git(workspace, "checkout", "-q", "main");
    await stash(workspace, "newest");

    // Repack drops the parent but leaves it in the lender's commit-graph. fsck reports both errors.
    await git(lender, "branch", "-qD", "feature");
    await git(workspace, "fetch", "-q", "--prune");
    await git(lender, "repack", "-q", "-a", "-d");
    await saveAndRestore();

    expect(await stashes(restored)).toEqual(["stash@{0}: On main: newest = newest", "stash@{1}: On main: oldest = oldest"]);
  }, 120_000);

  it("and a repository without a stash keeps a ref below refs/stash", async () => {
    await repository(workspace);
    await git(workspace, "update-ref", "--create-reflog", "refs/stash/archive", "HEAD");
    const head = await git(workspace, "rev-parse", "HEAD");

    await saveAndRestore();

    expect({ stashes: await stashes(restored), archive: await git(restored, "rev-parse", "refs/stash/archive") }).toEqual({ stashes: [], archive: head });
  }, 120_000);

  it("and a stash that is dropped during the save stops it, so that two worktrees never get different lists", async () => {
    const outside = path.join(base, "outside");
    await repository(outside);
    await stash(outside, "oldest", "dropped", "newest");
    for (const name of ["one", "two"]) await git(outside, "worktree", "add", "-q", path.join(workspace, name));
    // The real Git. When the save starts to copy the second worktree, another process has just dropped a stash.
    const bin = path.join(base, "bin"), real = (await run("sh", ["-c", "command -v git"])).stdout.trim();
    await fs.mkdir(bin);
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case " $* " in *" clone "*" ${path.join(workspace, "two")} "*) "${real}" -C "${outside}" stash drop -q "stash@{1}" ;; esac
exec "${real}" "$@"
`, { mode: 0o755 });

    await expect(save(`${bin}:${process.env.PATH}`)).rejects.toMatchObject({ stderr: expect.stringMatching(/^remote_workspace_archive_changed: check=git_\w+ key=signature/) });

    await saveAndRestore();
    const kept = ["stash@{0}: On main: newest = newest", "stash@{1}: On main: oldest = oldest"];
    expect({ one: await stashes(path.join(restored, "one")), two: await stashes(path.join(restored, "two")) }).toEqual({ one: kept, two: kept });
  }, 120_000);
});
