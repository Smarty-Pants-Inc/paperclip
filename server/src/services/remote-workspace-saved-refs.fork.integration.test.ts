import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { remoteWorkspaceArchiveScript } from "./remote-workspace-snapshot-archive.js";

const execute = promisify(execFile);
const env = {
  PATH: process.env.PATH, HOME: os.tmpdir(), GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0",
  GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture", GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
};

// The shipped archive program runs as its own process on real repositories, as it does in a sandbox.
describe.skipIf(process.platform === "win32")("the refs of a saved repository", () => {
  let root: string, helper: string;
  const git = async (cwd: string, ...args: string[]) =>
    (await execute("git", ["-C", cwd, ...args], { env, maxBuffer: 64 * 1024 * 1024 })).stdout;
  const archive = async (...args: string[]) =>
    JSON.parse((await execute(process.execPath, [helper, ...args], { env })).stdout) as { manifestDigest: string };

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "saved-refs-")));
    helper = path.join(root, "archive.cjs");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });

  const commit = async (repository: string, text: string) => {
    await fs.writeFile(path.join(repository, "work.txt"), `${text}\n`);
    await git(repository, "add", "."); await git(repository, "commit", "--quiet", "-m", text);
  };

  async function origin() {
    const source = path.join(root, "origin");
    await git(root, "init", "--quiet", "--initial-branch=main", source);
    for (const text of ["first", "second", "third"]) await commit(source, text);
    await git(source, "branch", "feature/deep/name", "HEAD~1");
    await git(source, "tag", "light", "HEAD~2");
    await git(source, "tag", "--annotate", "-m", "Released", "v1.0", "HEAD~1");
    return source;
  }

  const shapes: Record<string, (workspace: string) => Promise<unknown>> = {
    "a full clone": async workspace => git(root, "clone", "--quiet", await origin(), workspace),
    "a shallow clone": async workspace => git(root, "clone", "--quiet", "--depth=1", "--no-single-branch", `file://${await origin()}`, workspace),
    "a linked worktree": async workspace => git(await origin(), "worktree", "add", "--quiet", "-b", "linked", workspace),
    "a detached HEAD": async workspace => {
      await git(root, "clone", "--quiet", await origin(), workspace);
      await git(workspace, "checkout", "--quiet", "--detach", "HEAD~1");
    },
    "a stash": async workspace => {
      await git(root, "clone", "--quiet", await origin(), workspace);
      await fs.writeFile(path.join(workspace, "work.txt"), "stashed\n");
      await git(workspace, "stash");
    },
  };

  const state = (repository: string) => Promise.all([["for-each-ref"], ["show-ref", "--dereference"], ["rev-parse", "HEAD"],
    ["status", "--porcelain=v2", "--branch"], ["ls-files", "--stage"], ["log", "--all", "--format=%H %s"],
    ["rev-parse", "--is-shallow-repository"]].map(args => git(repository, ...args)));

  it.each(Object.keys(shapes))("are one file without invented reflogs, and come back unchanged, for %s", async shape => {
    const workspace = path.join(root, "workspace"), restored = path.join(root, "restored"), saved = path.join(root, "workspace.pcws");
    await shapes[shape]!(workspace);
    // A save keeps a remote only by an address that another machine can reach, too.
    await git(workspace, "config", "remote.origin.url", "https://example.invalid/team/repository.git");
    // Work after the clone has its own reflog, which a save has never kept.
    await commit(workspace, "local");
    const before = await state(workspace), reflog = await git(workspace, "reflog", "show", "--all");
    expect(before[1]).toContain("refs/tags/v1.0^{}");

    const { manifestDigest } = await archive("capture", workspace, saved);
    await archive("restore", saved, restored, manifestDigest);

    expect(await state(restored)).toEqual(before);
    await git(restored, "fsck", "--full", "--strict");
    const names = await fs.readdir(path.join(restored, ".git"), { recursive: true, withFileTypes: true });
    const files = names.filter(entry => entry.isFile()).map(entry => path.relative(path.join(restored, ".git"), path.join(entry.parentPath, entry.name)));
    expect(files.filter(file => /^(?:refs|logs)\//u.test(file))).toEqual([]);
    expect(files).toContain("packed-refs");
    // The save reads the agent's repository and changes nothing in it.
    expect(await state(workspace)).toEqual(before);
    expect(await git(workspace, "reflog", "show", "--all")).toBe(reflog);

    // The restored folder can be worked in and saved again.
    await commit(restored, "after the restore");
    await git(restored, "branch", "later", "HEAD~1");
    const next = path.join(root, "next.pcws"), again = path.join(root, "again"), later = await state(restored);
    await archive("restore", next, again, (await archive("capture", restored, next)).manifestDigest);
    expect(await state(again)).toEqual(later);
  }, 60_000);
});
