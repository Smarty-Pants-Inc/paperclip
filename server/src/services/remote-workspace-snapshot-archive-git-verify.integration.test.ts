import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { deflateSync } from "node:zlib";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { captureRemoteWorkspaceDirectory } from "./remote-workspace-snapshot-archive.js";

const exec = promisify(execFile);
const gitEnv = {
  ...process.env,
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: os.devNull,
  GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Archive Verification",
  GIT_COMMITTER_NAME: "Archive Verification",
  GIT_AUTHOR_EMAIL: "archive-verification@example.test",
  GIT_COMMITTER_EMAIL: "archive-verification@example.test",
};

describe.skipIf(process.platform === "win32")("workspace archive Git object verification", () => {
  let root: string;

  const git = async (cwd: string, args: string[]) =>
    (await exec("git", ["-C", cwd, ...args], { env: gitEnv, maxBuffer: 16 * 1024 * 1024 })).stdout.trim();

  async function packedOrigin(name = "origin") {
    const origin = path.join(root, name);
    await fs.mkdir(origin);
    await git(origin, ["init", "-q", "-b", "main"]);
    await git(origin, ["config", "uploadpack.allowFilter", "true"]);
    for (const version of [1, 2, 3]) {
      await fs.writeFile(path.join(origin, "work.txt"), `version ${version}\n`);
      await git(origin, ["add", "work.txt"]);
      await git(origin, ["commit", "-qm", `version ${version}`]);
    }
    await git(origin, ["repack", "-adq"]);
    return origin;
  }

  async function freshClone(origin: string, name = "workspace") {
    const workspace = path.join(root, name);
    await git(root, ["clone", "-q", "--no-hardlinks", pathToFileURL(origin).href, workspace]);
    return workspace;
  }

  async function packFiles(workspace: string) {
    return (await fs.readdir(path.join(workspace, ".git", "objects", "pack"))).filter(name => name.endsWith(".pack"));
  }

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-archive-git-verify-")));
  });

  afterEach(async () => {
    await fs.rm(root, { recursive: true, force: true });
  });

  it("captures a clean freshly cloned repository without running index-pack --verify", async () => {
    const workspace = await freshClone(await packedOrigin());
    expect(await packFiles(workspace)).not.toEqual([]);
    const log = path.join(root, "git-commands.log");
    const realGit = path.join((await exec("git", ["--exec-path"], { env: gitEnv })).stdout.trim(), "git");
    const bin = path.join(root, "bin");
    await fs.mkdir(bin);
    const quote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
printf '%s\\n' "$*" >> ${quote(log)}
exec ${quote(realGit)} "$@"
`, { mode: 0o700 });
    const previousPath = process.env.PATH;
    process.env.PATH = `${bin}${path.delimiter}${previousPath ?? ""}`;
    try {
      const captured = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath: path.join(root, "clean.pcws") });
      expect(captured.entries).toBeGreaterThan(0);
    } finally {
      process.env.PATH = previousPath;
    }
    const commands = (await fs.readFile(log, "utf8")).split("\n").filter(Boolean);
    expect(commands.filter(command => /(?:^| )index-pack(?: |$)/u.test(command) && /(?:^| )--verify(?: |$)/u.test(command))).toEqual([]);
  }, 60_000);

  it.each(["truncated pack", "corrupt loose object"] as const)("still refuses a %s", async fault => {
    const origin = await packedOrigin();
    const workspace = path.join(root, fault.replaceAll(" ", "-"));
    let cloneSource = pathToFileURL(origin).href;
    if (fault === "truncated pack") {
      // A blob:none partial clone takes the offline object-copy path, so the
      // copied pack itself is what must fail the pack checksum.
      await git(root, ["clone", "-q", "--filter=blob:none", cloneSource, workspace]);
      await git(workspace, ["config", "remote.origin.url", "https://example.invalid/source.git"]);
      const packs = await packFiles(workspace);
      expect(packs).not.toEqual([]);
      const pack = path.join(workspace, ".git", "objects", "pack", packs[0]!);
      const { size } = await fs.stat(pack);
      await fs.chmod(pack, 0o600);
      await fs.truncate(pack, size - 4);
    } else {
      await git(root, ["clone", "-q", "--no-hardlinks", cloneSource, workspace]);
      await fs.writeFile(path.join(workspace, "staged.txt"), "accepted staged work\n");
      await git(workspace, ["add", "staged.txt"]);
      const oid = await git(workspace, ["rev-parse", ":staged.txt"]);
      const loose = path.join(workspace, ".git", "objects", oid.slice(0, 2), oid.slice(2));
      const corrupt = Buffer.from("different bytes\n");
      await fs.chmod(loose, 0o600);
      await fs.writeFile(loose, deflateSync(Buffer.concat([Buffer.from(`blob ${corrupt.length}\0`), corrupt])));
    }
    await expect(captureRemoteWorkspaceDirectory({
      cwd: workspace,
      archivePath: path.join(root, `${fault.replaceAll(" ", "-")}.pcws`),
    })).rejects.toThrow();
  }, 60_000);
});
