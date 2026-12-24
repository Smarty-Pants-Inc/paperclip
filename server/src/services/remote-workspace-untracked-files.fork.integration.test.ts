import { execFile } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  captureRemoteWorkspaceDirectory,
  remoteWorkspaceGitSettingRefusal,
  restoreRemoteWorkspaceArchive,
} from "./remote-workspace-snapshot-archive.js";

const execute = promisify(execFile);
const gitEnv = {
  ...process.env,
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: os.devNull,
  GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Snapshot",
  GIT_COMMITTER_NAME: "Snapshot",
  GIT_AUTHOR_EMAIL: "snapshot@example.test",
  GIT_COMMITTER_EMAIL: "snapshot@example.test",
};

type FileFingerprint = { sha256: string; mode: number };

const git = async (cwd: string, args: string[]) =>
  (await execute("git", ["-C", cwd, ...args], { env: gitEnv, maxBuffer: 8 * 1024 * 1024 })).stdout.trim();

async function initRepository(directory: string) {
  await fs.mkdir(directory, { recursive: true });
  await git(directory, ["init", "-q", "-b", "main"]);
}

async function writeFixture(file: string, contents: string | Buffer, mode = 0o644) {
  await fs.mkdir(path.dirname(file), { recursive: true });
  await fs.writeFile(file, contents);
  await fs.chmod(file, mode);
}

async function walkWorkspaceFiles(root: string, relative = ""): Promise<string[]> {
  const entries = await fs.readdir(path.join(root, relative), { withFileTypes: true });
  const files: string[] = [];
  for (const entry of entries) {
    const next = relative ? `${relative}/${entry.name}` : entry.name;
    if (!relative && entry.name === ".git") continue;
    if (entry.isDirectory()) files.push(...await walkWorkspaceFiles(root, next));
    else if (entry.isFile()) files.push(next);
    else throw new Error(`unexpected fixture entry: ${next}`);
  }
  return files.sort();
}

async function fingerprints(root: string): Promise<Record<string, FileFingerprint>> {
  const result: Record<string, FileFingerprint> = {};
  for (const relative of await walkWorkspaceFiles(root)) {
    const source = path.join(root, relative);
    const [bytes, stat] = await Promise.all([fs.readFile(source), fs.stat(source)]);
    result[relative] = {
      sha256: crypto.createHash("sha256").update(bytes).digest("hex"),
      mode: stat.mode & 0o777,
    };
  }
  return result;
}

async function captureAndRestore(root: string, workspace: string) {
  const archivePath = path.join(root, "workspace.pcws");
  const restored = path.join(root, "restored");
  const captured = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath });
  await restoreRemoteWorkspaceArchive({
    archivePath,
    targetDir: restored,
    expectedManifestDigest: captured.manifestDigest,
  });
  return { captured, restored };
}

async function createEvidenceWorkspace(root: string) {
  const workspace = path.join(root, "workspace");
  await initRepository(workspace);
  await writeFixture(path.join(workspace, ".gitignore"), "ignored.log\n");
  await writeFixture(path.join(workspace, "tracked.txt"), "committed version\n");
  await git(workspace, ["add", ".gitignore", "tracked.txt"]);
  await git(workspace, ["commit", "-qm", "initial commit"]);
  await writeFixture(path.join(workspace, "tracked.txt"), "modified after the commit\n");

  const evidence = path.join(workspace, "evidence");
  await writeFixture(path.join(evidence, "run.zip"), crypto.randomBytes(1024 * 1024), 0o640);
  await writeFixture(path.join(evidence, "capture.webm"), crypto.randomBytes(2 * 1024 * 1024), 0o644);
  await writeFixture(path.join(evidence, "frame-1.png"), crypto.randomBytes(64 * 1024), 0o644);
  await writeFixture(path.join(evidence, "frame-2.png"), crypto.randomBytes(48 * 1024), 0o644);
  await writeFixture(path.join(evidence, "report.json"), `${JSON.stringify({ ok: true, files: 6 })}\n`);
  await writeFixture(path.join(evidence, "collect.mjs"), "console.log('evidence');\n", 0o755);
  await writeFixture(path.join(workspace, "ignored.log"), "ignored by .gitignore but part of the workspace\n", 0o600);
  return workspace;
}

describe.skipIf(process.platform === "win32")("remote workspace save keeps untracked files", () => {
  let root: string;

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-untracked-workspace-")));
  });

  afterEach(async () => {
    await fs.rm(root, { recursive: true, force: true });
  });

  it("keeps tracked, modified, untracked and ignored files with their bytes and modes through capture and restore", async () => {
    const workspace = await createEvidenceWorkspace(root);
    expect(await git(workspace, ["rev-list", "--count", "HEAD"])).toBe("1");
    expect(await git(workspace, ["check-ignore", "ignored.log"])).toBe("ignored.log");
    expect(await git(workspace, ["status", "--porcelain=v1", "--untracked-files=all"])).toMatch(/^M tracked\.txt$/m);
    const before = await fingerprints(workspace);
    const statusBefore = await git(workspace, ["status", "--porcelain=v1", "--untracked-files=all"]);
    const headBefore = await git(workspace, ["rev-parse", "HEAD"]);

    const { captured, restored } = await captureAndRestore(root, workspace);
    expect(captured.schema).toBe("paperclip.remote-workspace-archive.v1");
    expect(captured.entries).toBeGreaterThanOrEqual(9);

    const after = await fingerprints(restored);
    expect(after).toEqual(before);
    expect(Object.keys(after)).toEqual(expect.arrayContaining([
      ".gitignore",
      "tracked.txt",
      "evidence/run.zip",
      "evidence/capture.webm",
      "evidence/frame-1.png",
      "evidence/frame-2.png",
      "evidence/report.json",
      "evidence/collect.mjs",
      "ignored.log",
    ]));
    expect(after["evidence/run.zip"]).toEqual(before["evidence/run.zip"]);
    expect(after["evidence/capture.webm"]).toEqual(before["evidence/capture.webm"]);
    expect(after["evidence/collect.mjs"]?.mode).toBe(0o755);
    expect(after["ignored.log"]).toEqual(before["ignored.log"]);
    expect(after["ignored.log"]?.mode).toBe(0o600);
    expect(await git(restored, ["rev-parse", "HEAD"])).toBe(headBefore);
    expect(await git(restored, ["status", "--porcelain=v1", "--untracked-files=all"])).toBe(statusBefore);
  }, 60_000);

  it("restores a clean repository with no untracked files equal", async () => {
    const workspace = path.join(root, "clean-workspace");
    await initRepository(workspace);
    await writeFixture(path.join(workspace, ".gitignore"), "dist/\n");
    await writeFixture(path.join(workspace, "README.md"), "clean repository\n");
    await writeFixture(path.join(workspace, "tools", "run.sh"), "#!/bin/sh\necho ok\n", 0o755);
    await git(workspace, ["add", "."]);
    await git(workspace, ["commit", "-qm", "initial commit"]);
    expect(await git(workspace, ["status", "--porcelain"])).toBe("");
    const before = await fingerprints(workspace);

    const { restored } = await captureAndRestore(root, workspace);
    expect(await fingerprints(restored)).toEqual(before);
    expect(await git(restored, ["status", "--porcelain"])).toBe("");
  }, 60_000);

  it("still refuses a partial clone whose promisor remote has no url", async () => {
    const origin = path.join(root, "origin");
    await initRepository(origin);
    for (const version of [1, 2, 3]) {
      await writeFixture(path.join(origin, "history.txt"), `version ${version}\n`);
      await git(origin, ["add", "history.txt"]);
      await git(origin, ["commit", "-qm", `version ${version}`]);
    }
    const workspace = path.join(root, "partial");
    await git(root, ["clone", "-q", "--filter=blob:none", `file://${origin}`, workspace]);
    await git(workspace, ["config", "--unset", "remote.origin.url"]);
    const url = await execute("git", ["-C", workspace, "config", "--get", "remote.origin.url"], { env: gitEnv })
      .then(result => result.stdout.trim(), () => null);
    expect(url).toBeNull();
    expect(await git(workspace, ["config", "--get", "remote.origin.promisor"])).toBe("true");

    const archivePath = path.join(root, "refused.pcws");
    const failure = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath })
      .then(() => null, (error: unknown) => error);
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).message).toBe("remote_workspace_archive_unsupported_git_setting");
    expect(remoteWorkspaceGitSettingRefusal(failure)).toMatch(
      /key=remote\.origin\.promisor reason=promisor_remote_without_url$/,
    );
    await expect(fs.access(archivePath)).rejects.toThrow();
  }, 60_000);
});
