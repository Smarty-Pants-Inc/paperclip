import { execFile as execFileCallback } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, copyFile, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { describe, expect, it } from "vitest";
import { prepareCommandManagedRuntime, type CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { sandboxSyncMinimumTimeoutMs, type SandboxSyncOperation, type SandboxSyncOptions } from "./sandbox-managed-runtime.js";
import { runChildProcess } from "./server-utils.js";

const execFile = promisify(execFileCallback);

async function git(cwd: string, args: string[]) {
  await execFile("git", ["-C", cwd, ...args], {
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: "Test", GIT_COMMITTER_NAME: "Test",
      GIT_AUTHOR_EMAIL: "test@example.invalid", GIT_COMMITTER_EMAIL: "test@example.invalid",
    },
  });
}

// Only the external sandbox is local. The command client chooses the transfer
// path. The provider copies the archives and runs their commands on disk.
function localProvider() {
  const commands: string[] = [];
  const transfers: { direction: "in" | "out"; operation: SandboxSyncOperation; bytes: number; options?: SandboxSyncOptions }[] = [];
  const transfer = (direction: "in" | "out"): NonNullable<CommandManagedRuntimeRunner["syncIn"]> =>
    async (operations, options) => {
      const results = [];
      for (const operation of operations) {
        let bytes = 0;
        for (const file of operation.files) {
          await mkdir(path.dirname(file.targetPath), { recursive: true });
          await copyFile(file.sourcePath, file.targetPath);
          if (file.mode != null) await chmod(file.targetPath, file.mode);
          bytes += (await stat(file.targetPath)).size;
        }
        transfers.push({ direction, operation, bytes, options });
        for (const step of operation.postUploadCommands ?? []) {
          await execFile("sh", ["-c", step.command], { cwd: step.cwd ?? "/", timeout: step.timeoutMs });
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
      }
      return { operations: results };
    };
  const runner: CommandManagedRuntimeRunner = {
    syncIn: transfer("in"),
    syncOut: transfer("out"),
    execute({ command, args = [], cwd, env, stdin, timeoutMs, onLog }) {
      commands.push(command);
      return runChildProcess(randomUUID(), command, args, {
        cwd: cwd ?? "/", env: env ?? {}, stdin, timeoutSec: (timeoutMs ?? 30_000) / 1000,
        graceSec: 1, onLog: onLog ?? (async () => {}),
      });
    },
  };
  return { runner, commands, transfers };
}

describe("sandbox managed runtime (fork guards)", () => {
  it("stages git and workspace via syncIn preserving .paperclip-runtime (native runner → 0 direct writeFile/run)", async ({ onTestFinished }) => {
    const rootDir = await mkdtemp(path.join(os.tmpdir(), "paperclip-sandbox-native-git-"));
    onTestFinished(() => rm(rootDir, { recursive: true, force: true }));
    const sourceRepoDir = path.join(rootDir, "source-repo");
    const localWorkspaceDir = path.join(rootDir, "local-workspace");
    const remoteWorkspaceDir = path.join(rootDir, "remote-workspace");
    await mkdir(sourceRepoDir, { recursive: true });
    await git(sourceRepoDir, ["init", "-b", "main"]);
    await writeFile(path.join(sourceRepoDir, "tracked.txt"), "tracked\n");
    await git(sourceRepoDir, ["add", "tracked.txt"]);
    await git(sourceRepoDir, ["commit", "-m", "base"]);
    await git(sourceRepoDir, ["worktree", "add", "-b", "work", localWorkspaceDir, "HEAD"]);
    const runtime = path.join(remoteWorkspaceDir, ".paperclip-runtime");
    await mkdir(runtime, { recursive: true });
    await writeFile(path.join(runtime, "keep.txt"), "keep\n");
    const upload = randomBytes(2 * 1024 ** 2 + 1);
    await writeFile(path.join(localWorkspaceDir, "upload.bin"), upload);

    const { runner, commands, transfers } = localProvider();
    const prepared = await prepareCommandManagedRuntime({
      spec: { remoteCwd: remoteWorkspaceDir, timeoutMs: 30_000 },
      adapterKey: "test-adapter",
      runner,
      workspaceLocalDir: localWorkspaceDir,
    });
    onTestFinished(() => prepared.cleanupWorkspaceSnapshot());

    // Direct writeFile and run both require a separate provider command.
    expect(commands).toEqual([]);
    expect(transfers).toHaveLength(1);
    const [{ direction, operation, bytes, options }] = transfers;
    expect(direction).toBe("in");
    expect(sandboxSyncMinimumTimeoutMs(0)).toBe(60_000);
    expect(bytes).toBeGreaterThan(2 * 1024 ** 2);
    expect(options).toEqual({ minimumTimeoutMs: 60_000 + Math.ceil(bytes / 1024 ** 2) * 1_000 });
    expect(operation.files.map(file => path.basename(file.targetPath)).sort()).toEqual([
      "git-workspace-upload.tar", "workspace-upload.tar",
    ]);
    expect(operation.files.every(file => file.kind === "file")).toBe(true);
    const gitCommand = operation.postUploadCommands![0].command;
    expect(gitCommand).toContain(".paperclip-runtime");
    expect(gitCommand).toContain("tar -xf");
    expect(prepared.workspaceRemoteDir).toBe(remoteWorkspaceDir);
    // Exercise the same command counter and check the staged history.
    const head = await runner.execute({ command: "git", args: ["log", "-1", "--format=%s"], cwd: remoteWorkspaceDir });
    expect(commands).toEqual(["git"]);
    expect(head.stdout.trim()).toBe("base");
    expect(await readFile(path.join(runtime, "keep.txt"), "utf8")).toBe("keep\n");
    expect(await readFile(path.join(remoteWorkspaceDir, "tracked.txt"), "utf8")).toBe("tracked\n");
    expect((await readFile(path.join(remoteWorkspaceDir, "upload.bin"))).equals(upload)).toBe(true);
  });
});
