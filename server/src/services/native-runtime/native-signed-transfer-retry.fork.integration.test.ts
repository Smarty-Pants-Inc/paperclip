import { execFileSync, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  stageRemoteRunnerDirectory,
  stageRemoteRunnerFile,
  syncRemoteRunnerDirectoryOut,
} from "./native-session-executor.js";

const SCHEMA = "paperclip/environment-sync-error/v1";

function signedFailure(direction: "upload" | "download", status: number | null, extra = "") {
  const error = new JsonRpcCallError({
    code: -32000,
    message: `Boat signed ${direction} failed${extra ? `: ${extra}` : ""}`,
    data: status === null ? undefined : { schema: SCHEMA, diagnostic: { errorCode: "unknown", httpStatus: status } },
  });
  return error;
}

function copyReal(sourcePath: string, targetPath: string, kind: "file" | "directory") {
  rmSync(targetPath, { recursive: true, force: true });
  mkdirSync(dirname(targetPath), { recursive: true });
  execFileSync("cp", ["-a", sourcePath, targetPath]);
  if (kind === "file" && !existsSync(targetPath)) throw new Error("file transfer did not create its target");
}

interface Attempt {
  operationId: string;
  startedAtMs: number;
}

function localTransport(input: {
  direction: "in" | "out";
  fail: (attempt: number, operationId: string) => unknown | null;
}) {
  const attempts: Attempt[] = [];
  const sync = async (operations: Array<{ operationId: string; files: Array<{
    sourcePath: string; targetPath: string; kind: "file" | "directory";
  }> }>) => {
    const operation = operations[0]!;
    const attempt = attempts.length + 1;
    attempts.push({ operationId: operation.operationId, startedAtMs: Date.now() });
    const failure = input.fail(attempt, operation.operationId);
    if (failure) throw failure;
    for (const file of operation.files) copyReal(file.sourcePath, file.targetPath, file.kind);
    return { operations: operations.map(item => ({ operationId: item.operationId,
      filesTransferred: item.files.length, bytesTransferred: 1 })) };
  };
  const runner: CommandManagedRuntimeRunner = {
    ...(input.direction === "in" ? { syncIn: sync } : { syncOut: sync }),
    async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
      const startedAt = new Date().toISOString();
      const result = spawnSync(command, args, {
        cwd, env: env ? { ...process.env, ...env } : process.env,
        input: stdin, timeout: timeoutMs ?? 30_000, encoding: "utf8",
      });
      if (result.error) throw result.error;
      return { exitCode: result.status, signal: result.signal, stdout: result.stdout, stderr: result.stderr,
        timedOut: false, startedAt, pid: result.pid ?? null };
    },
  };
  return { runner, attempts };
}

function existingDirectory(root: string, name: string) {
  const sourcePath = join(root, name);
  mkdirSync(join(sourcePath, "nested"), { recursive: true });
  writeFileSync(join(sourcePath, "file.txt"), `${name}\n`);
  writeFileSync(join(sourcePath, "nested", "leaf.txt"), "leaf\n");
  return sourcePath;
}

function remoteTarget(remoteCwd: string, runner: CommandManagedRuntimeRunner): Extract<AdapterSandboxExecutionTarget, { kind: "remote" }> {
  return { kind: "remote", transport: "sandbox", providerKey: "boat", remoteCwd,
    environmentId: randomUUID(), leaseId: randomUUID(),
    effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
      nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
      independentControlCommands: true, incrementalSessionOutput: false,
      concurrentSyncOperations: false, duplexCommandStream: false },
    runner } as Extract<AdapterSandboxExecutionTarget, { kind: "remote" }>;
}

describeEmbeddedPostgres("Boat signed transfer retries", () => {
  const environment = nativeRestartFixture();

  it("checkpoint upload retries once after a refused signed upload and records the outcome", async () => {
    const { runtimeRoot } = environment.current;
    const { db, runId } = await environment.seedRun(randomUUID());
    // The real run row proves the embedded Postgres fixture is live; the transfer uses real files.
    expect((await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)))[0]?.id).toBe(runId);
    const root = join(runtimeRoot, `checkpoint-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "durable", "runner");
    const runner = localTransport({
      direction: "out",
      fail: attempt => attempt === 1 ? signedFailure("upload", 503) : null,
    });
    const logs: string[] = [];
    await syncRemoteRunnerDirectoryOut({
      runner: runner.runner, sourcePath, targetPath, mode: 0o700,
      onLog: (_stream, chunk) => { logs.push(chunk); },
    });
    expect(runner.attempts).toHaveLength(2);
    expect(runner.attempts[0]!.operationId).not.toBe(runner.attempts[1]!.operationId);
    expect(runner.attempts[1]!.startedAtMs - runner.attempts[0]!.startedAtMs).toBeGreaterThanOrEqual(900);
    expect(readFileSync(join(targetPath, "file.txt"), "utf8")).toBe("source\n");
    expect(logs.join("")).toContain("signed transfer retry outcome: attempt=1/7 status=503 wait=1000ms outcome=retry");
  }, 20_000);

  it("restore download retries once after a refused signed download and records the outcome", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `restore-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "backup");
    const targetPath = join(root, "restored", "runner");
    const runner = localTransport({
      direction: "in",
      fail: attempt => attempt === 1 ? signedFailure("download", 503) : null,
    });
    const logs: string[] = [];
    await stageRemoteRunnerDirectory({
      target: remoteTarget(root, runner.runner), runner: runner.runner, sourcePath, targetPath,
      mode: 0o700, onLog: (_stream, chunk) => { logs.push(chunk); },
    });
    expect(runner.attempts).toHaveLength(2);
    expect(runner.attempts[0]!.operationId).not.toBe(runner.attempts[1]!.operationId);
    expect(readFileSync(join(targetPath, "nested", "leaf.txt"), "utf8")).toBe("leaf\n");
    expect(logs.join("")).toContain("signed transfer retry outcome: attempt=1/7 status=503 wait=1000ms outcome=retry");
  }, 20_000);

  it("staging retries once after a refused signed download and records the outcome", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `staging-${randomUUID()}`);
    const sourcePath = join(root, "launch-context.json");
    mkdirSync(root, { recursive: true });
    writeFileSync(sourcePath, "{\"ok\":true}\n");
    const targetPath = join(root, "remote", "launch-context.json");
    const runner = localTransport({
      direction: "in",
      fail: attempt => attempt === 1 ? signedFailure("download", 503) : null,
    });
    const logs: string[] = [];
    await stageRemoteRunnerFile({
      target: remoteTarget(root, runner.runner), runner: runner.runner, sourcePath, targetPath,
      mode: 0o600, onLog: (_stream, chunk) => { logs.push(chunk); },
    });
    expect(runner.attempts).toHaveLength(2);
    expect(runner.attempts[0]!.operationId).not.toBe(runner.attempts[1]!.operationId);
    expect(readFileSync(targetPath, "utf8")).toBe("{\"ok\":true}\n");
    expect(logs.join("")).toContain("signed transfer retry outcome: attempt=1/7 status=503 wait=1000ms outcome=retry");
  }, 20_000);

  it("does not retry a 404 signed upload refusal", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `not-found-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "durable", "runner");
    const runner = localTransport({ direction: "out", fail: () => signedFailure("upload", 404) });
    const logs: string[] = [];
    await expect(syncRemoteRunnerDirectoryOut({
      runner: runner.runner, sourcePath, targetPath, mode: 0o700,
      onLog: (_stream, chunk) => { logs.push(chunk); },
    })).rejects.toThrow(/Boat signed upload failed.*last status 404/);
    expect(runner.attempts).toHaveLength(1);
    expect(logs).toEqual([]);
  }, 20_000);

  it("does not retry a size or hash mismatch even when the refusal carries 503", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `mismatch-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "restored", "runner");
    const runner = localTransport({
      direction: "in",
      fail: () => signedFailure("download", 503, "sha256 mismatch"),
    });
    const logs: string[] = [];
    await expect(stageRemoteRunnerDirectory({
      target: remoteTarget(root, runner.runner), runner: runner.runner, sourcePath, targetPath,
      mode: 0o700, onLog: (_stream, chunk) => { logs.push(chunk); },
    })).rejects.toThrow(/Boat signed download failed: sha256 mismatch/);
    expect(runner.attempts).toHaveLength(1);
    expect(logs).toEqual([]);
  }, 20_000);

  it("treats a 403 for an expired signed URL as transient", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `expired-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "durable", "runner");
    const runner = localTransport({
      direction: "out",
      fail: () => signedFailure("upload", 403, "signed URL expired"),
    });
    const logs: string[] = [];
    await expect(syncRemoteRunnerDirectoryOut({
      runner: runner.runner, sourcePath, targetPath, mode: 0o700,
      deadlineAtMs: Date.now() - 1,
      onLog: (_stream, chunk) => { logs.push(chunk); },
    })).rejects.toThrow(/last status 403/);
    expect(runner.attempts).toHaveLength(1);
    expect(logs.join("")).toContain("status=403 wait=1000ms outcome=deadline");
  }, 20_000);

  it("fails with the last status after every retry refuses the signed upload", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `exhausted-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "durable", "runner");
    const runner = localTransport({ direction: "out", fail: () => signedFailure("upload", 502) });
    const logs: string[] = [];
    await expect(syncRemoteRunnerDirectoryOut({
      runner: runner.runner, sourcePath, targetPath, mode: 0o700,
      onLog: (_stream, chunk) => { logs.push(chunk); },
    })).rejects.toThrow(/last status 502/);
    expect(runner.attempts).toHaveLength(8);
    const retryLines = logs.join("").split("\n").filter(line => line.includes("outcome=retry"));
    expect(retryLines).toHaveLength(7);
    expect(retryLines.map(line => /wait=(\d+)ms/.exec(line)?.[1])).toEqual(
      ["1000", "2000", "4000", "8000", "16000", "30000", "30000"]);
    expect(logs.join("")).toContain("status=502 wait=0ms outcome=exhausted");
  }, 120_000);

  it("fails at once when the operation deadline falls inside the next wait", async () => {
    const { runtimeRoot } = environment.current;
    const root = join(runtimeRoot, `deadline-${randomUUID()}`);
    const sourcePath = existingDirectory(root, "source");
    const targetPath = join(root, "restored", "runner");
    const runner = localTransport({ direction: "in", fail: () => signedFailure("download", 503) });
    const logs: string[] = [];
    const startedAtMs = Date.now();
    await expect(stageRemoteRunnerDirectory({
      target: remoteTarget(root, runner.runner), runner: runner.runner, sourcePath, targetPath,
      mode: 0o700, deadlineAtMs: Date.now() + 500,
      onLog: (_stream, chunk) => { logs.push(chunk); },
    })).rejects.toThrow(/last status 503/);
    const elapsedMs = Date.now() - startedAtMs;
    expect(elapsedMs).toBeLessThan(900);
    expect(runner.attempts).toHaveLength(1);
    expect(logs.join("")).toContain("status=503 wait=1000ms outcome=deadline");
  }, 20_000);
});
