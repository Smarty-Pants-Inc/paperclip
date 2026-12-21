import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createRequire } from "node:module";
import { basename, join } from "node:path";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { heartbeatRuns } from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { eq } from "drizzle-orm";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import {
  stageRemoteRunnerDirectory,
  stageRemoteRunnerFile,
  syncRemoteRunnerDirectoryOut,
} from "./native-session-executor.js";

const NO_STATUS_MARKER = "BOAT-REFUSAL-NO-STATUS";

interface ScenarioResponse {
  status: number;
  body?: string;
  headers?: Record<string, string>;
}

interface SignedRequest {
  direction: "upload" | "download";
  operationId: string;
  key: string;
  startedAtMs: number;
  status: number;
  bytes?: number;
}

interface SignedServer {
  baseUrl: string;
  requests: SignedRequest[];
  uploads: Map<string, Buffer>;
  close(): Promise<void>;
}

function readBody(request: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    request.on("data", chunk => chunks.push(Buffer.from(chunk)));
    request.on("end", () => resolve(Buffer.concat(chunks)));
    request.on("error", reject);
  });
}

function sendResponse(response: ServerResponse, scenario: ScenarioResponse) {
  response.writeHead(scenario.status, {
    "content-type": "text/plain",
    ...(scenario.headers ?? {}),
  });
  response.end(scenario.body ?? "");
}

async function startSignedServer(input: {
  uploadResponses?: ScenarioResponse[];
  downloadResponses?: ScenarioResponse[];
} = {}): Promise<SignedServer> {
  const requests: SignedRequest[] = [];
  const uploads = new Map<string, Buffer>();
  const uploadResponses = input.uploadResponses ?? [];
  const downloadResponses = input.downloadResponses ?? [];
  const counts = { upload: 0, download: 0 };
  const server = createServer(async (request, response) => {
    try {
      const url = new URL(request.url ?? "/", "http://127.0.0.1");
      const parts = url.pathname.split("/").filter(Boolean);
      if (parts[0] !== "signed" || (parts[1] !== "upload" && parts[1] !== "download") || !parts[2]) {
        response.writeHead(404, { "content-type": "text/plain" });
        response.end("unknown endpoint");
        return;
      }
      const direction = parts[1];
      const operationId = decodeURIComponent(parts[2]);
      const key = direction === "upload"
        ? url.searchParams.get("target") ?? ""
        : url.searchParams.get("source") ?? "";
      const startedAtMs = Date.now();
      const body = direction === "upload" ? await readBody(request) : undefined;
      const queue = direction === "upload" ? uploadResponses : downloadResponses;
      const index = counts[direction]++;
      const scenario = queue[Math.min(index, queue.length - 1)] ?? { status: 200 };
      const entry: SignedRequest = {
        direction, operationId, key, startedAtMs, status: scenario.status,
        ...(body ? { bytes: body.length } : {}),
      };
      requests.push(entry);
      if (direction === "upload" && scenario.status === 200 && !(scenario.body ?? "").includes(NO_STATUS_MARKER)) {
        uploads.set(key, body!);
      }
      if (direction === "download" && scenario.status === 200) {
        const archive = uploads.get(key);
        if (!archive) {
          entry.status = 404;
          sendResponse(response, { status: 404, body: "missing archive" });
          return;
        }
        entry.bytes = archive.length;
        response.writeHead(200, { "content-type": "application/gzip", "content-length": archive.length });
        response.end(archive);
        return;
      }
      sendResponse(response, scenario);
    } catch (error) {
      response.writeHead(500, { "content-type": "text/plain" });
      response.end(error instanceof Error ? error.message : String(error));
    }
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("signed URL server did not bind a TCP port");
  return {
    baseUrl: `http://127.0.0.1:${address.port}`,
    requests,
    uploads,
    close: async () => {
      server.closeAllConnections?.();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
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
  const manager = createPluginWorkerManager();
  const pluginId = `test.boat-signed-${randomUUID()}`;
  const manifest: PaperclipPluginManifestV1 = {
    id: pluginId, apiVersion: 1, version: "1.0.0", displayName: "Boat signed transfer fixture",
    description: "Boat signed transfer fixture", author: "Paperclip", categories: ["automation"],
    capabilities: [], entrypoints: { worker: "boat-signed-transfer.fork.mjs" },
  };
  beforeAll(async () => {
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "boat-signed-transfer.fork.mjs"),
      manifest, config: {},
      execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: {},
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  function workerRunner(input: {
    baseUrl: string;
    root: string;
    direction: "in" | "out";
  }) {
    const driverKey = "boat-signed-transfer";
    const companyId = randomUUID();
    const environmentId = randomUUID();
    const config = { signedUrlBase: input.baseUrl, remoteCwd: input.root };
    const lease = { providerLeaseId: randomUUID(), metadata: { remoteCwd: input.root }, expiresAt: null };
    const call = (method: string, params: Record<string, unknown>) =>
      manager.call(pluginId, method, params, 30_000);
    const sync = async (operations: unknown[], options?: { minimumTimeoutMs?: number }) =>
      await call(input.direction === "in" ? "environmentSyncIn" : "environmentSyncOut", {
        driverKey, companyId, environmentId, config, lease, operations,
        ...(options?.minimumTimeoutMs === undefined ? {} : { minimumTimeoutMs: options.minimumTimeoutMs }),
      }) as Awaited<ReturnType<NonNullable<CommandManagedRuntimeRunner["syncOut"]>>>;
    const runner: CommandManagedRuntimeRunner = {
      ...(input.direction === "in" ? { syncIn: sync } : { syncOut: sync }),
      async execute({ command, args = [], cwd, env, timeoutMs }) {
        const result = await call("environmentExecute", {
          driverKey, companyId, environmentId, config, lease, command, args,
          ...(cwd === undefined ? {} : { cwd }),
          ...(env === undefined ? {} : { env }),
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
          bypassSession: true,
        }) as {
          exitCode: number | null; signal?: string | null; timedOut: boolean; stdout: string; stderr: string;
          startedAt?: string; pid?: number | null;
        };
        return {
          exitCode: result.exitCode, signal: result.signal ?? null, timedOut: result.timedOut,
          stdout: result.stdout, stderr: result.stderr,
          startedAt: result.startedAt ?? new Date().toISOString(),
          pid: result.pid ?? null,
        };
      },
    };
    return { runner, config, lease, driverKey, companyId, environmentId };
  }

  async function seedDownload(input: {
    baseUrl: string;
    root: string;
    sourcePath: string;
    kind: "file" | "directory";
  }): Promise<string> {
    const seedRoot = join(input.root, "seeded-remote");
    const seedPath = input.kind === "directory"
      ? join(seedRoot, basename(input.sourcePath))
      : join(seedRoot, basename(input.sourcePath));
    const upload = workerRunner({ baseUrl: input.baseUrl, root: input.root, direction: "out" });
    await upload.runner.syncOut!([{
      operationId: `seed-${randomUUID()}`,
      files: [{ sourcePath: input.sourcePath, targetPath: seedPath, kind: input.kind }],
    }]);
    return seedPath;
  }

  it("checkpoint upload retries once after a refused signed upload and records the outcome", async () => {
    const { runtimeRoot } = environment.current;
    const { db, runId } = await environment.seedRun(randomUUID());
    expect((await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)))[0]?.id).toBe(runId);
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `checkpoint-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      });
      const uploads = server.requests.filter(request => request.direction === "upload");
      expect(uploads).toHaveLength(2);
      expect(uploads[0]!.operationId).not.toBe(uploads[1]!.operationId);
      expect(uploads[1]!.startedAtMs - uploads[0]!.startedAtMs).toBeGreaterThanOrEqual(900);
      expect(server.uploads.get(targetPath)?.length).toBeGreaterThan(0);
      expect(readFileSync(join(targetPath, "file.txt"), "utf8")).toBe("source\n");
      expect(logs.join("")).toContain("signed transfer retry outcome: attempt=1/7 status=503 wait=1000ms outcome=retry");
    } finally { await server.close(); }
  }, 20_000);

  it("a signed upload that succeeds first time is unchanged and records no retry", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer();
    try {
      const root = join(runtimeRoot, `first-time-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      });
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs.join("")).not.toContain("signed transfer retry outcome");
      expect(readFileSync(join(targetPath, "nested", "leaf.txt"), "utf8")).toBe("leaf\n");
    } finally { await server.close(); }
  }, 20_000);

  it("restores a checkpoint directory through the real worker signed download", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer();
    try {
      const root = join(runtimeRoot, `restore-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "backup");
      const remoteSourcePath = await seedDownload({
        baseUrl: server.baseUrl, root, sourcePath, kind: "directory",
      });
      const targetPath = join(root, "restored", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "in" });
      const logs: string[] = [];
      await stageRemoteRunnerDirectory({
        target: remoteTarget(root, transport.runner), runner: transport.runner, sourcePath: remoteSourcePath,
        targetPath, mode: 0o700, onLog: (_stream, chunk) => { logs.push(chunk); },
      });
      expect(server.requests.filter(request => request.direction === "download")).toHaveLength(1);
      expect(readFileSync(join(targetPath, "nested", "leaf.txt"), "utf8")).toBe("leaf\n");
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("stages a launch file through the real worker signed download", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer();
    try {
      const root = join(runtimeRoot, `staging-${randomUUID()}`);
      const sourcePath = join(root, "launch-context.json");
      mkdirSync(root, { recursive: true });
      writeFileSync(sourcePath, "{\"ok\":true}\n");
      const remoteSourcePath = await seedDownload({
        baseUrl: server.baseUrl, root, sourcePath, kind: "file",
      });
      const targetPath = join(root, "remote", "launch-context.json");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "in" });
      const logs: string[] = [];
      await stageRemoteRunnerFile({
        target: remoteTarget(root, transport.runner), runner: transport.runner, sourcePath: remoteSourcePath,
        targetPath, mode: 0o600, onLog: (_stream, chunk) => { logs.push(chunk); },
      });
      expect(server.requests.filter(request => request.direction === "download")).toHaveLength(1);
      expect(readFileSync(targetPath, "utf8")).toBe("{\"ok\":true}\n");
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("does not replay a 404 refusal that arrives without a status field", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 404, body: NO_STATUS_MARKER }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `no-status-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/Boat signed upload failed: provider refused without status: the transfer was refused/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("does not retry a 404 signed upload refusal and keeps the provider words", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 404, body: "not found" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `not-found-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/Boat signed upload failed: not found \(last status 404\): the transfer was refused/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("does not retry a 403 expired signed URL refusal", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 403, body: "signed URL expired" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `expired-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/Boat signed upload failed: signed URL expired \(last status 403\): the transfer was refused/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("does not retry a size or hash mismatch even when the refusal carries 503", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{
        status: 503, body: "sha256 mismatch",
        headers: { "x-transfer-failure-kind": "download_missing" },
      }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `mismatch-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/Boat signed upload failed: sha256 mismatch \(last status 503\): the transfer was refused/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs).toEqual([]);
    } finally { await server.close(); }
  }, 20_000);

  it("does not dispatch a retry after the startup deadline passes while the retry is logged and awaited", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `deadline-wait-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      const deadlineAtMs = Date.now() + 2_500;
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        deadlineAtMs,
        onLog: async (_stream, chunk) => {
          await new Promise(resolve => setTimeout(resolve, 1_600));
          logs.push(chunk);
        },
      })).rejects.toThrow(/last status 503/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs.join("")).toContain("outcome=retry");
    } finally { await server.close(); }
  }, 20_000);

  it("does not dispatch a retry when run authority is lost during the wait", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `authority-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      let leaseActive = true;
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        assertAuthority: () => { if (!leaseActive) throw new Error("native_session_lease_lost"); },
        onLog: async () => { leaseActive = false; },
      })).rejects.toThrow(/native_session_lease_lost/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
    } finally { await server.close(); }
  }, 20_000);

  it("aborts the retry wait and does not dispatch when the run is cancelled", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `cancel-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const controller = new AbortController();
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        signal: controller.signal,
        onLog: async () => { controller.abort(new Error("native_session_cancelled")); },
      })).rejects.toThrow(/native_session_cancelled/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
    } finally { await server.close(); }
  }, 20_000);

  it("does not dispatch a second RPC when the retry-log write rejects and no fallback record exists", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }, { status: 200 }],
    });
    try {
      const root = join(runtimeRoot, `evidence-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: async () => { throw new Error("log sink unavailable"); },
      })).rejects.toThrow(/signed transfer retry evidence unavailable/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
    } finally { await server.close(); }
  }, 20_000);

  it("fails at once when the operation deadline falls inside the next wait", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 503, body: "refused" }],
    });
    try {
      const root = join(runtimeRoot, `deadline-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        deadlineAtMs: Date.now() + 500,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/last status 503/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(1);
      expect(logs.join("")).toContain("status=503 wait=1000ms outcome=deadline");
    } finally { await server.close(); }
  }, 20_000);

  it("fails with the last status after every retry refuses the signed upload", async () => {
    const { runtimeRoot } = environment.current;
    const server = await startSignedServer({
      uploadResponses: [{ status: 502, body: "bad gateway" }],
    });
    try {
      const root = join(runtimeRoot, `exhausted-${randomUUID()}`);
      const sourcePath = existingDirectory(root, "source");
      const targetPath = join(root, "durable", "runner");
      const transport = workerRunner({ baseUrl: server.baseUrl, root, direction: "out" });
      const logs: string[] = [];
      await expect(syncRemoteRunnerDirectoryOut({
        runner: transport.runner, sourcePath, targetPath, mode: 0o700,
        onLog: (_stream, chunk) => { logs.push(chunk); },
      })).rejects.toThrow(/last status 502/);
      expect(server.requests.filter(request => request.direction === "upload")).toHaveLength(8);
      const retryLines = logs.join("").split("\n").filter(line => line.includes("outcome=retry"));
      expect(retryLines).toHaveLength(7);
      expect(retryLines.map(line => /wait=(\d+)ms/.exec(line)?.[1])).toEqual(
        ["1000", "2000", "4000", "8000", "16000", "30000", "30000"]);
      expect(logs.join("")).toContain("status=502 wait=0ms outcome=exhausted");
    } finally { await server.close(); }
  }, 120_000);
});
