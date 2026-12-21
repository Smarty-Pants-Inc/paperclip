import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { cp, mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { PassThrough } from "node:stream";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it } from "vitest";
import {
  createRequest, definePlugin, isJsonRpcResponse, isJsonRpcSuccessResponse, JsonRpcCallError,
  parseMessage, serializeMessage, startWorkerRpcHost,
  type PluginEnvironmentSyncResult, type PluginSyncOperation,
} from "@paperclipai/plugin-sdk";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import {
  environmentLeases, environments, heartbeatRuns, issueRecoveryActions, plugins,
} from "@paperclipai/db";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { environmentService } from "./environments.js";
import { heartbeatService } from "./heartbeat.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { readStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "./task-admission.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { useWorkspaceRecoveryFixture, db, run, seed, action } from "./__tests__/workspace-recovery-fixture.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();
const activeHarnesses: Array<() => void> = [];

function runProviderCommand(command: string, args: string[], options: { cwd?: string; env?: Record<string, string>; timeoutMs?: number; stdin?: string }) {
  return new Promise<{ exitCode: number | null; signal: string | null; timedOut: boolean; stdout: string; stderr: string }>(resolve => {
    const child = execFile(command, args, {
      cwd: options.cwd ?? "/",
      env: { ...process.env, ...options.env },
      timeout: options.timeoutMs ?? 30_000,
      maxBuffer: 16 * 1024 * 1024,
    }, (error, stdout, stderr) => resolve({
      exitCode: error ? (typeof error.code === "number" ? error.code : 1) : 0,
      signal: error?.signal ?? null,
      timedOut: error?.killed ?? false,
      stdout,
      stderr,
    }));
    child.stdin?.on("error", () => {});
    child.stdin?.end(options.stdin ?? "");
  });
}

function fakeProviderManifest(pluginKey: string): PaperclipPluginManifestV1 {
  return {
    id: pluginKey,
    apiVersion: 1,
    version: "1.0.0",
    displayName: "Fake Stopped Box Provider",
    description: "Fake box provider at the plugin boundary",
    author: "Paperclip",
    categories: ["automation"],
    capabilities: ["environment.drivers.register"],
    entrypoints: { worker: "dist/worker.js" },
    environmentDrivers: [{
      driverKey: "fake-plugin",
      kind: "sandbox_provider",
      displayName: "Fake Plugin",
      supportsReusableLeases: true,
      configSchema: { type: "object" },
    }],
  };
}

function insertFakeProviderPlugin(pluginId: string, pluginKey: string, manifest: PaperclipPluginManifestV1) {
  return db.insert(plugins).values({
    id: pluginId,
    pluginKey,
    packageName: "@paperclipai/plugin-fake-stopped-box",
    version: manifest.version,
    apiVersion: manifest.apiVersion,
    categories: manifest.categories,
    manifestJson: manifest,
    status: "ready",
    installOrder: 1,
    updatedAt: new Date(),
  } as never);
}

/** Real SDK JSON-RPC dispatch for a test provider plugin. */
function sdkWorkerHarness(plugin: ReturnType<typeof definePlugin>, manifest: PaperclipPluginManifestV1) {
  const stdin = new PassThrough(), stdout = new PassThrough();
  const host = startWorkerRpcHost({ plugin, stdin, stdout });
  const pending = new Map<number, { resolve: (value: any) => void; reject: (error: Error) => void }>();
  let nextId = 0, buffer = "";
  stdout.on("data", chunk => {
    buffer += String(chunk);
    let end: number;
    while ((end = buffer.indexOf("\n")) >= 0) {
      const message = parseMessage(buffer.slice(0, end));
      buffer = buffer.slice(end + 1);
      if (!isJsonRpcResponse(message)) continue;
      const waiter = pending.get(Number(message.id));
      pending.delete(Number(message.id));
      if (isJsonRpcSuccessResponse(message)) waiter?.resolve(message.result);
      else waiter?.reject(new JsonRpcCallError(message.error));
    }
  });
  const call = (method: string, params: unknown) => new Promise<any>((resolve, reject) => {
    const id = ++nextId;
    pending.set(id, { resolve, reject });
    stdin.write(serializeMessage(createRequest(method as never, params as never, id)));
  });
  return {
    call,
    initialize: async () => await call("initialize", {
      manifest, config: {}, instanceInfo: { instanceId: "fixture", hostVersion: "1.0.0" }, apiVersion: 1,
    }) as { supportedMethods: string[] },
    stop: () => { host.stop(); stdin.destroy(); stdout.destroy(); },
  };
}

async function runSyncOperations(operations: PluginSyncOperation[]): Promise<PluginEnvironmentSyncResult> {
  for (const operation of operations) {
    for (const file of operation.files) {
      await mkdir(path.dirname(file.targetPath), { recursive: true });
      await cp(file.sourcePath, file.targetPath, { recursive: true, dereference: false, force: true });
    }
    for (const postUpload of operation.postUploadCommands ?? []) {
      const result = await runProviderCommand("/bin/sh", ["-c", postUpload.command], {
        cwd: postUpload.cwd,
        timeoutMs: postUpload.timeoutMs,
      });
      if (result.timedOut || result.exitCode !== 0) {
        throw new Error(`fake provider post-upload command failed: ${result.stderr}`);
      }
    }
  }
  return { operations: operations.map(operation => ({
    operationId: operation.operationId,
    filesTransferred: operation.files.length,
    bytesTransferred: 0,
  })) };
}

async function fakeProviderBoundary() {
  const pluginId = randomUUID();
  const pluginKey = `paperclip.fake-stopped-box-provider.${pluginId}`;
  const manifest = fakeProviderManifest(pluginKey);
  await insertFakeProviderPlugin(pluginId, pluginKey, manifest);
  const box = {
    state: "stopped" as "active" | "stopped" | "destroyed" | "unknown",
    resumeCalls: 0,
    stopCalls: 0,
    releaseCalls: 0,
    acquireCalls: 0,
    rejectStops: false,
  };
  const plugin = definePlugin({
    async setup() {},
    async onEnvironmentResumeLease(params) {
      box.resumeCalls += 1;
      box.state = "active";
      return { providerLeaseId: params.providerLeaseId, metadata: params.leaseMetadata ?? {} };
    },
    async onEnvironmentStopLease(params) {
      box.stopCalls += 1;
      if (box.rejectStops) throw new Error("provider stop unavailable");
      if (!params.providerLeaseId) throw new Error("provider stop requires the exact allocation");
      box.state = "stopped";
      return { providerLeaseId: params.providerLeaseId, state: "stopped" };
    },
    async onEnvironmentReleaseLease(params) {
      box.releaseCalls += 1;
      if (!params.providerLeaseId) return;
      box.state = "stopped";
      return { providerLeaseId: params.providerLeaseId, state: "stopped" };
    },
    async onEnvironmentDestroyLease(params) {
      if (!params.providerLeaseId) return;
      box.state = "destroyed";
      return { providerLeaseId: params.providerLeaseId, state: "destroyed" };
    },
    async onEnvironmentInspectLease(params) {
      return { providerLeaseId: params.providerLeaseId, state: box.state };
    },
    async onEnvironmentAcquireLease(params) {
      box.acquireCalls += 1;
      box.state = "active";
      return { providerLeaseId: randomUUID(), metadata: { ...params.config, remoteCwd: "/workspace" } };
    },
    async onEnvironmentExecute(params) {
      return await runProviderCommand(params.command, params.args ?? [], {
        cwd: params.cwd ?? "/",
        env: params.env ?? {},
        timeoutMs: params.timeoutMs,
        stdin: params.stdin,
      });
    },
    async onEnvironmentSyncIn(params) { return await runSyncOperations(params.operations); },
    async onEnvironmentSyncOut(params) { return await runSyncOperations(params.operations); },
  });
  const harness = sdkWorkerHarness(plugin, manifest);
  const { supportedMethods } = await harness.initialize();
  activeHarnesses.push(harness.stop);
  const worker = {
    isRunning: (id: string) => id === pluginId,
    getWorker: (id: string) => id === pluginId ? { pluginId, status: "running", supportedMethods } : undefined,
    call: (_pluginId: string, method: string, params: unknown) => harness.call(method, params),
  } as unknown as PluginWorkerManager;
  return { pluginId, pluginKey, box, worker };
}

async function bindFixtureToPlugin(
  f: Awaited<ReturnType<typeof seed>>,
  provider: { pluginId: string; pluginKey: string },
) {
  const providerConfig = { provider: "fake-plugin", image: "fake:test", timeoutMs: 1234, reuseLease: false };
  await db.update(environments).set({ driver: "sandbox", config: providerConfig }).where(eq(environments.id, f.lease.environmentId!));
  const [current] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
  const providerName = "fake-plugin";
  // Bind the seed's recorded stop receipt to the provider the fixture now uses,
  // so the box starts as a confirmed-stopped retired allocation.
  const remoteExecutionTermination = remoteTerminationReceipt(
    { ...current!, provider: providerName },
    { providerLeaseId: current!.providerLeaseId, state: "stopped" },
  );
  await db.update(environmentLeases).set({
    provider: providerName,
    metadata: {
      ...current!.metadata,
      pluginId: provider.pluginId,
      pluginKey: provider.pluginKey,
      sandboxProviderPlugin: true,
      driver: "sandbox",
      ...providerConfig,
      remoteExecutionTermination,
    },
  }).where(eq(environmentLeases.id, f.lease.id));
  return { ...((await environmentService(db).getById(f.lease.environmentId!))!) };
}

const leaseOf = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;

function waitForBootRecoveryWork() {
  if (idleWorkSnapshot().active === 0) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    let unsubscribe = () => {};
    const timer = setTimeout(() => {
      unsubscribe();
      reject(new Error("Timed out waiting for boot recovery work"));
    }, 20_000);
    const finish = () => {
      clearTimeout(timer);
      unsubscribe();
      resolve();
    };
    unsubscribe = subscribeIdleWorkSettled(() => { if (idleWorkSnapshot().active === 0) finish(); });
    if (idleWorkSnapshot().active === 0) finish();
  });
}

async function bootController(
  provider: { worker: PluginWorkerManager },
  runtime: ReturnType<typeof environmentRuntimeService>,
) {
  const service = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: provider.worker });
  await service.recoverNativeRunsAfterRestart(new Date());
  await waitForBootRecoveryWork();
}

async function preparedCopyBack() {
  const f = await seed("native", true, "keep_running");
  const provider = await fakeProviderBoundary();
  await bindFixtureToPlugin(f, provider);
  const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.worker });
  await adoptSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId });
  return { ...f, provider, runtime };
}

describe("a stopped worker box after its run finished", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(() => { for (const stop of activeHarnesses.splice(0)) stop(); });

  it("control: the designed copy-back reopens the stopped box once and ends stopped", async () => {
    const f = await preparedCopyBack();
    await bootController(f.provider, f.runtime);

    expect({
      resumeCalls: f.provider.box.resumeCalls,
      stopCalls: f.provider.box.stopCalls,
      state: f.provider.box.state,
    }).toEqual({ resumeCalls: 1, stopCalls: 1, state: "stopped" });
    const lease = await leaseOf(f.lease.id);
    expect(lease.status).toBe("released");
    expect(lease.cleanupStatus).toBe("success");
    expect(lease.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    expect(await readFile(`${f.host}/saved.txt`, "utf8")).toBe("finished work\n");
    const updatedAction = await action(f.actionId);
    expect(readWorkspaceRecovery(updatedAction.evidence)?.status).toBe("recovered");
    expect(readSystemRecovery(updatedAction.evidence)?.state).toBe("complete");
    expect((await run(f.runId)).status).toBe("failed");
  }, 90_000);

  it("control: a second controller boot after a successful copy-back does not reopen the stopped box", async () => {
    const f = await preparedCopyBack();
    await bootController(f.provider, f.runtime);
    expect(f.provider.box).toMatchObject({ resumeCalls: 1, stopCalls: 1, state: "stopped" });

    await bootController(f.provider, f.runtime);

    expect({
      resumeCalls: f.provider.box.resumeCalls,
      stopCalls: f.provider.box.stopCalls,
      state: f.provider.box.state,
    }).toEqual({ resumeCalls: 1, stopCalls: 1, state: "stopped" });
    const lease = await leaseOf(f.lease.id);
    expect(lease.status).toBe("released");
    expect(lease.cleanupStatus).toBe("success");
    expect(await readFile(`${f.host}/saved.txt`, "utf8")).toBe("finished work\n");
  }, 90_000);

  it("red: when the copy-back's re-stop fails, the next eligible cleanup sweep stops the box (retry backoff set to 0 here)", async () => {
    // Production waits ENVIRONMENT_CLEANUP_RETRY_MS (5 minutes) between cleanup
    // attempts (environment-cleanup-state.ts). Pass backoffMs: 0 explicitly so
    // this sweep is the next eligible sweep.
    const f = await preparedCopyBack();
    f.provider.box.rejectStops = true;
    await bootController(f.provider, f.runtime);

    expect(f.provider.box.resumeCalls).toBe(1);
    expect(f.provider.box.stopCalls).toBeGreaterThan(0);
    expect(f.provider.box.state).toBe("active");
    const marked = await leaseOf(f.lease.id);
    expect(marked.status).toBe("pending_cleanup");
    expect(marked.cleanupStatus).toBe("failed");
    expect(readStopOnlyCleanup(marked)).not.toBeNull();

    f.provider.box.rejectStops = false;
    const service = heartbeatService(db, {
      environmentRuntime: f.runtime,
      pluginWorkerManager: f.provider.worker,
    });
    await service.sweepPendingCleanupLeases({ backoffMs: 0 });

    expect(f.provider.box.state).toBe("stopped");
    const stopped = await leaseOf(f.lease.id);
    expect(stopped.status).toBe("released");
    expect(stopped.cleanupStatus).toBe("success");
    expect(stopped.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    expect(readStopOnlyCleanup(stopped)).toBeNull();
    expect(f.provider.box.resumeCalls).toBe(1);
  }, 90_000);

  it("control: a finished run whose workspace was already saved whole is not reopened at boot", async () => {
    const f = await preparedCopyBack();
    await bootController(f.provider, f.runtime);
    expect(f.provider.box).toMatchObject({ resumeCalls: 1, stopCalls: 1, state: "stopped" });

    const saved = await run(f.runId);
    expect((saved.runnerProfileJson as { nativeWorkspaceSync?: { state?: string } } | null)
      ?.nativeWorkspaceSync?.state).toBe("finalized");
    // Drop the recovery evidence and hold: this finished run's workspace is
    // already saved whole and has no pending native export.
    await db.update(heartbeatRuns).set({
      resultJson: { conversationContinuation: saved.resultJson?.conversationContinuation },
    }).where(eq(heartbeatRuns.id, f.runId));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(readStopOnlyCleanup(await leaseOf(f.lease.id))).toBeNull();

    await bootController(f.provider, f.runtime);

    expect({
      resumeCalls: f.provider.box.resumeCalls,
      stopCalls: f.provider.box.stopCalls,
      state: f.provider.box.state,
    }).toEqual({ resumeCalls: 1, stopCalls: 1, state: "stopped" });
    const lease = await leaseOf(f.lease.id);
    expect(lease.status).toBe("released");
    expect(lease.cleanupStatus).toBe("success");
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, f.companyId))).toHaveLength(0);
  }, 90_000);

  it("control: a live run's box is re-attached as today", async () => {
    const f = await seed("native", true, "keep_running");
    const provider = await fakeProviderBoundary();
    const environment = await bindFixtureToPlugin(f, provider);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.worker });
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, errorCode: null }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null }).where(eq(environmentLeases.id, f.lease.id));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));

    await runtime.resumeRunLease({ environment, lease: lease as never });

    expect({ resumeCalls: provider.box.resumeCalls, state: provider.box.state })
      .toEqual({ resumeCalls: 1, state: "active" });
  }, 60_000);

  it("control: an open warm session keeps its retained box", async () => {
    const f = await seed("native", true, "keep_running");
    const provider = await fakeProviderBoundary();
    provider.box.state = "active";
    await bindFixtureToPlugin(f, provider);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.worker });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "retained", leasePolicy: "reuse_by_environment", releasedAt: null }).where(eq(environmentLeases.id, f.lease.id));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));

    await bootController(provider, runtime);

    expect({ resumeCalls: provider.box.resumeCalls, stopCalls: provider.box.stopCalls, state: provider.box.state })
      .toEqual({ resumeCalls: 0, stopCalls: 0, state: "active" });
  }, 90_000);
});
