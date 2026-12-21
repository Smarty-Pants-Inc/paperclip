import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { cp, mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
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
import { idleWorkSnapshot } from "./task-admission.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { useWorkspaceRecoveryFixture, db, run, seed, action } from "./__tests__/workspace-recovery-fixture.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();

type FakeSyncOperation = {
  operationId: string;
  files: { sourcePath: string; targetPath: string; kind: "file" | "directory" }[];
  postUploadCommands?: { command: string; cwd?: string; timeoutMs?: number }[];
};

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

function insertFakeProviderPlugin(pluginId: string, pluginKey: string) {
  return db.insert(plugins).values({
    id: pluginId,
    pluginKey,
    packageName: "@paperclipai/plugin-fake-stopped-box",
    version: "1.0.0",
    apiVersion: 1,
    categories: ["automation"],
    manifestJson: {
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
    },
    status: "ready",
    installOrder: 1,
    updatedAt: new Date(),
  } as never);
}

async function fakeProviderBoundary() {
  const pluginId = randomUUID();
  const pluginKey = `paperclip.fake-stopped-box-provider.${pluginId}`;
  await insertFakeProviderPlugin(pluginId, pluginKey);
  const box = {
    state: "stopped" as "stopped" | "running",
    resumeCalls: 0,
    stopCalls: 0,
    releaseCalls: 0,
    acquireCalls: 0,
    rejectStops: false,
  };
  const call = vi.fn(async (_pluginId: string, method: string, params: Record<string, unknown>) => {
    if (method === "environmentResumeLease") {
      box.resumeCalls += 1;
      box.state = "running";
      return { providerLeaseId: params.providerLeaseId, metadata: params.leaseMetadata ?? {} };
    }
    if (method === "environmentStopLease") {
      box.stopCalls += 1;
      if (box.rejectStops) throw new Error("provider stop unavailable");
      box.state = "stopped";
      return { providerLeaseId: params.providerLeaseId, state: "stopped", metadata: {} };
    }
    if (method === "environmentReleaseLease") {
      box.releaseCalls += 1;
      box.state = "stopped";
      return { providerLeaseId: params.providerLeaseId, metadata: {} };
    }
    if (method === "environmentInspectLease") {
      return { providerLeaseId: params.providerLeaseId, state: box.state };
    }
    if (method === "environmentAcquireLease") {
      box.acquireCalls += 1;
      box.state = "running";
      return { providerLeaseId: randomUUID(), metadata: { ...(params.config as object | undefined), remoteCwd: "/workspace" } };
    }
    if (method === "environmentExecute") {
      const env = Object.fromEntries(Object.entries((params.env as Record<string, unknown> | undefined) ?? {})
        .filter((entry): entry is [string, string] => typeof entry[1] === "string"));
      return await runProviderCommand(String(params.command), Array.isArray(params.args) ? params.args.map(String) : [], {
        cwd: typeof params.cwd === "string" ? params.cwd : "/",
        env,
        timeoutMs: typeof params.timeoutMs === "number" ? params.timeoutMs : undefined,
        stdin: typeof params.stdin === "string" ? params.stdin : undefined,
      });
    }
    if (method === "environmentSyncIn" || method === "environmentSyncOut") {
      const operations = (params.operations as FakeSyncOperation[] | undefined) ?? [];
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
    throw new Error(`Unexpected plugin method: ${method}`);
  });
  const worker = {
    isRunning: () => true,
    call,
    getWorker: () => ({
      supportedMethods: [
        "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease",
        "environmentStopLease", "environmentInspectLease", "environmentAcquireLease",
        "environmentExecute", "environmentSyncIn", "environmentSyncOut",
      ],
    }),
  } as unknown as PluginWorkerManager;
  return { pluginId, pluginKey, box, worker, call };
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

async function waitForBootRecoveryWork() {
  const deadline = Date.now() + 20_000;
  let quiet = 0;
  while (Date.now() < deadline) {
    if (idleWorkSnapshot().active === 0) {
      quiet += 1;
      if (quiet >= 5) return;
    } else {
      quiet = 0;
    }
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  throw new Error("Timed out waiting for boot recovery work");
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

  it("red: when the copy-back's re-stop fails, a later cleanup tick stops the box", async () => {
    const f = await preparedCopyBack();
    f.provider.box.rejectStops = true;
    await bootController(f.provider, f.runtime);

    expect(f.provider.box.resumeCalls).toBe(1);
    expect(f.provider.box.stopCalls).toBeGreaterThan(0);
    expect(f.provider.box.state).toBe("running");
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
      .toEqual({ resumeCalls: 1, state: "running" });
  }, 60_000);

  it("control: an open warm session keeps its retained box", async () => {
    const f = await seed("native", true, "keep_running");
    const provider = await fakeProviderBoundary();
    provider.box.state = "running";
    await bindFixtureToPlugin(f, provider);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.worker });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "retained", leasePolicy: "reuse_by_environment", releasedAt: null }).where(eq(environmentLeases.id, f.lease.id));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));

    await bootController(provider, runtime);

    expect({ resumeCalls: provider.box.resumeCalls, stopCalls: provider.box.stopCalls, state: provider.box.state })
      .toEqual({ resumeCalls: 0, stopCalls: 0, state: "running" });
  }, 90_000);
});
