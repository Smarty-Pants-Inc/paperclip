import { randomUUID } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it } from "vitest";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import {
  environmentLeases, environments, heartbeatRuns, issueRecoveryActions, plugins,
} from "@paperclipai/db";
import { createPluginWorkerManager, type PluginWorkerManager } from "./plugin-worker-manager.js";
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
const activeHarnesses: Array<() => Promise<void>> = [];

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
    entrypoints: { worker: "stopped-box-copyback-provider.fork.mjs" },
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

type BoxState = {
  state: "active" | "stopped" | "destroyed" | "unknown";
  resumeCalls: number;
  stopCalls: number;
  releaseCalls: number;
  acquireCalls: number;
};

function defaultBoxState(): BoxState {
  return { state: "stopped", resumeCalls: 0, stopCalls: 0, releaseCalls: 0, acquireCalls: 0 };
}

function boxControl(stateDir: string) {
  const statePath = path.join(stateDir, "state.json");
  const controlPath = path.join(stateDir, "control.json");
  const readState = (): BoxState => {
    try {
      return { ...defaultBoxState(), ...JSON.parse(readFileSync(statePath, "utf8")) as Partial<BoxState> };
    } catch {
      return defaultBoxState();
    }
  };
  const writeState = (state: BoxState) => writeFileSync(statePath, JSON.stringify(state));
  return {
    get state() { return readState().state; },
    set state(value: BoxState["state"]) { writeState({ ...readState(), state: value }); },
    get resumeCalls() { return readState().resumeCalls; },
    get stopCalls() { return readState().stopCalls; },
    get rejectStops() {
      try { return (JSON.parse(readFileSync(controlPath, "utf8")) as { rejectStops?: boolean }).rejectStops === true; }
      catch { return false; }
    },
    set rejectStops(value: boolean) { writeFileSync(controlPath, JSON.stringify({ rejectStops: value })); },
  };
}

async function fakeProviderBoundary() {
  const pluginId = randomUUID();
  const pluginKey = `paperclip.fake-stopped-box-provider.${pluginId}`;
  const manifest = fakeProviderManifest(pluginKey);
  await insertFakeProviderPlugin(pluginId, pluginKey, manifest);
  const stateDir = await mkdtemp(path.join(tmpdir(), "stopped-box-provider-"));
  const manager = createPluginWorkerManager();
  await manager.startWorker(pluginId, {
    entrypointPath: path.join(import.meta.dirname, "..", "__tests__", "fixtures", "stopped-box-copyback-provider.fork.mjs"),
    manifest,
    config: {},
    execArgv: ["--import", import.meta.resolve("tsx")],
    instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
    apiVersion: 1,
    hostHandlers: {},
    env: { STOPPED_BOX_PROVIDER_STATE_DIR: stateDir },
  });
  activeHarnesses.push(async () => {
    await manager.stopAll();
    await rm(stateDir, { recursive: true, force: true });
  });
  return { pluginId, pluginKey, box: boxControl(stateDir), manager };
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
  provider: { manager: PluginWorkerManager },
  runtime: ReturnType<typeof environmentRuntimeService>,
) {
  const service = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: provider.manager });
  await service.recoverNativeRunsAfterRestart(new Date());
  await waitForBootRecoveryWork();
}

async function preparedCopyBack() {
  const f = await seed("native", true, "keep_running");
  const provider = await fakeProviderBoundary();
  await bindFixtureToPlugin(f, provider);
  const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.manager });
  await adoptSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId });
  return { ...f, provider, runtime };
}

describe("a stopped worker box after its run finished", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(async () => { for (const stop of activeHarnesses.splice(0)) await stop(); });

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
      pluginWorkerManager: f.provider.manager,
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
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.manager });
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
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: provider.manager });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "retained", leasePolicy: "reuse_by_environment", releasedAt: null }).where(eq(environmentLeases.id, f.lease.id));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));

    await bootController(provider, runtime);

    expect({ resumeCalls: provider.box.resumeCalls, stopCalls: provider.box.stopCalls, state: provider.box.state })
      .toEqual({ resumeCalls: 0, stopCalls: 0, state: "active" });
  }, 90_000);
});
