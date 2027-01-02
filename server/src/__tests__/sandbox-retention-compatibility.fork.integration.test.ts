// An older server on the same database must understand retention even on a
// previously queued cleanup. Use the provider's record, not just lease status.
import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns,
  issues, nativeRunFinalizations, plugins, sandboxCreationOperations } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { nativeRestartFixture } from "./helpers/native-restart.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { environmentService } from "../services/environments.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { cleanupRemoteWorkspaceAllocation } from "../services/remote-workspace-lifecycle.js";
import { cleanUpReplacedSandboxes } from "../services/replaced-sandbox-cleanup.js";

const holds = ["home", "only copy", "lost"] as const;
type Hold = typeof holds[number] | "last copy" | "saving" | "expired" | "missing" | "none" | "invalid" | "wrong type";
const orphan = OWNABLE_KINDS.find(k => k.id === "environment_retained_orphan_sandbox")!;
const routes = ["task", "archived workspace", "remote allocation", "direct", "end of turn", "release", "expiry",
  "replaced", "new allocation", "same run retry", "expired claim", "ephemeral retry", "deleted environment", "plugin destroy", "plugin retry", "plugin release"] as const;

describe("sandbox retention across server versions", () => {
  const fixture = nativeRestartFixture();
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID(), driverKey = "fake-plugin";
  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Local boxes",
    description: "Local allocation receipt provider", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "stopped-box-copyback-provider.fork.mjs" },
    environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Local boxes", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { reuseLease: { type: "boolean" } } } }],
  };
  beforeAll(async () => {
    const { temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "local-boxes",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", manifest.entrypoints.worker!), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1, hostHandlers: {}, env: { STOPPED_BOX_PROVIDER_STATE_DIR: runtimeRoot },
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  async function setup(route: typeof routes[number], hold: Hold, previous = false) {
    const { temporary, companyId, agentId, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const heartbeat = heartbeatService(db, { environmentRuntime: runtime, pluginWorkerManager: manager });
    const issueId = randomUUID(), workspaceId = randomUUID(), runId = randomUUID(), session = randomUUID();
    const id = randomUUID(), providerLeaseId = randomUUID(), environmentId = randomUUID();
    const plugin = route.startsWith("plugin");
    const ephemeral = ["release", "ephemeral retry", "plugin retry", "plugin release"].includes(route);
    const pending = ["expired claim", "ephemeral retry", "deleted environment", "plugin retry", "same run retry"].includes(route);
    const provider = plugin ? `plugin:${manifest.id}:${driverKey}` : driverKey;
    const driver = plugin ? "plugin" : "sandbox";
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the ledger", status: "done", assigneeAgentId: agentId });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "isolated_workspace", name: "Ledger", status: "archived", providerType: "cloud_sandbox" });
    const [env] = await db.insert(environments).values({ id: environmentId, name: issueId, driver, status: "active",
      config: plugin ? { pluginKey: manifest.id, driverKey, driverConfig: {} } : { provider, reuseLease: !ephemeral } }).returning();
    const environment = env as unknown as Environment;
    const run = { companyId, agentId, issueId, nativeIssueId: issueId, invocationSource: "automation", runtimeMode: "native",
      status: "succeeded", startedAt: new Date(Date.now() - 5000), finishedAt: new Date(Date.now() - 3000) };
    const worked = previous ? randomUUID() : runId;
    await db.insert(heartbeatRuns).values({ ...run, id: worked, nativeSessionId: session });
    if (previous) await db.insert(heartbeatRuns).values({ ...run, id: runId, nativeSessionId: randomUUID() });
    const savedAt = new Date(Date.now() - 1000).toISOString();
    const retired = { runId: randomUUID(), replacementLeaseId: randomUUID(), recordedAt: savedAt, disposition: "retire" };
    const mark: Record<string, unknown> = {};
    if (hold === "only copy") mark.reusableSandboxKeptAfterReplacement = { ...retired, onlyCopy: true };
    if (hold === "last copy") mark.lastCopyOfLostConversation = true;
    if (hold === "lost") {
      const later = randomUUID();
      await db.insert(heartbeatRuns).values({ ...run, id: later, nativeSessionId: session, status: "failed",
        startedAt: new Date(), finishedAt: new Date() });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: later, phase: "terminal_failure",
        failureDetail: { savedConversationUnread: "lost" } });
    }
    const until = new Date(Date.now() + 30 * 86_400_000).toISOString();
    if (hold === "saving") mark.nativeHomeLeftOut = { saving: session, until };
    if (["home", "expired", "missing", "invalid", "wrong type"].includes(hold)) {
      mark.nativeHomeLeftOut = { session, paths: [{ path: "archive", again: false }], savedAt, since: savedAt,
        ...(hold === "missing" ? {} : { until: hold === "invalid" ? "2001-02-30T00:00:00.000Z"
          : hold === "wrong type" ? [until] : hold === "expired" ? savedAt : until }) };
    }
    const base = { companyId, environmentId, issueId, executionWorkspaceId: workspaceId, provider, providerLeaseId };
    const markedId = previous ? randomUUID() : id;
    if (previous) await db.insert(environmentLeases).values({ ...base, id: markedId, heartbeatRunId: worked,
      leasePolicy: "reuse_by_environment", status: "expired", metadata: mark, createdAt: new Date(Date.now() - 2000) });
    const metadata = { driver, pluginId, pluginKey: manifest.id, environmentId, agentId,
      ...(plugin ? { driverKey, pluginLeaseCleanupMethod: "destroy" } : { provider, sandboxProviderPlugin: true, reuseLease: !ephemeral }),
      nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: session,
        runnerInstanceId: randomUUID(), sessionScopeSha256: "a".repeat(64), manifestSha256: "sha256:" + "b".repeat(64),
        sourceProviderLeaseId: providerLeaseId, authorizedProviderLeaseId: providerLeaseId, completedAt: savedAt },
      ...(route === "expired claim" ? { pendingCleanupInFlight: true, pendingCleanupAttemptId: randomUUID(), pendingCleanupLeaseExpiresAtMs: 1 } : {}),
      ...(route === "replaced" ? { reusableSandboxKeptAfterReplacement: retired } : {}), ...(!previous ? mark : {}) };
    await db.insert(environmentLeases).values({ ...base, id, heartbeatRunId: runId, metadata,
      environmentId: route === "deleted environment" ? null : environmentId, leasePolicy: ephemeral ? "ephemeral" : "reuse_by_environment",
      status: pending ? "pending_cleanup" : ["task", "archived workspace", "remote allocation", "replaced", "new allocation"].includes(route) ? "retained" : "active",
      cleanupStatus: pending ? "failed" : null });
    if (route === "expiry") await db.insert(sandboxCreationOperations).values({ id: randomUUID(), companyId, environmentId,
      originalEnvironmentId: environmentId, provider, pluginId, driverKey, state: "leased", runId, leaseId: id,
      config: {}, metadata: {}, nextAttemptAt: new Date() });
    const file = join(runtimeRoot, providerLeaseId + ".json");
    await writeFile(file, JSON.stringify({ state: "active", destroyCalls: 0 }));
    const box = async () => JSON.parse(await readFile(file, "utf8"));
    const row = async (key = id) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, key)))[0]!;
    const lease = (await environmentService(db).getLeaseById(id))!;
    const sweep = () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    const cleanup = async () => {
      switch (route) {
        case "task": return runtime.destroyReusableSandboxLeases({ companyId, issueId });
        case "archived workspace": return runtime.destroyReusableSandboxLeases({ companyId, executionWorkspaceId: workspaceId });
        case "remote allocation": return runtime.destroyRemoteWorkspaceLease({ companyId, workspaceId, leaseId: id, environmentId, providerLeaseId });
        case "direct": case "plugin destroy": return runtime.destroyRunLease({ environment, lease });
        case "end of turn": return runtime.releaseRunLeases(runId, "released", undefined, "destroy");
        case "release": case "plugin release": return runtime.releaseRunLeases(runId);
        case "expiry": return runtime.getDriver("sandbox")!.releaseRunLease({ environment, lease, status: "expired" });
        case "replaced": await cleanUpReplacedSandboxes(db); break;
        case "same run retry": return runtime.settleRunPendingCleanup({ companyId, environment, heartbeatRunId: runId, leaseIds: [id] });
        case "new allocation": {
          await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
          await db.update(executionWorkspaces).set({ status: "active" }).where(eq(executionWorkspaces.id, workspaceId));
          const next = randomUUID();
          await db.insert(heartbeatRuns).values({ ...run, id: next, status: "running", finishedAt: null });
          const acquired = await runtime.acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: next, environment,
            adapterType: "paperclip_runner", persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } });
          expect(acquired.lease.providerLeaseId).not.toBe(providerLeaseId);
          expect(acquired.lease.status).toBe("active");
          return;
        }
      }
      return sweep();
    };
    return { db, runtime, environment, lease, row, box, cleanup, sweep, heartbeat, markedId, mark, id, runId, providerLeaseId, workspaceId };
  }

  it.each(routes.flatMap(route => holds.map(hold => ({ route, hold }))))("$route / $hold stops once and keeps the disk", async ({ route, hold }) => {
    // The current row of a retired box is not selected for ordinary task cleanup.
    // A successor row of the same allocation can still take every one of these paths.
    const t = await setup(route, hold, route !== "replaced");
    await t.cleanup();
    await t.sweep();
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    expect(await t.row()).toMatchObject({ status: "released", cleanupStatus: "success",
      metadata: { remoteExecutionTermination: { state: "stopped" }, sandboxStopAndRetainReceipt: { method: "environmentStopLease" } } });
    expect((await t.row(t.markedId)).metadata).toMatchObject(t.mark);
    expect((await t.sweep()).swept).toBe(0);
  });

  it.each(["last copy", "saving", "invalid", "wrong type"] as const)("keeps the %s mark", async hold => {
    const t = await setup("task", hold);
    await t.cleanup();
    await t.sweep();
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
  });

  it.each(["expired", "missing", "none"] as const)("normal removal: %s", async hold => {
    const t = await setup("task", hold);
    await t.cleanup();
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it.each(holds)("consented environment deletion discards %s", async hold => {
    const t = await setup("task", hold);
    await t.runtime.destroyReusableSandboxLeasesForEnvironment({ environmentId: t.environment.id, consentedBy: "operator" });
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it.each(holds)("without consent environment deletion cannot discard %s", async hold => {
    const t = await setup("task", hold);
    await t.runtime.destroyReusableSandboxLeasesForEnvironment({ environmentId: t.environment.id });
    await t.sweep();
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    expect((await t.row()).metadata).toMatchObject(t.mark);
  });

  it("an environment deletion retry has consent even on the recorded route", async () => {
    const t = await setup("ephemeral retry", "home");
    await t.heartbeat.sweepPendingCleanupLeases({ environmentRetry: { environmentId: t.environment.id, actorId: "operator" } });
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it("does not match a conversation from a different provider", async () => {
    const t = await setup("task", "lost", true);
    await t.db.update(environmentLeases).set({ provider: "different-provider" }).where(eq(environmentLeases.id, t.markedId));
    await t.cleanup();
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it("another company's home hold cannot pin this allocation", async () => {
    const t = await setup("task", "none");
    const [other] = await t.db.insert(companies).values({ name: "Other books", issuePrefix: "OBK" }).returning();
    await t.db.insert(environmentLeases).values({ companyId: other!.id, provider: t.lease.provider, providerLeaseId: t.providerLeaseId,
      leasePolicy: "reuse_by_environment", status: "expired",
      metadata: { nativeHomeLeftOut: { saving: randomUUID(), until: new Date(Date.now() + 86_400_000).toISOString() } } });
    await t.cleanup();
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it.each(holds)("an explicit discard still removes %s", async hold => {
    const t = await setup("direct", hold, true);
    await t.runtime.destroyRunLease({ environment: t.environment, lease: t.lease, operatorDiscard: true });
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it.each(holds)("a saved remote workspace can finish closing after the %s stop", async hold => {
    const t = await setup("remote allocation", hold, true);
    const { db, workspaceId, providerLeaseId, runId } = t;
    const companyId = t.lease.companyId, snapshotId = randomUUID();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: randomUUID(), sourceRunId: runId, generation: 1, epoch: 1, status: "committed" });
    const [workspace] = await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: {
      schema: "paperclip.remote-workspace.v1", epoch: 1, source: { kind: "empty" }, snapshotId, dirty: false, writerRunId: null,
      location: { environmentId: t.environment.id, providerLeaseId, leaseId: t.id, remoteCwd: "/workspace" },
    } } }).where(eq(executionWorkspaces.id, workspaceId)).returning();
    const close = () => cleanupRemoteWorkspaceAllocation({ db, workspace: workspace!, destroyLease: t.runtime.destroyRemoteWorkspaceLease });
    await expect(close()).rejects.toThrow("remote_workspace_cleanup_unconfirmed");
    await t.sweep();
    await expect(close()).resolves.toMatchObject({ cleaned: true });
    const [closed] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    expect(closed!.metadata?.remoteWorkspace).toMatchObject({ snapshotId, location: null });
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    expect((await t.row(t.markedId)).metadata).toMatchObject(t.mark);
  });

  it("one bad date cannot prevent a different orphan from going after its deadline", async () => {
    const invalid = await setup("task", "invalid");
    const due = await setup("task", "home");
    await invalid.cleanup();
    await due.cleanup();
    await due.sweep();
    const list = async () => (await orphan.listInProgress!(due.db, 500, 0)).records;
    expect((await list()).some(r => r.recordId === invalid.id || r.recordId === due.id)).toBe(false);
    await due.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{nativeHomeLeftOut,until}', to_jsonb(${new Date(0).toISOString()}::text))` }).where(eq(environmentLeases.id, due.id));
    const records = await list();
    expect(records.some(r => r.recordId === invalid.id)).toBe(false);
    const candidate = records.find(r => r.recordId === due.id);
    expect(candidate).toBeDefined();
    await orphan.settle!(due.db, candidate!, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } });
    await due.sweep();
    expect(await invalid.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    expect(await due.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it.each(["already stopped", "already queued"])("returns to a home at expiry when it was %s", async state => {
    const t = await setup(state === "already stopped" ? "direct" : "ephemeral retry", "home");
    const where = eq(environmentLeases.id, t.id);
    const receipt = remoteTerminationReceipt(t.lease, { providerLeaseId: t.providerLeaseId, state: "stopped" });
    if (state === "already stopped") {
      await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
        metadata: { ...t.lease.metadata, remoteExecutionTermination: receipt } }).where(where);
      await t.runtime.destroyReusableSandboxLeases({ companyId: t.lease.companyId, issueId: t.lease.issueId! });
    } else {
      await t.db.update(environmentLeases).set({ metadata: { ...t.lease.metadata,
        workspaceRecoveryCleanup: { runId: t.runId, stopReceipt: receipt, reason: "retained_orphan_sandbox_released" } } }).where(where);
      await t.cleanup();
      await t.sweep();
    }
    expect((await t.row()).status).toBe("released");
    expect((await t.sweep()).swept).toBe(0);
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{nativeHomeLeftOut,until}', to_jsonb(${new Date(0).toISOString()}::text))` }).where(where);
    expect((await orphan.listInProgress!(t.db, 500, 0)).records.some(r => r.recordId === t.id)).toBe(true);
  });

  it("does not hold an allocation its provider saw destroyed on another row", async () => {
    const t = await setup("task", "home", true);
    const prior = await t.row(t.markedId);
    await t.db.update(environmentLeases).set({ metadata: { ...prior.metadata, remoteExecutionTermination:
      remoteTerminationReceipt(prior, { providerLeaseId: t.providerLeaseId, state: "destroyed" }) } }).where(eq(environmentLeases.id, prior.id));
    await t.cleanup();
    expect((await t.row()).status).toBe("expired");
    expect((await t.sweep()).swept).toBe(0);
  });

  it("does not count a failed read as work done in the sandbox", async () => {
    const t = await setup("task", "lost");
    await t.db.insert(nativeRunFinalizations).values({ companyId: t.lease.companyId, issueId: t.lease.issueId!,
      runId: t.runId, phase: "terminal_failure", failureDetail: { savedConversationUnread: "gone" } });
    await t.cleanup();
    expect(await t.box()).toEqual({ state: "destroyed", destroyCalls: 1 });
  });

  it("a metadata refresh does not erase a hold the old server cannot write", async () => {
    const t = await setup("task", "home");
    const refreshed = { ...t.lease.metadata };
    delete refreshed.nativeHomeLeftOut;
    await environmentService(t.db).updateLeaseMetadata(t.id, refreshed);
    expect((await t.row()).metadata).toMatchObject(t.mark);
    await t.cleanup();
    await t.sweep();
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
  });

  it("retries a refused stop, not the expired destroy", async () => {
    const t = await setup("expired claim", "home");
    const controls = join(fixture.current.runtimeRoot, "control.json");
    await writeFile(controls, JSON.stringify({ rejectStops: true }));
    try {
      await t.cleanup();
      await t.sweep();
      expect(await t.box()).toEqual({ state: "active", destroyCalls: 0 });
      expect(await t.row()).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: {},
        pendingCleanupRetryAttempts: 1, pendingCleanupInFlight: false } });
    } finally { await writeFile(controls, "{}"); }
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` })
      .where(eq(environmentLeases.id, t.id));
    await t.sweep();
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    expect((await t.sweep()).swept).toBe(0);
  });

  it.each(holds)("keeps %s out of orphan listing and rechecks under lock", async hold => {
    const t = await setup("ephemeral retry", hold, true);
    const where = eq(environmentLeases.id, t.id);
    const [target] = await t.db.update(environmentLeases).set({ status: "active" }).where(where).returning();
    await t.runtime.releaseRunLeases(t.runId, "released", undefined, "stop_and_retain");
    expect(await t.box()).toEqual({ state: "stopped", destroyCalls: 0 });
    const list = async () => (await orphan.listInProgress!(t.db, 500, 0)).records.find(r => r.recordId === t.id);
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"orphanedRunLeaseRecovery":{}}'::jsonb` }).where(where);
    const peer = eq(environmentLeases.id, t.markedId);
    const [prior] = await t.db.select().from(environmentLeases).where(peer);
    await t.db.update(environmentLeases).set({ metadata: {}, heartbeatRunId: target!.heartbeatRunId }).where(peer);
    const candidate = await list();
    expect(candidate).toBeDefined();
    await t.db.update(environmentLeases).set({ metadata: prior!.metadata, heartbeatRunId: prior!.heartbeatRunId }).where(peer);
    expect(await orphan.settle!(t.db, candidate!, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } }))
      .toMatchObject({ settled: false });
    expect(await list()).toBeUndefined();
  });
});
