import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, piCustodyDebts, plugins, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../services/recovery/ownership-invariant-report.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { readRemoteRunnerState } from "../services/native-runtime/native-session-executor.js";
import { environmentService } from "../services/environments.js";
import { assertPiCommandOwner, checkPiCustody, lockPiBox, pendingPiEpoch, reservePiResume, settlePiResumeFailure, waitForPiCustody, waivePiCustody } from "../services/pi-custody-debts.js";
import { sweepPiCustody } from "../services/pi-custody-worker.js";
import { prepareSupersededWarmSandboxStop } from "../services/sandbox-stop-and-retain.js";
import { stopWarmSandboxesPastWindow } from "../services/warm-sandbox-expiry.js";
import { pluginIdleManifestGeneration } from "../services/plugin-idle-catalog.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";

const support = await getEmbeddedPostgresTestSupport();
const pluginId = randomUUID(), pluginKey = "fixture.boat";
function declaration(live: boolean) {
  return { id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "Boat", author: "Fixture", description: "Boat lifecycle",
    categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" },
    environmentDrivers: [{ driverKey: "boat", kind: "sandbox_provider", displayName: "Boat", sandboxCapabilities: { reusableLeases: true },
      configSchema: { type: "object", ...(live ? { "x-paperclip-require-live": true } : {}) } }] } as const;
}

describe.skipIf(!support.supported)("Pi custody across real lease acquisition", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("pi-custody-handoff-");
    db = createDb(temporary.connectionString);
    await db.insert(plugins).values({ id: pluginId, pluginKey, version: "1.0.0", packageName: "@fixture/boat", apiVersion: 1,
      categories: ["automation"], manifestJson: declaration(true) as never, status: "ready", installOrder: 1 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await temporary?.cleanup(); });

  async function retained(scenario: string) {
    const companyId = randomUUID(), environmentId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const runId = randomUUID(), successor = randomUUID(), box = `bx_${runId.slice(0, 8)}`;
    await db.update(plugins).set({ manifestJson: declaration(scenario !== "old declaration") as never }).where(eq(plugins.id, pluginId));
    await db.insert(companies).values({ id: companyId, name: "Custody", issuePrefix: `P${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", status: "active", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ companyId, id: issueId, title: "Continue", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(environments).values({ id: environmentId, name: `Boat ${box}`, status: "active", driver: "sandbox",
      config: { provider: "boat", reuseLease: true, "x-paperclip-require-live": true } });
    await db.insert(heartbeatRuns).values([runId, successor].map(id => ({ id, companyId, issueId, agentId, status: "running",
      runtimeMode: "native", driverKind: "pi_rpc", nativeSessionId: randomUUID() })));
    const environment = (await environmentService(db).getById(environmentId))!;
    const calls: string[] = [], resume: unknown[] = [], reads: string[] = [], renewalSent: boolean[] = [], stopDebts: unknown[] = [];
    const stoppedBoxes: string[] = [];
    let duringResume: (() => Promise<void>) | undefined;
    const debt = async () => (await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId),
      eq(piCustodyDebts.providerLeaseId, box))))[0];
    const loaded = pluginIdleManifestGeneration(declaration(scenario !== "old worker" && scenario !== "old declaration") as never);
    // Recorded boundary as in environment-runtime.test.ts. Real release, candidate selection, worker capability gate,
    // resume, handoff, debt and admission. The provider-side no-POST invariant runs through the provider's real SDK.
    const runtimeFor = (connection: typeof db) => environmentRuntimeService(connection, { pluginWorkerManager: {
      isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentStopLease", "environmentDestroyLease"] }),
      loadedManifestGeneration: () => loaded,
      call: async (_id: string, method: string, params: { requireLive?: boolean; companyId?: string; providerLeaseId?: string; lease?: { metadata?: { reusableLeasePredecessor?: { successorRunId: string }; runLeaseRenewal?: unknown } } }) => {
        // The instance cleanup pass also sees pending rows of earlier fixture companies.
        if (params.companyId && params.companyId !== companyId) throw new Error("unrelated fixture company");
        calls.push(method);
        if (method === "environmentExecute") {
          reads.push(params.lease?.metadata?.reusableLeasePredecessor?.successorRunId ?? runId);
          renewalSent.push(params.lease?.metadata?.runLeaseRenewal !== undefined);
          return { stdout: Buffer.from('{"lifecycle":"suspended"}').toString("base64"), stderr: "", exitCode: 0, timedOut: false };
        }
        if (method === "environmentAcquireLease") return { providerLeaseId: calls.filter(c => c === method).length === 1 ? box : `bx_${successor.slice(0, 8)}`,
          metadata: { remoteCwd: "/home/user/paperclip-workspace" } };
        if (method === "environmentStopLease") {
          stoppedBoxes.push(params.providerLeaseId!);
          stopDebts.push((await debt())?.epoch);
          if (scenario === "stop refused" && params.providerLeaseId === box) throw new Error("Boat refused the stop");
          return { providerLeaseId: params.providerLeaseId, state: "stopped", stopOperationId: `stop_${params.providerLeaseId}`, dispatchedAt: new Date().toISOString() };
        }
        if (method === "environmentDestroyLease") return { providerLeaseId: box, state: "destroyed" };
        if (method !== "environmentResumeLease") throw new Error(`unexpected method ${method}`);
        resume.push({ requireLive: params.requireLive, held: (await debt())?.status });
        await duringResume?.();
        if (scenario === "lost reply then pause" && resume.length === 1) throw new Error("socket hang up");
        if (scenario === "pause" || scenario === "lost reply then pause") throw new JsonRpcCallError({ code: -32000, message: "resume refused",
          data: { schema: "paperclip/environment-resume-error/v1", diagnostic: { httpStatus: 429,
            unavailableUntil: new Date(Date.now() + 120_000).toISOString() } } });
        if (scenario === "read failure" || scenario === "uncertain") throw new Error("provider state unavailable");
        if (params.requireLive && params.providerLeaseId === box && scenario !== "running") return { providerLeaseId: null, metadata: { resumeRefusal: "box_not_live" } };
        return { providerLeaseId: params.providerLeaseId, metadata: { remoteCwd: "/home/user/paperclip-workspace", resumedFromState: scenario,
          runLeaseRenewal: { runId: (params as { runId?: string }).runId } } };
      },
    } as unknown as PluginWorkerManager });
    const runtime = runtimeFor(db);
    const replacement = scenario === "replace", workspaceId = randomUUID(), snapshotId = randomUUID();
    if (replacement) {
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
        strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
        metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, dirty: false, source: { kind: "empty" },
          snapshotId, writerRunId: null, location: null } } });
      const [op] = await db.insert(workspaceOperations).values({ companyId, issueId, executionWorkspaceId: workspaceId,
        heartbeatRunId: runId, phase: "remote_workspace_snapshot", status: "succeeded" }).returning();
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: op!.id, sourceRunId: runId, generation: 1, epoch: 1, status: "committed", objectKey: `workspace/${snapshotId}`,
        sha256: "a".repeat(64), byteSize: 2048, key: { kind: "fixture" }, manifestDigest: "b".repeat(64) });
    }
    const acquire = (heartbeatRunId: string | null, service = runtime) => service.acquireRunLease({ companyId, issueId, agentId, environment,
      heartbeatRunId, adapterType: replacement ? null : "paperclip_runner",
      persistedExecutionWorkspace: replacement ? { id: workspaceId, mode: "isolated_workspace" } : null });
    const runless = scenario === "probe";
    const { lease } = await acquire(runless ? null : runId);
    expect(lease.leasePolicy).toBe(runless ? "ephemeral" : "reuse_by_environment");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    if (!runless && !scenario.startsWith("stop ")) await environmentService(db).releaseLease(lease.id, "retained", { cleanupStatus: "success" });
    if (replacement) await db.update(environmentLeases).set({ metadata: { ...lease.metadata,
      replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1", runId, predecessorRunId: runId, recordedAt: new Date().toISOString() } } })
      .where(eq(environmentLeases.id, lease.id));
    return { calls, resume, reads, renewalSent, runtime, environment, acquire, agentId, issueId, runId, debt, stopDebts,
      onResume: (callback: () => Promise<void>) => { duringResume = callback; }, stoppedBoxes,
      next: (connection?: typeof db) => acquire(successor, connection && runtimeFor(connection)), lease, successor, box, companyId };
  }

  it.each(["done", "reopened", "export pending"])("never-OK: a terminal destroy during a lost cold reply follows only the same owner (%s)", async scenario => {
    const f = await retained("uncertain"), { companyId, issueId } = f;
    // The retained predecessor owns a confirmed stop. Simulate clearance of that exact generation, then a cold start.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success", metadata: {
      ...f.lease.metadata, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId, runId: f.runId,
        leaseId: f.lease.id, provider: "boat", providerLeaseId: f.box, state: "stopped", confirmedAt: new Date().toISOString() },
    } }).where(eq(environmentLeases.id, f.lease.id));
    const epoch = randomUUID();
    await db.insert(piCustodyDebts).values({ companyId, provider: "boat", providerLeaseId: f.box, leaseId: f.lease.id, epoch,
      status: "covered", dueAt: null, evidence: { covered: true, runIds: [f.runId], pin: { snapshotId: randomUUID() } } });
    f.onResume(async () => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
      await f.runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_done" });
      expect((await f.debt())?.evidence.terminalDestroy).toMatchObject({ issueId, runId: f.runId });
    });
    const waiting = await f.next().catch(pendingPiEpoch);
    const [next] = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId), eq(piCustodyDebts.status, "open")));
    expect(waiting).toBe(next!.epoch);
    expect(next!.epoch).not.toBe(epoch);
    expect(next!.evidence.pin).toBeUndefined();
    expect(next!.evidence.terminalDestroy).toMatchObject({ issueId, runId: f.runId });
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
    await heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(f.stoppedBoxes).toEqual([f.box]);
    expect(f.calls).not.toContain("environmentDestroyLease");
    if (scenario === "reopened") await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    if (scenario === "export pending") await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceSync: {
      schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64),
      finalHostSha256: null, workspaceId: randomUUID(), leaseId: f.lease.id, providerLeaseId: f.box, remoteCwd: "/workspace",
      resourceDisposition: "destroy" } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(piCustodyDebts).set({ status: "covered", dueAt: null }).where(eq(piCustodyDebts.epoch, next!.epoch));
    for (let i = 0; i < 2; i++) {
      await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
      await heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    expect(f.calls.filter(c => c === "environmentDestroyLease")).toHaveLength(scenario === "done" ? 1 : 0);
  });

  it.each(["terminal", "reopened", "handed off", "expiry first"])("never-OK: a warm reservation is not a handoff until committed (%s)", async scenario => {
    const f = await retained("running"), { companyId, issueId, lease, runId, box } = f;
    const reservation = await reservePiResume(db, lease);
    expect(reservation?.requireLive).toBe(true);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
    await f.runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_done" });
    expect((await f.debt())?.evidence.terminalDestroy).toMatchObject({ issueId, runId });
    if (scenario !== "expiry first") {
      await db.update(piCustodyDebts).set({ dueAt: new Date() }).where(eq(piCustodyDebts.epoch, reservation!.epoch));
      await sweepPiCustody(db, async () => ({ state: "active", providerLeaseId: box }));
      expect((await f.debt())?.evidence.consumed).toBe(true);
    }
    let current = lease;
    if (scenario === "handed off") current = (await f.next()).lease;
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
    if (scenario === "handed off") await environmentService(db).releaseLease(current.id, "retained", { cleanupStatus: "success" });
    if (scenario === "reopened") await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    await db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 48 * 3600_000) }).where(eq(environmentLeases.id, current.id));
    await stopWarmSandboxesPastWindow(db);
    const recover = async () => {
      await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
      await heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    };
    await recover();
    const [fresh] = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId), eq(piCustodyDebts.status, "open")));
    expect(fresh?.leaseId).toBe(current.id);
    if (scenario === "expiry first") {
      // A real stop won before the live check was due. Even a late non-dispatch callback cannot undo it.
      expect(fresh).toMatchObject({ epoch: reservation!.epoch, status: "open", evidence: {
        stopOperationId: `stop_${box}`, dispatchedAt: expect.any(String), terminalDestroy: { issueId, runId } } });
      expect(fresh!.evidence).not.toHaveProperty("reservation");
      expect(fresh!.evidence).not.toHaveProperty("provisional");
      await settlePiResumeFailure(db, lease.id, reservation!, true);
      expect(await f.debt()).toMatchObject({ status: "open", evidence: { stopOperationId: `stop_${box}` } });
    } else expect(fresh!.epoch).not.toBe(reservation!.epoch);
    expect(f.stoppedBoxes).toEqual([box]);
    expect(f.calls).not.toContain("environmentDestroyLease");
    await db.update(piCustodyDebts).set({ status: "covered", dueAt: null }).where(eq(piCustodyDebts.epoch, fresh!.epoch));
    await recover(); await recover();
    expect(f.calls.filter(c => c === "environmentDestroyLease")).toHaveLength(scenario === "terminal" || scenario === "expiry first" ? 1 : 0);
  });

  it.each(["expiry deadline stop", "expiry stop deadline", "deadline expiry stop", "deadline stop expiry",
    "stop expiry deadline", "stop deadline expiry"])("never-OK: a cancelled handoff stays live-only across %s", async order => {
    const f = await retained("archived"), { companyId, issueId, lease, box, runId } = f;
    const preparing = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      // Queue a checkout of the sole connection behind the reservation transaction. This pauses the real
      // acquiring controller at commit, before any subsequent SQL, without replacing any database result.
      const { acquisition, checkout } = await db.transaction(async tx => {
        await lockPiBox(tx as unknown as typeof db, lease);
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        const acquisition = f.next(preparing).then(() => null, pendingPiEpoch);
        await expect.poll(async () => (await db.execute(sql`select pid from pg_stat_activity where datname = current_database()
          and ${pid} = any(pg_blocking_pids(pid))`)).length, { timeout: 5_000 }).toBe(1);
        return { acquisition, checkout: preparing.$client.reserve() };
      });
      const paused = await checkout;
      const sweep = () => heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
      try {
        const reserved = (await f.debt())!;
        expect(reserved.evidence.provisional).toBe(true);
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
        await f.runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_done" });
        for (const event of order.split(" ")) {
          if (event === "expiry") {
            await db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 48 * 3600_000) }).where(eq(environmentLeases.id, lease.id));
            await stopWarmSandboxesPastWindow(db);
          } else if (event === "deadline") {
            await db.update(piCustodyDebts).set({ dueAt: new Date() }).where(and(eq(piCustodyDebts.epoch, reserved.epoch),
              eq(piCustodyDebts.status, "open"), sql`${piCustodyDebts.evidence} ? 'reservation'`));
            await sweepPiCustody(db, async () => ({ state: "active", providerLeaseId: box }));
          } else {
            // An explicit stop can precede expiry. If expiry already posted the intent, dispatch that one.
            const owner = (await environmentService(db).getLeaseById(lease.id))!;
            if (owner.status === "retained") await prepareSupersededWarmSandboxStop(db, owner, {});
            await sweep();
          }
        }
      } finally { paused.release(); }
      expect(await acquisition).toEqual(expect.any(String));
      expect(f.resume).toEqual([expect.objectContaining({ requireLive: true })]);
      expect(f.stoppedBoxes).toEqual([box]);
      const [held] = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, companyId), eq(piCustodyDebts.status, "open")));
      expect(held).toMatchObject({ leaseId: lease.id, evidence: { stopOperationId: `stop_${box}`, terminalDestroy: { issueId, runId } } });
      expect(f.calls).not.toContain("environmentDestroyLease");
      expect(await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId))).toHaveLength(1);
      await db.update(piCustodyDebts).set({ status: "covered", dueAt: null }).where(eq(piCustodyDebts.epoch, held!.epoch));
      for (let i = 0; i < 2; i++) {
        await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
        await sweep();
      }
      expect(f.calls.filter(method => method === "environmentDestroyLease")).toHaveLength(1);
    } finally { await preparing.$client.end({ timeout: 5 }); }
  }, 20_000);

  it.each(["first read", "independent successor", "released successor", "uncleared successor"])("never-OK: inherited stop fences only its own box (%s)", async scenario => {
    const f = await retained("stop refused"), { companyId, issueId, agentId, runId, box, environment, lease } = f;
    // A pre-upgrade row has a stop-only intent but no debt. Do not manufacture this state by deleting custody.
    const requestId = randomUUID();
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 300_000) }).where(eq(heartbeatRuns.id, runId));
    await db.update(environmentLeases).set({ status: "pending_cleanup", releasedAt: new Date(), cleanupStatus: "failed",
      failureReason: "sandbox_stop_pending", metadata: { ...lease.metadata, pendingCleanupAttemptId: requestId, pendingCleanupInFlight: false,
        pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, sandboxStopAndRetain: { schema: "paperclip.sandbox-stop-and-retain.v1",
          requestId, companyId, runId, leaseId: lease.id, provider: "boat", providerLeaseId: box, pluginId } } })
      .where(eq(environmentLeases.id, lease.id));
    expect(await f.debt()).toBeUndefined();
    if (scenario === "first read") {
      const outcome = await f.next().catch(pendingPiEpoch);
      expect(f.calls.filter(c => c === "environmentAcquireLease")).toHaveLength(1);
      expect(await f.debt()).toMatchObject({ status: "open", epoch: outcome, leaseId: lease.id, providerLeaseId: box });
      return;
    }
    const other = `bx_${f.successor.slice(0, 8)}`;
    const live = await environmentService(db).acquireLease({ companyId, issueId, environmentId: environment.id, heartbeatRunId: f.successor,
      provider: "boat", providerLeaseId: other, leasePolicy: "reuse_by_environment", metadata: { ...lease.metadata, agentId } });
    await heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(f.stoppedBoxes).toEqual([box]);
    expect(f.stopDebts).toEqual([expect.any(String)]);
    expect(await f.debt()).toMatchObject({ epoch: f.stopDebts[0], status: "open", leaseId: lease.id, providerLeaseId: box });
    await assertPiCommandOwner(db, live);
    expect(await f.next()).toMatchObject({ lease: { id: live.id, providerLeaseId: other, heartbeatRunId: f.successor } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
    const released = scenario !== "independent successor";
    if (released) {
      await f.runtime.releaseRunLeases(f.successor, "released", undefined, "stop_and_retain");
      expect((await environmentService(db).getLeaseById(live.id))?.status).toBe("released");
      if (scenario === "released successor") await db.update(piCustodyDebts).set({ status: "covered", dueAt: null })
        .where(and(eq(piCustodyDebts.leaseId, live.id), eq(piCustodyDebts.status, "open")));
    } else await environmentService(db).releaseLease(live.id, "retained", { cleanupStatus: "success" });
    const followup = randomUUID();
    await db.insert(heartbeatRuns).values({ id: followup, companyId, issueId, agentId, status: "running", runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: randomUUID() });
    if (scenario === "uncleared successor") {
      const [own] = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.leaseId, live.id), eq(piCustodyDebts.status, "open")));
      expect(await f.acquire(followup).catch(pendingPiEpoch)).toBe(own!.epoch);
      expect(f.resume).toHaveLength(1);
    } else {
      expect(await f.acquire(followup)).toMatchObject({ lease: { providerLeaseId: other, heartbeatRunId: followup } });
      expect(f.resume.at(-1)).toMatchObject({ requireLive: released ? undefined : true });
    }
    expect(f.calls.filter(c => c === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
    expect(f.stoppedBoxes).toEqual(released ? [box, other] : [box]);
    expect((await f.debt())?.status).toBe("open");
  });

  it.each(["stop refused", "stop succeeded"])("never-OK: a direct %s has a committed custody fence before the provider sees it", async scenario => {
    const f = await retained(scenario);
    await f.runtime.releaseRunLeases(f.runId, "released", undefined, "stop_and_retain");
    const debt = await f.debt();
    const outcome = await f.next().catch(pendingPiEpoch);
    expect({ stopDebts: f.stopDebts, status: debt?.status, epoch: outcome, acquisitions: f.calls.filter(c => c === "environmentAcquireLease").length })
      .toEqual({ stopDebts: [expect.any(String)], status: "open", epoch: f.stopDebts[0], acquisitions: 1 });
    expect(f.stopDebts[0]).toBe(debt!.epoch);
    expect(debt!.evidence.stopOperationId).toBe(scenario === "stop refused" ? undefined : `stop_${f.box}`);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it.each(["done", "waived", "reopened", "new terminal version"])("never-OK: retry a saved terminal destroy only while still terminal (%s)", async scenario => {
    const f = await retained("stop succeeded"), { companyId, issueId } = f;
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
    await f.runtime.releaseRunLeases(f.runId, "released", undefined, "stop_and_retain");
    const debt = (await f.debt())!;
    expect(debt.status).toBe("open");
    await f.runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_done" });
    expect(f.calls).not.toContain("environmentDestroyLease");
    const reconcile = async () => {
      await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: true });
      await heartbeatService(db, { environmentRuntime: f.runtime }).sweepPendingCleanupLeases({ backoffMs: 0 });
    };
    await reconcile();
    expect(f.calls).not.toContain("environmentDestroyLease");
    if (scenario === "reopened" || scenario === "new terminal version") {
      await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
      if (scenario === "new terminal version") await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
    }
    if (scenario === "waived") expect(await waivePiCustody(db, debt.epoch, "test-admin", "fixture-approval", companyId)).toBe(true);
    else await db.update(piCustodyDebts).set({ status: "covered", dueAt: null }).where(eq(piCustodyDebts.epoch, debt.epoch));
    // The initiating caller is gone. Only durable work can re-drive the original request on the next pass.
    await reconcile(); await reconcile();
    const terminal = scenario === "done" || scenario === "waived";
    expect(f.calls.filter(c => c === "environmentDestroyLease")).toHaveLength(terminal ? 1 : 0);
    expect((await environmentService(db).getLeaseById(f.lease.id))?.status).toBe(terminal ? "expired" : "released");
  });

  it.each(["pi_rpc", "codex_app_server"])("never-OK: only the retained Runner reader can follow two verified warm handoffs (%s)", async driverKind => {
    const f = await retained("running"), { companyId, agentId, issueId, environment, lease } = f;
    const nativeSessionId = randomUUID(), runnerInstanceId = randomUUID(), third = randomUUID();
    await db.update(heartbeatRuns).set({ nativeSessionId, runnerInstanceId, driverKind, nativeIssueId: issueId,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: driverKind === "pi_rpc" ? "pi_rpc" : "codex" } } } })
      .where(eq(heartbeatRuns.companyId, companyId));
    const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment,
      lease, leaseMetadata: lease.metadata, leaseId: lease.id, environmentRuntime: f.runtime });
    if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) throw new Error("expected sandbox runner");
    const read = { runner: target.runner, stateDirectory: "/home/user/paperclip-workspace/state", retainedOwner: { leaseId: lease.id, runnerInstanceId } };
    await expect(readRemoteRunnerState(read)).resolves.toMatchObject({ lifecycle: "suspended" });
    const second = await f.next();
    await expect(readRemoteRunnerState(read)).resolves.toMatchObject({ lifecycle: "suspended" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.successor));
    await environmentService(db).releaseLease(second.lease.id, "retained", { cleanupStatus: "success" });
    await db.insert(heartbeatRuns).values({ id: third, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", driverKind, nativeSessionId, runnerInstanceId });
    const current = await f.acquire(third);
    await environmentService(db).releaseLease(current.lease.id, "retained", { cleanupStatus: "success" });
    await expect(readRemoteRunnerState(read)).resolves.toMatchObject({ lifecycle: "suspended" });
    // Even a verbatim copy of a lifecycle command is an ordinary stale call without the trusted reader.
    await expect(target.runner.execute({ command: "sh", args: ["-c", "test -f '/home/user/paperclip-workspace/state/runner-state.json' && base64 < '/home/user/paperclip-workspace/state/runner-state.json'"], bypassSession: true })).rejects.toMatchObject({ status: 409 });
    await expect(target.runner.execute({ command: "sh", args: ["-c", "echo stale"] })).rejects.toMatchObject({ status: 409 });
    await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() }).where(eq(heartbeatRuns.id, third));
    await expect(readRemoteRunnerState(read)).rejects.toMatchObject({ status: 409 });
    await db.update(heartbeatRuns).set({ nativeSessionId }).where(eq(heartbeatRuns.id, third));
    await db.insert(piCustodyDebts).values({ companyId, provider: "boat", providerLeaseId: f.box, leaseId: current.lease.id });
    await expect(readRemoteRunnerState(read)).rejects.toMatchObject({ status: 409 });
    expect(f.reads).toEqual([f.runId, f.successor, third]);
    expect(f.renewalSent).toEqual([false, false, false]); // these reads cannot auto-resume a cold box
  });

  it("never-OK: a stale command cannot fence the new owner after a successful live handoff", async () => {
    const f = await retained("running"), current = await f.next();
    await expect(assertPiCommandOwner(db, f.lease)).rejects.toMatchObject({ status: 409 });
    await assertPiCommandOwner(db, current.lease);
    expect(await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, f.companyId),
      eq(piCustodyDebts.status, "open")))).toHaveLength(0);
  });

  it("never-OK: clearance between refusal and wait registration does not invent a second hold", async () => {
    const f = await retained("archived");
    const epoch = await f.next().then(() => null, pendingPiEpoch);
    await db.update(piCustodyDebts).set({ status: "covered", dueAt: null }).where(eq(piCustodyDebts.epoch, epoch!));
    expect(await waitForPiCustody(db, f.lease).catch(pendingPiEpoch)).toBe(epoch);
    expect(await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.companyId, f.companyId))).toHaveLength(1);
  });

  it.each(["pause", "uncertain", "lost reply then pause"])("never-OK: preserve cold evidence only for proven non-dispatch: %s", async scenario => {
    const f = await retained(scenario);
    await environmentService(db).releaseLease(f.lease.id, "released", { cleanupStatus: "success" });
    const epoch = randomUUID(), pin = { snapshotId: randomUUID() };
    await db.insert(piCustodyDebts).values({ epoch, companyId: f.companyId, leaseId: f.lease.id, provider: "boat",
      providerLeaseId: f.box, status: "covered", dueAt: null, evidence: { runIds: [f.lease.heartbeatRunId], pin, covered: true } });
    const refused = await f.next().catch(error => error);
    expect(f.resume).toEqual([{ requireLive: undefined, held: "open" }]);
    const [prior] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.epoch, epoch));
    expect(prior?.evidence.reservation).toBeUndefined();
    if (scenario === "pause") {
      expect(refused).toMatchObject({ code: "environment_provider_unavailable" });
      expect(prior).toMatchObject({ status: "covered", dueAt: null, evidence: { pin } });
      expect(prior?.evidence.consumed).toBeUndefined();
    } else {
      expect(prior?.evidence.consumed).toBe(true);
      const [held] = await db.select().from(piCustodyDebts).where(and(eq(piCustodyDebts.companyId, f.companyId), eq(piCustodyDebts.status, "open")));
      expect(pendingPiEpoch(refused)).toBe(held!.epoch);
      expect(held!.epoch).not.toBe(epoch);
      expect(held!.evidence.pin).toBeUndefined();
    }
  });

  it("never-OK: fingerprint retirement cannot allocate around the hold it just opened", async () => {
    const f = await retained("running");
    const original = f.lease.metadata!.reusableSandboxLease as Record<string, unknown>;
    await db.update(environmentLeases).set({ metadata: { ...f.lease.metadata,
      reusableSandboxLease: { ...original, leaseFingerprint: { ...original.leaseFingerprint as object, fingerprint: "0".repeat(64) } } } })
      .where(eq(environmentLeases.id, f.lease.id));
    const refused = await f.next().catch(pendingPiEpoch);
    const debt = await f.debt();
    expect(debt).toMatchObject({ status: "open", leaseId: f.lease.id });
    expect(f.calls.filter(m => m === "environmentAcquireLease")).toHaveLength(1);
    expect(f.resume).toHaveLength(0);
    expect(refused).toBe(debt!.epoch);
    expect(await f.next().catch(pendingPiEpoch)).toBe(debt!.epoch);
  });

  it("never-OK: replacement of an unretired owner carries the actual blocking epoch to the queued run", async () => {
    const f = await retained("replace");
    const result = await f.next().catch(pendingPiEpoch);
    const debt = await f.debt();
    expect(debt?.status).toBe("open");
    expect(f.resume).toHaveLength(0);
    expect(f.calls.filter(m => m === "environmentAcquireLease")).toHaveLength(1);
    expect(result).toBe(debt!.epoch);
  });

  it("never-OK: a never-bound probe stays disposable; losing a run reference does not make a Pi box a probe", async () => {
    const probe = await retained("probe");
    expect(probe.lease.heartbeatRunId).toBeNull();
    expect(await checkPiCustody(db, probe.lease)).toBe(false);
    expect(await probe.debt()).toBeUndefined();
    const bound = await retained("running");
    const [lost] = await db.update(environmentLeases).set({ heartbeatRunId: null, metadata: { creationHeartbeatRunId: null } })
      .where(eq(environmentLeases.id, bound.lease.id)).returning();
    expect(await checkPiCustody(db, lost!)).toBe(true);
    expect(await bound.debt()).toMatchObject({ status: "open" });
  });

  it.each(["active", "stopped", "unknown"] as const)("never-OK: recover a provisional marker left before the provider call: %s", async state => {
    const f = await retained("running");
    const reservation = await reservePiResume(db, f.lease);
    expect(reservation?.requireLive).toBe(true);
    const provisional = await f.debt();
    expect(provisional?.evidence.provisional).toBe(true);
    expect(provisional?.evidence.paged).toBeUndefined();
    await db.update(piCustodyDebts).set({ dueAt: new Date() }).where(eq(piCustodyDebts.epoch, reservation!.epoch));
    await sweepPiCustody(db, async lease => ({ state, providerLeaseId: lease.providerLeaseId! }));
    const recovered = await f.debt();
    expect(recovered?.evidence.reservation).toBeUndefined();
    expect(recovered?.status).toBe(state === "active" ? "covered" : "open");
    if (state !== "active") expect(await f.next().catch(pendingPiEpoch)).toBe(reservation!.epoch);
    else expect(recovered?.evidence.consumed).toBe(true); // a live observation cannot authorize a cold resume
    expect(f.resume).toHaveLength(0);
  });

  it.each(["archived", "read failure", "old worker", "old declaration", "running"])("never-OK: retained is not proof of liveness: %s", async scenario => {
    const f = await retained(scenario);
    const result = await f.next().catch(error => ({ epoch: pendingPiEpoch(error) }));
    if (scenario === "running") {
      expect(result).toMatchObject({ lease: { heartbeatRunId: f.successor, providerLeaseId: f.box } });
      expect((await f.debt())?.status).not.toBe("open");
    } else {
      const debt = await f.debt();
      expect(debt).toMatchObject({ status: "open", leaseId: f.lease.id });
      expect(result).toEqual({ epoch: debt!.epoch });
      expect(await f.next().catch(pendingPiEpoch)).toBe(debt!.epoch);
    }
    expect(f.resume).toEqual(scenario.startsWith("old") ? [] : [{ requireLive: true, held: "open" }]);
    expect(f.calls.filter(m => m === "environmentAcquireLease")).toHaveLength(1);
  });
});
