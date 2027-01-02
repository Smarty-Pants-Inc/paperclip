import { inspectWorkspaceSource } from "./workspace-source-inspection.js";
import { adapterExecutionControls, createAdapterExecutionControl } from "./adapter-execution-control.js";
import { resolveExternalTestDatabaseUrl } from "../__tests__/helpers/external-test-database.js";
import { environmentService } from "./environments.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import * as nativeWorkspaceSync from "./native-runtime/native-workspace-sync.js";
import { nativeWorkspaceSyncStateRoot, prepareNativeWorkspaceSync, resumeNativeWorkspaceSync } from "./native-runtime/native-workspace-sync.js";
import { WARM_CLOSE_HOLD_MS, WARM_CLOSE_OWED_KEY } from "./warm-close-owed.js";
import { WARM_SANDBOX_IDLE_TIMEOUT_KEY } from "./warm-sandbox-expiry.js";
import { type SystemRecoveryState, readSystemRecovery, createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "./system-recovery-state.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { verifiedWorkspaceSnapshotReceipt } from "./workspace-recovery-snapshot.js";
import { requestTaskRetry } from "./task-retry.js";
import { readFreshWorkspaceReadiness } from "./fresh-workspace-continuation.js";
import { randomUUID } from "node:crypto";
import { cp, mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, applyPendingMigrations, environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, agentWakeupRequests, executionWorkspaces } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { nativeWorkspaceFinalizationLockKey } from "./native-runtime/native-workspace-finalization-ownership.js";
import { recoverRetainedWorkspace, requestWorkspaceRecovery, reconcileRetainedWorkspaces, retainedWorkspaceCandidates } from "./workspace-recovery.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";
import { heartbeatService } from "./heartbeat.js";
import { hasVerifiedWorkspaceRepair, readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { claimNativeSessionResumptions } from "./native-runtime/native-finalization-reconciler.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { legacyShutdownWorkspaceResourceProtected } from "./legacy-shutdown-workspace-settlement.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { useWorkspaceRecoveryFixture, acceptedRemoteExport, action, connectionString, db, failedWarmSource, receiptOnlyRecoveryApp, recoverRunHolds, replaceFixtureState, root, run, seed, warmHandoffSource } from "./__tests__/workspace-recovery-fixture.js";
import { finalizeNativeRun } from "./native-runtime/native-run-finalizer.js";
import { readRemoteWorkspaceAuthority } from "./remote-workspaces.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("automatic retained workspace recovery", () => {
  useWorkspaceRecoveryFixture(targets);

  describe("conversation save before file recovery", () => {
    afterEach(() => { vi.useRealTimers(); });

    const mark = (leaseId: string, since: number, borrowed = false) => ({
      [WARM_CLOSE_OWED_KEY]: { leaseId, since: new Date(since).toISOString(), failedCloses: 0,
        ...(borrowed ? { borrowedCloseBootId: randomUUID() } : {}) },
    });

    async function turn(options: {
      marked?: boolean; borrowed?: boolean; saved?: boolean; cancelled?: boolean; neverStarted?: boolean; old?: boolean;
      recovery?: Partial<SystemRecoveryState>;
    } = {}) {
      const start = Date.now();
      const f = await failedWarmSource(true);
      // Move only the clock. The worker, PostgreSQL, export and host files are real.
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      const now = Date.now(), finishedAt = new Date(now - (options.old ? WARM_CLOSE_HOLD_MS : 0));
      await db.update(heartbeatRuns).set({ startedAt: new Date(+finishedAt - 60_000), finishedAt,
        processPid: options.neverStarted ? null : 4_194_303, ...(options.cancelled ? { status: "cancelled" } : {}) })
        .where(eq(heartbeatRuns.id, f.runId));
      const metadata = { [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: 300_000,
        ...(options.marked ? mark(f.lease.id, now, options.borrowed) : {}),
        ...(options.saved ? { nativeHarnessBackup: { completedAt: finishedAt.toISOString() } } : {}) };
      await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null,
        metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination') || ${JSON.stringify(metadata)}::jsonb` })
        .where(eq(environmentLeases.id, f.lease.id));
      const amendLease = (patch: object) => db.update(environmentLeases).set({
        metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(patch)}::jsonb`,
      }).where(eq(environmentLeases.id, f.lease.id));
      const initial = { ...createSystemRecovery(f.runId, randomUUID()), ...options.recovery };
      const { evidence } = await action(f.actionId);
      await db.update(issueRecoveryActions).set({ ownerType: "system",
        evidence: { ...evidence, systemRecovery: initial, workspaceRecovery: { ...readWorkspaceRecovery(evidence)!,
          status: initial.state === "running" ? "recovering" : "queued", attempt: initial.attempts } } })
        .where(eq(issueRecoveryActions.id, f.actionId));
      const state = async () => readSystemRecovery((await action(f.actionId)).evidence)!;
      const stops = f.runtime.retryPendingSandboxTeardown;
      const recover = () => recoverRetainedWorkspace(f.input);
      async function wait(until = Date.now() + 15_000) {
        const before = await state();
        await recover();
        expect(stops).not.toHaveBeenCalled();
        const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
        expect(lease?.status).toBe("active");
        const after = await state();
        expect(after.revision).toBe(before.revision + 1);
        expect(after).toEqual({ ...before, revision: after.revision, nextAttemptAt: until });
      }
      async function save(attempts = 1) {
        await recover();
        expect(stops).toHaveBeenCalled();
        expect(await state()).toMatchObject({ state: "complete", attempts, retriesUsed: attempts - 1 });
        expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
      }
      return { ...f, now, initial, amendLease, state, stops, recover, wait, save };
    }

    it("1: checks a marked release every 15 seconds without spending a try, then saves", async () => {
      const f = await turn({ marked: true });
      for (let time = f.now; time < f.now + WARM_CLOSE_HOLD_MS; time += 15_000) {
        vi.setSystemTime(time);
        await f.wait();
        const waiting = await f.state();
        await f.recover();
        expect(await f.state()).toEqual(waiting);
      }
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save();
    });

    it("2: waits before the mark and resumes as soon as the backup arrives", async () => {
      const f = await turn();
      await f.wait();
      await f.amendLease({ nativeHarnessBackup: { completedAt: new Date().toISOString() } });
      vi.setSystemTime(f.now + 15_000);
      await f.save();
    });

    const retry = { attempts: 2, retriesUsed: 1, firstFailureAt: Date.now() - 60_000,
      failure: { code: "agent_stop_unconfirmed", retryClass: "recheck_evidence", evidenceFingerprint: "prior" } } as const;

    it.each([3, 6])("3: resumes interrupted attempt %i by its original id", async attempts => {
      const attemptId = randomUUID();
      const f = await turn({ marked: true, recovery: { ...retry, attempts, retriesUsed: attempts - 1, attemptId,
        state: "running", deadlineAt: Date.now() + 600_000 } });
      await f.wait();
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save(attempts);
      expect((await f.state()).attemptId).toBe(attemptId);
    });

    it.each([10_000, 60_000])("4: still saves if the deadline passes %i ms into the hold, even after missed checks", async remaining => {
      const f = await turn({ marked: true, recovery: { ...retry, state: "awaiting_evidence", deadlineAt: Date.now() + remaining } });
      await f.recover();
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save(3);
      expect((await f.state()).deadlineAt).toBe(f.initial.deadlineAt);
    });

    it("4: a Retry during the hold does not erase the save due before the deadline", async () => {
      const f = await turn({ marked: true, recovery: { ...retry, deadlineAt: Date.now() + 10_000 } });
      await f.wait();
      await requestWorkspaceRecovery({ ...f.input, idempotencyKey: randomUUID(), actorId: "board" });
      vi.setSystemTime(f.now + 15_000);
      await f.wait();
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save(3);
    });

    it("4: a real failure after the deadline exhausts the deferred try", async () => {
      const f = await turn({ marked: true, recovery: { ...retry, deadlineAt: Date.now() + 60_000 } });
      await f.wait();
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.amendLease({ pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 60_000 });
      await f.recover();
      expect(await f.state()).toMatchObject({ state: "exhausted", attempts: 3, nextAttemptAt: null });
    });

    it("4: does not revive a retry already expired before any wait", async () => {
      const f = await turn({ marked: true, recovery: { ...retry, deadlineAt: Date.now() - 1 } });
      await f.recover();
      expect(await f.state()).toMatchObject({ state: "exhausted", attempts: 2 });
      expect(f.stops).not.toHaveBeenCalled();
    });

    // Pin the interleaving to real writes, not to the speed of either client.
    async function duringClaim(f: Awaited<ReturnType<typeof turn>>, at: "ownership" | "reservation", change: string) {
      const [table, when] = at === "ownership"
        ? ["heartbeat_runs", `new.id = '${f.runId}' and new.runner_profile_json ? 'nativeWorkspaceFinalizationOwner'`]
        : ["issue_recovery_actions", `new.id = '${f.actionId}' and old.evidence #>> '{systemRecovery,state}' <> 'running'
            and new.evidence #>> '{systemRecovery,state}' = 'running'`];
      await db.execute(sql.raw(`create or replace function change_during_recovery() returns trigger language plpgsql as $$
        begin ${change}; return new; end $$`));
      await db.execute(sql.raw(`create trigger during_claim after update on ${table} for each row
        when (${when}) execute function change_during_recovery()`));
      try { await f.recover(); }
      finally { await db.execute(sql.raw(`drop trigger during_claim on ${table}`)); }
    }

    it("5: honors a mark committed after reservation and returns the last try unused", async () => {
      const f = await turn({ old: true, recovery: { ...retry, state: "awaiting_evidence", attempts: 5, retriesUsed: 4,
        deadlineAt: Date.now() + 60_000 } });
      await duringClaim(f, "reservation", `update environment_leases set metadata = metadata ||
        '${JSON.stringify(mark(f.lease.id, f.now))}'::jsonb where id = '${f.lease.id}' and status = 'active'`);
      expect(f.stops).not.toHaveBeenCalled();
      const after = await f.state();
      expect(after.revision).toBeGreaterThan(f.initial.revision);
      expect(after).toEqual({ ...f.initial, revision: after.revision, nextAttemptAt: f.now + 15_000 });
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save(6);
    });

    it("6: a mark four minutes later gets its own five minutes, including the last second", async () => {
      const f = await turn();
      await f.wait();
      const late = f.now + 240_000, end = late + WARM_CLOSE_HOLD_MS;
      vi.setSystemTime(late);
      await f.amendLease(mark(f.lease.id, late));
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.wait();
      vi.setSystemTime(end - 1_000);
      await f.wait(end);
      vi.setSystemTime(end);
      await f.save();
    });

    for (const at of ["ownership", "reservation"] as const) {
      it.each(["complete", "exhausted", "future"] as const)(`7: leaves the %s action alone at ${at}`, async change => {
        const f = await turn({ marked: at === "ownership", old: at === "reservation" });
        const other = { ...f.initial, revision: 12, state: change === "future" ? "scheduled" : change,
          deadlineAt: change === "complete" ? f.now - 1 : null, nextAttemptAt: change === "future" ? f.now + 90_000 : null };
        await duringClaim(f, at, `update issue_recovery_actions set owner_type = 'system',
          evidence = jsonb_set(evidence, '{systemRecovery}', '${JSON.stringify(other)}'::jsonb) where id = '${f.actionId}'`);
        expect(await f.state()).toEqual(other);
        expect((await action(f.actionId)).ownerType).toBe("system");
        expect(f.stops).not.toHaveBeenCalled();
      });
    }

    it.each([
      ["saved", { saved: true }], ["never started", { neverStarted: true }],
      ["cancelled", { cancelled: true, marked: true }], ["old without a mark", { old: true }],
    ] as const)("8: does not wait: %s", async (_name, options) => {
      await (await turn(options)).save();
    });

    it("9: a cancelled borrower does not cut off the other conversation", async () => {
      const f = await turn({ cancelled: true, neverStarted: true, marked: true, borrowed: true });
      await f.wait();
      vi.setSystemTime(f.now + WARM_CLOSE_HOLD_MS);
      await f.save();
    });

    it.each(["conversation", "backoff"])("E: the older hold stops asking for work during the newer hold's %s", async reason => {
      const f = await turn({ marked: reason === "conversation", old: true,
        recovery: reason === "backoff" ? { ...retry, nextAttemptAt: Date.now() + 60_000 } : {} });
      const row = await action(f.actionId), older = randomUUID();
      await db.insert(issueRecoveryActions).values({ ...row, id: older, fingerprint: randomUUID(), status: "resolved",
        outcome: "blocked", resolvedAt: new Date(), createdAt: new Date(+row.createdAt - 60_000),
        evidence: { ...row.evidence, systemRecovery: createSystemRecovery(f.runId, randomUUID()) } });
      expect((await retainedWorkspaceCandidates(db)).map(item => item.action.id)).toContain(older);
      const sweep = {};
      for (let i = 0; i < 2; i++)
        await Promise.all(await reconcileRetainedWorkspaces(db, f.environmentRuntime, async () => {}, true, undefined, sweep) ?? []);
      expect((await retainedWorkspaceCandidates(db)).filter(item => item.run.id === f.runId)).toHaveLength(0);
      expect(f.stops).not.toHaveBeenCalled();
      vi.setSystemTime(f.now + 15_000);
      expect((await retainedWorkspaceCandidates(db)).map(item => item.action.id)).toContain(older);
    });
  });

  describe("verified warm allocation handoffs", () => {
    let original: { db: typeof db; root: string; connectionString: string; home: string | undefined };
    let isolated: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
    let isolatedDb: typeof db | undefined;
    let isolatedRoot: string | undefined;
    beforeAll(async () => {
      original = { db, root, connectionString, home: process.env.PAPERCLIP_HOME };
      const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_HANDOFF_TEST_DATABASE_URL");
      if (external) {
        await applyPendingMigrations(external);
        isolated = { connectionString: external, cleanup: async () => {} };
      } else isolated = await startEmbeddedPostgresTestDatabase("workspace-warm-handoff-");
      isolatedDb = createDb(isolated.connectionString);
      if (external) await isolatedDb.execute(sql`TRUNCATE TABLE companies CASCADE`);
      isolatedRoot = await mkdtemp(path.join(os.tmpdir(), "workspace-warm-handoff-files-"));
      replaceFixtureState({ db: isolatedDb, root: isolatedRoot, connectionString: isolated.connectionString });
      process.env.PAPERCLIP_HOME = path.join(root, "home");
    }, 30_000);
    afterAll(async () => {
      await isolatedDb?.$client.end(); await isolated?.cleanup();
      if (isolatedRoot) await rm(isolatedRoot, { recursive: true, force: true });
      if (original) {
        replaceFixtureState({ db: original.db, root: original.root, connectionString: original.connectionString });
        if (original.home === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = original.home;
      }
    });
  it.each([{ hops: 1, snapshot: false }, { hops: 2, snapshot: false }, { hops: 2, snapshot: true }])(
    "settles adopted warm source history: $hops handoffs, snapshot=$snapshot", async ({ hops, snapshot }) => {
      const f = await failedWarmSource(false, hops);
      if (snapshot) {
        const runner = targets.get(f.lease.id)!.runner!;
        runner.syncIn = async () => ({ filesTransferred: 0, bytesTransferred: 0, operations: [] });
        runner.syncOut = async operations => {
          for (const operation of operations) for (const file of operation.files)
            await cp(file.sourcePath, file.targetPath, { recursive: true, dereference: false });
          return { filesTransferred: 2, bytesTransferred: 0, operations: [] };
        };
        await rm(path.join(nativeWorkspaceSyncStateRoot(), f.runId), { recursive: true });
      }
      await recoverRetainedWorkspace(f.input);
      expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
      expect(lease).toMatchObject({ status: "released", cleanupStatus: "success",
        leasePolicy: snapshot ? "retain_on_failure" : "reuse_by_environment" });
      expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(!snapshot);
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.retry.requestId!)))[0])
        .toMatchObject({ status: "deferred_issue_execution", runId: null });
      expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
      if (snapshot) {
        const state = readSystemRecovery((await action(f.actionId)).evidence)!;
        expect(await verifiedWorkspaceSnapshotReceipt(db, { companyId: f.companyId, issueId: f.issueId,
          runId: f.runId, actionId: f.actionId, operationIds: state.preservationOperationIds })).not.toBeNull();
        expect(lease.metadata?.nativeSourceRetention).toMatchObject({ settlement: "snapshot_retained" });
      } else expect(await readFile(path.join(f.host, "after-warm-stop.txt"), "utf8")).toBe("stopped turn work\n");
    }, 30_000);

  it("keeps adopted warm history held when a predecessor changes after export", async () => {
    const f = await failedWarmSource(false, 1);
    const history = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, f.companyId),
      eq(environmentLeases.providerLeaseId, f.providerLeaseId)));
    const predecessor = history.find(lease => lease.id !== f.lease.id)!;
    const stop = f.runtime.retryPendingSandboxTeardown.getMockImplementation()!;
    f.runtime.retryPendingSandboxTeardown.mockImplementationOnce(async input => {
      const receipt = await stop(input);
      await db.update(environmentLeases).set({ status: "active" }).where(eq(environmentLeases.id, predecessor.id));
      return receipt;
    });
    await recoverRetainedWorkspace(f.input);
    const state = readSystemRecovery((await action(f.actionId)).evidence)!;
    expect(state.state).not.toBe("complete");
    expect(state.failure?.code).toBe("allocation_ownership_ambiguous");
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id)))[0].leasePolicy).toBe("retain_on_failure");
    expect(await readFile(path.join(f.host, "after-warm-stop.txt"), "utf8")).toBe("stopped turn work\n");
  }, 30_000);

  it.each([1, 2])("recovers a stopped native source after %s verified warm predecessor handoffs", async hops => {
    const f = await warmHandoffSource(hops);
    expect((await run(f.priorRunId)).runnerProfileJson?.nativeWorkspaceSync).toMatchObject({ state: "finalized", leaseId: f.priorLeaseId });
    const [previous] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.priorLeaseId));
    expect(previous).toMatchObject({ status: "expired", cleanupStatus: "success", providerLeaseId: f.providerLeaseId });
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
    expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(true);
    expect(await readFile(path.join(f.host, "after-warm-stop.txt"), "utf8")).toBe("stopped turn work\n");
    const source = await run(f.runId), freshProviderLeaseId = randomUUID();
    const [fresh] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source.agentId,
      issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: "succeeded", finishedAt: new Date() }).returning();
    const remoteCwd = path.join(root, fresh.id, "remote");
    const freshLease = await environmentService(db).acquireLease({ companyId: f.companyId, environmentId: f.lease.environmentId!,
      issueId: f.issueId, heartbeatRunId: fresh.id, provider: "daytona", providerLeaseId: freshProviderLeaseId,
      metadata: { ...f.lease.metadata, remoteCwd } });
    const freshTarget = { ...targets.get(f.lease.id)!, leaseId: freshLease.id, remoteCwd,
      sandboxLeaseAcquisition: { outcome: "created" as const, providerLeaseId: freshProviderLeaseId } };
    expect(await prepareNativeWorkspaceSync({ db, companyId: f.companyId, workspaceId: f.issueId,
      workspaceLocalDir: f.host, runId: fresh.id, lease: freshLease, target: freshTarget, resourceDisposition: "keep_running" })).not.toBeNull();
    expect(await resumeNativeWorkspaceSync({ db, runId: fresh.id, target: freshTarget })).toBe(true);
    expect(await inspectWorkspaceSource(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }))
      .toMatchObject({ status: "verified" });
  }, 30_000);

  // Regression: a native run resumed a warm sandbox and was interrupted before
  // provider work. The restore hold stopped that sandbox and changed its lease
  // to retain_on_failure. Recovery saved the files, but nothing returned the
  // lease to reuse, so the next run paid a new sandbox and a full realize.
  it.each([
    ["the hold recorded its original policy", "current", "reuse_by_environment"],
    // Old-saved/new-resumed: a previous release wrote the marker without the
    // original policy. The reuse scope that only a reusable acquisition writes
    // still proves it.
    ["an older release saved the hold over a scoped reusable lease", "legacy_scoped", "reuse_by_environment"],
    ["an older release saved the hold without reuse proof", "legacy_unscoped", "retain_on_failure"],
  ] as const)("returns a settled restore hold to warm reuse when %s", async (_label, marker, policy) => {
    const f = await warmHandoffSource(1);
    const [held] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
    expect(held).toMatchObject({ leasePolicy: "retain_on_failure", status: "released" });
    expect(held.metadata?.workspaceRestoreRecovery).toMatchObject({ schema: "paperclip.workspace-restore-recovery.v1", runId: f.runId });
    if (marker !== "current") {
      const { originalLeasePolicy: _original, ...legacyMarker } = held.metadata!.workspaceRestoreRecovery as Record<string, unknown>;
      await db.update(environmentLeases).set({ metadata: { ...held.metadata, workspaceRestoreRecovery: legacyMarker,
        ...(marker === "legacy_scoped" ? { reusableSandboxLease: { version: 1, companyId: f.companyId } } : {}) } })
        .where(eq(environmentLeases.id, f.lease.id));
    }
    expect(await legacyShutdownWorkspaceResourceProtected(db, held)).toBe(true);
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
    expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(true);
    const [settled] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
    expect(settled).toMatchObject({ leasePolicy: policy, status: "released", cleanupStatus: "success",
      providerLeaseId: f.providerLeaseId });
    expect(settled.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    if (policy === "reuse_by_environment") {
      expect(settled.metadata?.workspaceRestoreRecovery).toBeUndefined();
      expect(settled.metadata?.workspaceRestoreRecoverySettled).toMatchObject({ runId: f.runId, actionId: f.actionId,
        restoredLeasePolicy: "reuse_by_environment" });
      expect(await legacyShutdownWorkspaceResourceProtected(db, settled)).toBe(false);
      expect(await inspectWorkspaceSource(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }))
        .toMatchObject({ status: "verified" });
    } else {
      expect(settled.metadata?.workspaceRestoreRecovery).toMatchObject({ runId: f.runId });
      expect(await legacyShutdownWorkspaceResourceProtected(db, settled)).toBe(true);
    }
  }, 30_000);

  it.each([1, 2])("recovers saved work after %s warm handoffs that began with another task in the same workspace", async hops => {
    const f = await warmHandoffSource(hops, undefined, { firstOwnerInSharedWorkspace: true });
    const [first] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.priorLeaseId));
    expect(first).toMatchObject({ issueId: f.firstOwnerIssueId, executionWorkspaceId: f.executionWorkspaceId, status: "expired" });
    expect(new Set([f.firstOwnerIssueId, f.issueId, f.executionWorkspaceId]).size).toBe(3);
    await recoverRetainedWorkspace(f.input);
    const state = readSystemRecovery((await action(f.actionId)).evidence)!;
    expect(state.failure?.code ?? null).toBeNull();
    expect(state.state).toBe("complete");
    expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(true);
    expect(await readFile(path.join(f.host, "after-warm-stop.txt"), "utf8")).toBe("stopped turn work\n");
  }, 30_000);

  it.each(["lease_task", "unshared_workspace", "other_workspace"])(
    "keeps a cross-task predecessor fenced unless its own records prove the shared workspace: %s", async fault => {
      const f = await warmHandoffSource(1, undefined, { firstOwnerInSharedWorkspace: true });
      const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Unrelated task" }).returning();
      if (fault === "lease_task") await db.update(environmentLeases).set({ issueId: other.id }).where(eq(environmentLeases.id, f.priorLeaseId));
      if (fault === "unshared_workspace") await db.update(environmentLeases).set({ executionWorkspaceId: null })
        .where(eq(environmentLeases.id, f.priorLeaseId));
      if (fault === "other_workspace") {
        const [otherWorkspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, mode: "isolated_workspace",
          strategyType: "test", name: "Other workspace" }).returning();
        await db.update(environmentLeases).set({ issueId: f.issueId, executionWorkspaceId: otherWorkspace.id })
          .where(eq(environmentLeases.id, f.priorLeaseId));
      }
      expect(await inspectWorkspaceSource(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }))
        .toMatchObject({ status: "blocked", failureCode: "allocation_ownership_ambiguous" });
      await expect(readFile(path.join(f.host, "after-warm-stop.txt"))).rejects.toMatchObject({ code: "ENOENT" });
    }, 30_000);

  it.each(["active", "active_run", "active_control", "foreign_company", "environment", "workspace", "task", "agent", "unfinalized", "owner", "missing_proof", "conflicting_proof", "dangling_proof", "extra_history"])(
    "keeps ambiguous warm source history fenced: %s", async fault => {
      const f = await warmHandoffSource();
      const [previous] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.priorLeaseId));
      if (fault === "active") await db.update(environmentLeases).set({ status: "active" }).where(eq(environmentLeases.id, previous.id));
      if (fault === "active_run") await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.priorRunId));
      if (fault === "active_control") adapterExecutionControls.set(f.priorRunId, createAdapterExecutionControl());
      if (fault === "foreign_company") {
        const [foreign] = await db.insert(companies).values({ name: "Foreign owner", issuePrefix: `F${randomUUID().slice(0, 6)}` }).returning();
        await db.update(environmentLeases).set({ companyId: foreign.id }).where(eq(environmentLeases.id, previous.id));
      }
      if (fault === "environment") {
        const [other] = await db.insert(environments).values({ name: randomUUID(), driver: "sandbox" }).returning();
        await db.update(environmentLeases).set({ environmentId: other.id }).where(eq(environmentLeases.id, previous.id));
      }
      if (fault === "workspace") {
        const [other] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, mode: "isolated_workspace", strategyType: "test", name: "Other workspace" }).returning();
        await db.update(environmentLeases).set({ executionWorkspaceId: other.id }).where(eq(environmentLeases.id, previous.id));
      }
      if (fault === "task") {
        const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Other task" }).returning();
        await db.update(environmentLeases).set({ issueId: other.id }).where(eq(environmentLeases.id, previous.id));
      }
      if (fault === "agent") {
        const [other] = await db.insert(agents).values({ companyId: f.companyId, name: "Other agent", adapterType: "paperclip_runner" }).returning();
        await db.update(heartbeatRuns).set({ agentId: other.id }).where(eq(heartbeatRuns.id, f.priorRunId));
      }
      if (fault === "unfinalized") {
        const prior = await run(f.priorRunId), reference = prior.runnerProfileJson!.nativeWorkspaceSync as Record<string, unknown>;
        await db.update(heartbeatRuns).set({ runnerProfileJson: { ...prior.runnerProfileJson, nativeWorkspaceSync: { ...reference, state: "prepared", finalHostSha256: null } } }).where(eq(heartbeatRuns.id, prior.id));
      }
      if (fault === "owner") await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID() }).where(eq(nativeRunFinalizations.runId, f.priorRunId));
      if (fault === "missing_proof") {
        const metadata = { ...previous.metadata }; delete metadata.reusableLeaseSuccessor;
        await db.update(environmentLeases).set({ metadata }).where(eq(environmentLeases.id, previous.id));
      }
      if (fault === "conflicting_proof") await db.update(environmentLeases).set({ metadata: { ...previous.metadata,
        reusableLeaseSuccessor: { ...(previous.metadata!.reusableLeaseSuccessor as Record<string, unknown>), successorRunId: randomUUID() } } }).where(eq(environmentLeases.id, previous.id));
      if (fault === "dangling_proof") await db.update(environmentLeases).set({ metadata: { ...previous.metadata, reusableLeasePredecessor: {} } }).where(eq(environmentLeases.id, previous.id));
      if (fault === "extra_history") await db.insert(environmentLeases).values({ companyId: f.companyId, environmentId: previous.environmentId,
        heartbeatRunId: f.priorRunId, issueId: f.issueId, provider: "daytona", providerLeaseId: f.providerLeaseId,
        status: "expired", leasePolicy: "reuse_by_environment", cleanupStatus: "success", metadata: previous.metadata });
      try {
        expect(await inspectWorkspaceSource(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }))
          .toMatchObject({ status: "blocked", failureCode: "allocation_ownership_ambiguous" });
        await expect(readFile(path.join(f.host, "after-warm-stop.txt"))).rejects.toMatchObject({ code: "ENOENT" });
      } finally { adapterExecutionControls.get(f.priorRunId)?.finish(); adapterExecutionControls.delete(f.priorRunId); }
    }, 30_000);

  it("keeps server handoff receipts across metadata updates and same-run reacquisition", async () => {
    const f = await warmHandoffSource(1, async lease => {
      const proof = lease.metadata!.reusableLeasePredecessor;
      expect(proof).toMatchObject({ schema: "paperclip.reusable-lease-handoff.v1", successorLeaseId: lease.id });
      const forged = { schema: "forged-provider-metadata" };
      const updated = await environmentService(db).updateLeaseMetadata(lease.id, { ...lease.metadata,
        reusableLeasePredecessor: forged, reusableLeaseSuccessor: forged, marker: "updated" });
      expect(updated!.metadata?.reusableLeasePredecessor).toEqual(proof);
      expect(updated!.metadata?.reusableLeaseSuccessor).toBeUndefined();
      await environmentService(db).releaseLease(lease.id, "released", { cleanupStatus: "success" });
      const reacquired = await environmentService(db).acquireLease({ companyId: lease.companyId, environmentId: lease.environmentId!,
        issueId: lease.issueId, heartbeatRunId: lease.heartbeatRunId, provider: lease.provider, providerLeaseId: lease.providerLeaseId,
        leasePolicy: "reuse_by_environment", reusesReusableLeaseId: lease.id,
        metadata: { ...updated!.metadata, reusableLeasePredecessor: forged, reusableLeaseSuccessor: forged } });
      expect(reacquired.id).toBe(lease.id);
      expect(reacquired.metadata?.reusableLeasePredecessor).toEqual(proof);
      expect(reacquired.metadata?.reusableLeaseSuccessor).toBeUndefined();
    });
    await recoverRetainedWorkspace(f.input);
    expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(true);
  }, 30_000);

  it("does not manufacture handoff authority from injected fresh or orphan lease metadata", async () => {
    const f = await warmHandoffSource(), source = await run(f.runId);
    const forged = { schema: "paperclip.reusable-lease-handoff.v1", successorLeaseId: f.lease.id };
    const values = { companyId: f.companyId, environmentId: f.lease.environmentId!, issueId: f.issueId,
      heartbeatRunId: source.id, provider: "daytona", providerLeaseId: randomUUID(),
      metadata: { agentId: source.agentId, reusableLeasePredecessor: forged, reusableLeaseSuccessor: forged } };
    const fresh = await environmentService(db).acquireLease(values);
    const orphan = await environmentService(db).insertPendingCleanupLease({ ...values, providerLeaseId: randomUUID(), failureReason: "test" });
    for (const lease of [fresh, orphan]) {
      expect(lease.metadata?.reusableLeasePredecessor).toBeUndefined();
      expect(lease.metadata?.reusableLeaseSuccessor).toBeUndefined();
    }
  }, 30_000);

  it("rolls back both handoff links and keeps provider mismatches or retained sources fenced", async () => {
    const f = await warmHandoffSource(), source = await run(f.runId), service = environmentService(db);
    const values = { companyId: f.companyId, environmentId: f.lease.environmentId!, issueId: f.issueId,
      heartbeatRunId: f.priorRunId, provider: "daytona", providerLeaseId: randomUUID(),
      leasePolicy: "reuse_by_environment" as const, metadata: { agentId: source.agentId } };
    const prior = await service.acquireLease(values);
    await service.releaseLease(prior.id, "released", { cleanupStatus: "success" });
    const [before] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, prior.id));
    const rollback = new Error("rollback_handoff");
    await expect(db.transaction(async tx => {
      const acquired = await environmentService(tx as unknown as typeof db).acquireLease({ ...values, heartbeatRunId: f.runId, replacesReusableLeaseId: prior.id });
      expect(acquired.metadata?.reusableLeasePredecessor).toMatchObject({ previousLeaseId: prior.id, successorLeaseId: acquired.id });
      throw rollback;
    })).rejects.toBe(rollback);
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, prior.id)))[0]).toEqual(before);
    expect(await db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, values.providerLeaseId))).toHaveLength(1);
    await expect(service.acquireLease({ ...values, heartbeatRunId: f.runId, provider: "foreign-provider", replacesReusableLeaseId: prior.id })).rejects.toThrow("ownership changed");
    await expect(service.acquireLease({ ...values, providerLeaseId: f.providerLeaseId, replacesReusableLeaseId: f.lease.id })).rejects.toThrow("ownership changed");
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source.agentId, issueId: f.issueId,
      nativeIssueId: f.issueId, runtimeMode: "native", status: "succeeded", finishedAt: new Date() }).returning();
    await service.acquireLease({ ...values, heartbeatRunId: later.id, providerLeaseId: f.providerLeaseId });
    expect(await inspectWorkspaceSource(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }))
      .toMatchObject({ status: "blocked", failureCode: "allocation_ownership_ambiguous" });
  }, 30_000);

  });
});
