// Real Runner and PostgreSQL, local fixtures for the model, object store and
// sandbox provider. Exercise the listing AND the locked settlement: appearing
// in the first is not evidence of a handoff to destructive cleanup.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { nativeRestartFixture } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider-hq.fork.js";
import { releasableRetainedOrphanCondition } from "../services/environment-retained-orphan-settlement.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { issueService } from "../services/issues.js";
import { recordNativeFinalizationFailure } from "../services/native-runtime/native-run-finalizer.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";
import { releaseAbandonedWorkspaceFiles } from "../services/remote-workspace-abandoned-files-hold.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../services/remote-workspace-epoch-abandonment.js";
import { prepareUnconfirmedSourceSandboxStop, settleStopOnlyCleanup } from "../services/sandbox-stop-and-retain.js";

const kind = OWNABLE_KINDS.find(k => k.id === "environment_retained_orphan_sandbox")!;
const exhausted = "native_workspace_sync_out_retry_exhausted";
const day = 86_400_000;

// Read the exact row back under settlement, then roll back the observation.
// Never run a destroy sweep or let one observation contaminate the next.
async function selection(db: Db, id: string, now: Date) {
  const row = (await kind.listInProgress!(db, 500, 0)).records.find(r => r.recordId === id);
  const atClock = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, id), releasableRetainedOrphanCondition(now)));
  expect(atClock).toHaveLength(row ? 1 : 0);
  if (!row) return "not listed";
  const rollback = new Error("observation complete");
  let result = "";
  await db.transaction(async tx => {
    const outcome = await kind.settle!(tx as unknown as Db, row, {
      now, proof: { verdict: "gone", reason: "provider_stopped" },
    });
    const [after] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, id));
    expect(after!.status).toBe(outcome.settled ? "pending_cleanup" : "released");
    result = outcome.settled ? "queued" : outcome.reason;
    throw rollback;
  }).catch(error => { if (error !== rollback) throw error; });
  const [original] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
  expect(original!.status).toBe("released");
  return result;
}

// Set-aside files grow old, in the form that earlier versions wrote: with a date to keep them until.
async function age(db: Db, workspaceId: string, days: number, released?: Record<string, unknown>) {
  const at = Date.now() - days * day;
  const more = { abandonedAt: new Date(at).toISOString(), retainUntil: new Date(at + 7 * day).toISOString(), ...(released ? { released } : {}) };
  await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspaceAbandonedEpochs,0}',
    ${executionWorkspaces.metadata}#>'{remoteWorkspaceAbandonedEpochs,0}' || ${JSON.stringify(more)}::jsonb)` })
    .where(eq(executionWorkspaces.id, workspaceId));
}
const byAge = { reason: "retention_expired", releasedAt: new Date().toISOString(), actorType: "system", actorId: "workspace-retention" };

describe("retained orphan after refused workspace export", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);

  it.skipIf(!boxSupported)("checks the sandbox that actually refused a second turn's files", async () => {
    const t = await refusingSandboxTask(fixture);
    const { db, heartbeat } = t;
    try {
      t.provider.reopenRecordedFolder = true;
      const [first] = await t.wake();
      expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
      const saved = async () => (await db.select().from(nativeHarnessBackups)
        .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.runId);
      await expect.poll(saved, { timeout: 30_000 }).toContain(first!.id);
      const [box] = t.boxes.keys();
      t.provider.refuse = transfer => transfer.providerLeaseId === box && transfer.direction === "out";
      await t.say("Check the second month.");
      const second = (await t.drain()).at(-1)!;
      const read = async () => (await t.runs()).find(r => r.id === second.id)!;
      // Advance the scheduler, not a real waiting period.
      for (let i = 0; i < 5 && (await read()).status === "running"; i++) {
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, second.id));
        await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await heartbeat.drainActiveRunExecutions();
      }
      const failed = await read();
      expect(failed).toMatchObject({ status: "failed", errorCode: exhausted });
      await expect.poll(async () => (await t.holds()).some(a => a.cause === exhausted), { timeout: 30_000 }).toBe(true);
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id));
      expect(lease!.providerLeaseId).toBe(box);
      const id = lease!.id;
      const listed = async () => (await kind.listInProgress!(db, 500, 0)).records.some(row => row.recordId === id);
      expect(await listed()).toBe(false);
      expect(t.transfers.some(tr => tr.providerLeaseId === box && tr.refused)).toBe(true);
      const remote = remoteWorkspaceRunReferenceSchema.parse(failed.runnerProfileJson?.remoteWorkspace);
      expect(remote).toMatchObject({ state: "prepared", leaseId: id });
      await prepareUnconfirmedSourceSandboxStop(db, lease!);
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      const [stopped] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success",
        metadata: { remoteExecutionTermination: { state: "stopped" } } });
      expect(await listed()).toBe(false);

      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, remote.workspaceId));
      const current = readRemoteWorkspaceAuthority(workspace!.metadata)!;
      expect(current).toMatchObject({ dirty: true, writerRunId: second.id });
      await db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: t.companyId, workspaceId: remote.workspaceId,
        runId: second.id, epoch: remote.epoch, snapshotId: remote.snapshotId, location: current.location! }));
      // Now vary only the task's workspace and the lease deadline. The old
      // stopped lease is otherwise a real candidate with its original metadata.
      const [other] = await db.insert(executionWorkspaces).values({ companyId: t.companyId, sourceIssueId: t.issueId,
        name: "New root", mode: "isolated_workspace", strategyType: "project_primary", status: "active" }).returning();
      await db.update(issues).set({ executionWorkspaceId: other!.id }).where(eq(issues.id, t.issueId));
      await db.update(environmentLeases).set({ expiresAt: new Date(Date.now() - day) }).where(eq(environmentLeases.id, id));
      expect(await listed()).toBe(false);
      for (const [days, released] of [[31], [400], [31, byAge]] as const) {
        await age(db, remote.workspaceId, days, released);
        await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        expect(await selection(db, id, new Date()), `after ${days} days`).toBe("not listed");
      }
      // An earlier version had let the files go and queued the sandbox. The next pass takes it back, and a person's next
      // message is answered all the same, in another sandbox.
      await age(db, remote.workspaceId, 31, { ...byAge, reason: "discarded" });
      const candidate = (await kind.listInProgress!(db, 500, 0)).records.find(row => row.recordId === id)!;
      expect(await kind.settle!(db, candidate, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } })).toMatchObject({ settled: true });
      await age(db, remote.workspaceId, 31, byAge);
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      const [parked] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(parked).toMatchObject({ status: "retained", failureReason: "abandoned_workspace_files_held" });
      t.provider.refuse = () => false;
      await db.update(issues).set({ executionWorkspaceId: remote.workspaceId }).where(eq(issues.id, t.issueId));
      await t.say("Check the third month.");
      const third = (await t.drain()).at(-1)!;
      expect(third.id).not.toBe(second.id);
      expect(third.status, third.error ?? "third turn").toBe("succeeded");
      expect(t.boxes.has(box!)).toBe(true);
      const [later] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, third.id));
      expect(later!.providerLeaseId).not.toBe(box);
      expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]).toMatchObject({ status: "retained" });

      // Somebody releases the files: now the sandbox may go.
      expect(await releaseAbandonedWorkspaceFiles(db, { companyId: t.companyId, workspaceId: remote.workspaceId, epoch: remote.epoch,
        reason: "discarded", actorType: "user", actorId: "board" })).toBe(true);
      expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]).toMatchObject({
        status: "pending_cleanup", failureReason: "abandoned_workspace_files_released" });
    } finally { await t.close(); }
  }, 180_000);
});

// Isolate the holds on stopped reusable leases after their task has moved.
// The DB fixtures supply a prepared descriptor and the provider's stop result.
// Paperclip writes the stop receipts, failure, recovery action, abandoned
// epoch and release. No proposed refused-save marker is seeded.
describe("stopped sources after a workspace save fails", () => {
  const fixture = nativeRestartFixture();
  const states = ["open", "done-user", "done-agent", "cancelled"] as const;
  const sources = ["native", "remote", "observed"] as const;
  const cases = sources.flatMap(source => states.map(state => ({ source, state })));

  it.each(cases)("$source / $state: no automatic cleanup after a failed save", async ({ source, state }) => {
    const { companyId, agentId } = fixture.current;
    const { db, runId, issueId, preparedProfile } = await fixture.seedRun(randomUUID());
    const id = randomUUID(), environmentId = randomUUID(), workspaceId = randomUUID(), moved = randomUUID();
    const providerLeaseId = "box-" + id, remoteCwd = "/work";
    const location = { environmentId, leaseId: id, providerLeaseId, remoteCwd };
    const authority = { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null,
      source: { kind: "empty" }, writerRunId: runId, dirty: true, location };
    const sync = { workspaceId, leaseId: id, providerLeaseId, remoteCwd, state: "prepared" };
    const profile = source === "native"
      ? { nativeWorkspaceSync: { ...sync, schema: "paperclip.native-workspace-sync/v3",
          descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64) } }
      : { remoteWorkspace: { ...sync, schema: "paperclip.remote-workspace-run.v1", epoch: 1, snapshotId: null } };
    await db.insert(environments).values({ id: environmentId, name: `fixture-${id}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values([workspaceId, moved].map(w => ({ id: w, companyId, sourceIssueId: issueId,
      name: "Files", mode: "isolated_workspace", providerType: "cloud_sandbox", strategyType: "project_primary",
      status: "active", metadata: w === workspaceId && source !== "native" ? { remoteWorkspace: authority } : {} })));
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const [run] = await db.update(heartbeatRuns).set({ issueId, runnerProfileJson: { ...preparedProfile, ...profile } })
      .where(eq(heartbeatRuns.id, runId)).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, id, environmentId, heartbeatRunId: runId,
      issueId, executionWorkspaceId: workspaceId, provider: "fixture", providerLeaseId, leasePolicy: "reuse_by_environment",
      status: "retained", cleanupStatus: "success", metadata: { remoteCwd, pluginId: randomUUID() } }).returning();

    if (source === "observed") {
      // No accepted result: preserve the observed coordinator created by native preparation.
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(coordinator).toMatchObject({ phase: "observed", resultId: null });
    } else {
      const resultId = randomUUID();
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: run!.completionContractId!,
        schemaStatus: "accepted", serverFingerprint: "fixture", canonicalSha256: "fixture", resultJson: {} });
      await db.update(nativeRunFinalizations).set({ resultId, phase: "workspace_finalizing" })
        .where(eq(nativeRunFinalizations.runId, runId));
      for (let n = 1; n <= 3; n++) {
        const failure = await recordNativeFinalizationFailure({ db, runId, projectRunStatus: true, failureScope: "workspace",
          error: new Error("native_workspace_sync_out_failed"), failureCause: "remote_workspace_capture_failed: stage=archive code=ECONNRESET" });
        expect(failure?.phase).toBe(n === 3 ? "terminal_failure" : "retryable_failure");
      }
      const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(failed).toMatchObject({ status: "failed", errorCode: exhausted });
      expect(await issueRecoveryActionService(db).getActiveForIssue(companyId, issueId)).toMatchObject({ cause: exhausted });
      expect(failed!.finishedAt).not.toBeNull();
    }

    await db.update(issues).set({ executionWorkspaceId: moved, executionRunId: null }).where(eq(issues.id, issueId));
    const stopping = await prepareUnconfirmedSourceSandboxStop(db, lease!);
    const stopped = await settleStopOnlyCleanup(db, stopping!, {
      attemptId: String(stopping!.metadata!.pendingCleanupAttemptId), receipt: { state: "stopped", providerLeaseId },
    });
    expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success" });
    if (state !== "open") {
      const status = state === "cancelled" ? "cancelled" : "done";
      const actor = state === "done-agent" ? { actorAgentId: agentId } : { actorUserId: randomUUID() };
      await issueService(db).update(issueId, { ...actor, status });
      const [changed] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(changed!.status).toBe(status);
    }

    // Compare the actual registry with its predicate at each simulated clock.
    // The fixture's deadlines straddle both the DB clock and the entire month.
    async function observe(stage: string, at: Date) {
      const results: string[] = [];
      const recovery = await issueRecoveryActionService(db).getActiveForIssue(companyId, issueId);
      for (const days of [90, -1]) {
        const expiresAt = new Date(Date.now() + days * day);
        await db.update(environmentLeases).set({ expiresAt }).where(eq(environmentLeases.id, id));
        results.push(await selection(db, id, at));
      }
      // A save that isn't settled yet is held in one of two places: left out of the listing, or refused at the settlement.
      const held = stage.startsWith("prepared") || source === "observed" ? ["not listed", "workspace_preservation_pending"] : ["not listed"];
      for (const outcome of results) expect.soft(held, `${stage}, recovery ${recovery?.status ?? "none"}`).toContain(outcome);
    }
    await observe("prepared-day1", new Date(Date.now() + day));
    await observe("prepared-day31", new Date(Date.now() + 31 * day));
    if (source === "native") return;
    await db.transaction(async tx => {
      await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId, workspaceId, runId, epoch: 1, snapshotId: null, location });
    });
    const heartbeat = heartbeatService(db);
    for (const [days, released] of [[29], [31], [400], [31, byAge]] as const) {
      await age(db, workspaceId, days, released);
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await observe(`set aside ${days} days ago${released ? ", let go by age" : ""}`, new Date());
    }
    if (source === "remote") {
      await issueRecoveryActionService(db).resolveActiveForIssue({ companyId, sourceIssueId: issueId,
        status: "resolved", outcome: "restored" });
      expect(await issueRecoveryActionService(db).getActiveForIssue(companyId, issueId)).toBeNull();
      await observe("set aside, recovery closed", new Date());
    }
  }, 60_000);
});
