import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns,
  issues, nativeRunFinalizations } from "@paperclipai/db";
import { heartbeatService } from "../heartbeat.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions, refuseWarmOwnerWaiter } from "./native-finalization-reconciler.js";
import { NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT, NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "./native-runner-ownership.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT, NATIVE_WARM_OWNER_HANDOVER_TIMEOUT } from "./native-recovery-wait-codes.js";

// A run that waits for another controller's warm owner (native_controller_recovery_waiting_for_owner) is
// re-checked by the resume claim. When the task refuses the claim (not todo/in_progress/in_review, an open dependency,
// another run holding the execution lock, a competing run), the run was dropped: it stayed `running`, held the task's
// execution lock, and nothing looked at it again, so the 10-minute bound of the wait never applied.
describe("a waiter for a warm owner whose resume claim is refused", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-refused-waiter-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };

  /** A run that has waited on a warm owner for `waitedMs`, its re-check due, on a task in `status`. */
  async function waiter(input: { status: string; waitedMs: number; executionRunIsWaiter?: boolean; leaseLive?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Refused waiter", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: input.status, assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    if (input.executionRunIsWaiter !== false) await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    const since = new Date(Date.now() - input.waitedMs).toISOString();
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(Date.now() - 1_000), failureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryState: "resuming_session",
      ...(input.leaseLive ? { leaseOwner: "other-controller:resume:live", leaseExpiresAt: new Date(Date.now() + 600_000) } : {}),
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        providerSessionEstablished: false, providerEventsExist: false,
        waitingForOwner: { runId: ownerRunId, controllerBootId: randomUUID(), since } } });
    return { companyId, agentId, issueId, runId, ownerRunId, environmentId: environment.id };
  }

  /** The per-run recheck of the live-recovery worker: it passes `deferIneligible: false` (heartbeat/recovery.ts). */
  const recheck = (runId: string, now = new Date()) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const read = async (runId: string, issueId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { run, coordinator, issue };
  };

  it("is looked at again 30 seconds after a refusal, not dropped", async () => {
    const seeded = await waiter({ status: "blocked", waitedMs: 2 * 60_000 });
    const before = Date.now();
    expect(await recheck(seeded.runId)).toEqual([]);
    const { run, coordinator } = await read(seeded.runId, seeded.issueId);
    expect(run.status).toBe("running");
    expect(coordinator.phase).toBe("retryable_failure");
    expect(coordinator.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 25_000);
    expect(coordinator.nextAttemptAt!.getTime()).toBeLessThanOrEqual(Date.now() + 31_000);
  }, 30_000);

  it("resumes the same session at the next re-check once the task is open again", async () => {
    const seeded = await waiter({ status: "blocked", waitedMs: 2 * 60_000 });
    expect(await recheck(seeded.runId)).toEqual([]);
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, seeded.issueId));
    const claims = await recheck(seeded.runId, new Date(Date.now() + 31_000));
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    const { run, coordinator } = await read(seeded.runId, seeded.issueId);
    expect(run.status).toBe("running");
    expect(coordinator.phase).toBe("observed");
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  for (const refusal of [
    { name: "the task is blocked", status: "blocked", executionRunIsWaiter: true },
    { name: "another run holds the task's execution lock", status: "in_progress", executionRunIsWaiter: false },
  ]) {
    it(`ends at the 10-minute bound when ${refusal.name}: before any provider turn, lock freed, session kept`, async () => {
      const seeded = await waiter({ status: refusal.status, waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000,
        executionRunIsWaiter: refusal.executionRunIsWaiter });
      const otherRunId = randomUUID();
      if (!refusal.executionRunIsWaiter) {
        await db.insert(heartbeatRuns).values({ id: otherRunId, companyId: seeded.companyId, agentId: seeded.agentId, status: "scheduled_retry",
          runtimeMode: "native", nativeIssueId: seeded.issueId, issueId: seeded.issueId, contextSnapshot: { issueId: seeded.issueId }, invocationSource: "on_demand" });
        await db.update(issues).set({ executionRunId: otherRunId }).where(eq(issues.id, seeded.issueId));
      }
      // The waiter holds the task's workspace through an active environment lease.
      const [lease] = await db.insert(environmentLeases).values({ companyId: seeded.companyId, environmentId: seeded.environmentId,
        issueId: seeded.issueId, heartbeatRunId: seeded.runId, status: "active", leasePolicy: "reuse_by_environment", provider: "fake",
        providerLeaseId: `sandbox://fake/${seeded.runId}`, metadata: { driver: "sandbox" } }).returning();
      expect(await recheck(seeded.runId)).toEqual([]);
      const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
      expect(run).toMatchObject({ status: "failed", errorCode: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT });
      expect(run.finishedAt).not.toBeNull();
      expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT, leaseOwner: null, nextAttemptAt: null,
        failureDetail: expect.objectContaining({ providerSessionEstablished: false,
          waitingForOwner: expect.objectContaining({ runId: seeded.ownerRunId }) }) });
      // The task's lock is freed when it was this run's; another run's lock is never taken from it.
      expect(issue.executionRunId).toBe(refusal.executionRunIsWaiter ? null : otherRunId);
      expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
      const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, seeded.runId));
      expect(events.map(event => event.payload)).toEqual([expect.objectContaining({ code: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT, ownerRunId: seeded.ownerRunId })]);
      // Ended once: the next re-check finds a terminal run and writes nothing.
      expect(await recheck(seeded.runId)).toEqual([]);
      expect((await read(seeded.runId, seeded.issueId)).coordinator.updatedAt).toEqual(coordinator.updatedAt);
      // The ended run no longer holds the workspace: the lease sweep that the end announces settles its lease.
      await heartbeatService(db).sweepOrphanedActiveLeases({ backoffMs: 0, companyId: seeded.companyId });
      const [settledLease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
      expect(settledLease.status).not.toBe("active");
      if (refusal.executionRunIsWaiter) {
        // The task's next run proceeds: with the lock free and the task open, another run of the task claims its resume.
        await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, seeded.issueId));
        const nextRunId = randomUUID();
        await db.insert(heartbeatRuns).values({ id: nextRunId, companyId: seeded.companyId, agentId: seeded.agentId, status: "running",
          runtimeMode: "native", nativeIssueId: seeded.issueId, issueId: seeded.issueId, scopeKind: "issue", contextSnapshot: { issueId: seeded.issueId },
          invocationSource: "on_demand", runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
        await db.insert(nativeRunFinalizations).values({ runId: nextRunId, companyId: seeded.companyId, issueId: seeded.issueId, phase: "retryable_failure",
          nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "native_session_interrupted",
          failureDetail: { originalFailureCode: "native_session_interrupted", recoveryMode: "same_session_resume" } });
        expect((await recheck(nextRunId)).map(claim => claim.runId)).toEqual([nextRunId]);
        expect((await read(nextRunId, seeded.issueId)).issue.executionRunId).toBe(nextRunId);
      }
    }, 30_000);
  }

  it("lets a task that is open take its claim past the bound: only a REFUSED waiter ends here", async () => {
    const seeded = await waiter({ status: "in_progress", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 });
    const claims = await recheck(seeded.runId);
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    expect((await read(seeded.runId, seeded.issueId)).run.status).toBe("running");
  }, 30_000);

  // The runner ownership a run holds (its Runner is not proven gone) is never ended by a refusal, whichever way the
  // claim reaches the refusal: the claim's own candidate query leaves such a run out, and the refusal itself re-checks
  // under the row locks.
  for (const held of [
    { name: "ownership unverified", errorCode: NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE, nativePhase: "terminal_failure" },
    { name: "adopted Runner authentication timeout", errorCode: NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT, nativePhase: "observed" },
  ]) {
    it(`leaves a refused waiter past the bound untouched while its Runner ownership is held (${held.name})`, async () => {
      const seeded = await waiter({ status: "blocked", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 });
      await db.update(heartbeatRuns).set({ errorCode: held.errorCode, nativePhase: held.nativePhase }).where(eq(heartbeatRuns.id, seeded.runId));
      const before = await read(seeded.runId, seeded.issueId);
      expect(await recheck(seeded.runId)).toEqual([]);
      const afterClaim = await read(seeded.runId, seeded.issueId);
      expect(afterClaim.run.status).toBe("running");
      expect(afterClaim.coordinator).toEqual(before.coordinator);
      expect(afterClaim.issue.executionRunId).toBe(seeded.runId);
      // The refusal on its own, as the claim reaches it under the locks.
      const refused = await db.transaction(tx => refuseWarmOwnerWaiter(tx as unknown as typeof db, { run: afterClaim.run,
        coordinator: afterClaim.coordinator, issue: afterClaim.issue, now: new Date(), reason: "task_status_blocked" }));
      expect(refused).toEqual({ waiting: false, ended: null });
      const after = await read(seeded.runId, seeded.issueId);
      expect(after.run.status).toBe("running");
      expect(after.coordinator).toEqual(before.coordinator);
      expect(after.issue.executionRunId).toBe(seeded.runId);
    }, 30_000);
  }

  it("never touches a waiter whose resume lease is live", async () => {
    const seeded = await waiter({ status: "blocked", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000, leaseLive: true });
    const before = await read(seeded.runId, seeded.issueId);
    expect(await recheck(seeded.runId)).toEqual([]);
    const after = await read(seeded.runId, seeded.issueId);
    expect(after.run.status).toBe("running");
    expect(after.coordinator).toEqual(before.coordinator);
    expect(after.issue.executionRunId).toBe(seeded.runId);
  }, 30_000);
});
