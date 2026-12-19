import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT, NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "./native-runner-ownership.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A run that waits for another controller's warm owner (native_controller_recovery_waiting_for_owner) is
// re-checked by the resume claim. When the task refuses the claim (not todo/in_progress/in_review, an open dependency,
// another run holding the execution lock, a competing run), the run was dropped: it stayed `running`, held the task's
// execution lock, and nothing looked at it again, so the bound of the wait (10 min) never applied.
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
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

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
    if (input.executionRunIsWaiter !== false) await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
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
  const read = async ({ companyId, runId, issueId }: Awaited<ReturnType<typeof waiter>>) => {
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    return { run, coordinator, issue };
  };

  it.each([
    { waited: "2 min", waitedMs: 2 * 60_000, refusal: "the task is blocked", status: "blocked", executionRunIsWaiter: true },
    { waited: "2 min", waitedMs: 2 * 60_000, refusal: "another run holds the execution lock", status: "in_progress", executionRunIsWaiter: false },
  ])("is looked at again 30 seconds after a refusal, not dropped ($refusal, waited $waited), and is left as it is", async refusal => {
    const seeded = await waiter({ status: refusal.status, waitedMs: refusal.waitedMs, executionRunIsWaiter: refusal.executionRunIsWaiter });
    const otherRunId = randomUUID();
    if (!refusal.executionRunIsWaiter) {
      await db.insert(heartbeatRuns).values({ id: otherRunId, companyId: seeded.companyId, agentId: seeded.agentId, status: "scheduled_retry",
        runtimeMode: "native", nativeIssueId: seeded.issueId, issueId: seeded.issueId, contextSnapshot: { issueId: seeded.issueId }, invocationSource: "on_demand" });
      await db.update(issues).set({ executionRunId: otherRunId }).where(and(eq(issues.companyId, seeded.companyId), eq(issues.id, seeded.issueId)));
    }
    const before = Date.now();
    expect(await recheck(seeded.runId)).toEqual([]);
    const { run, coordinator, issue } = await read(seeded);
    // Due again 30 seconds on: not dropped, and nothing else about the run or the task changes.
    expect(coordinator.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 25_000);
    expect(coordinator.nextAttemptAt!.getTime()).toBeLessThanOrEqual(Date.now() + 31_000);
    expect(run.status).toBe("running");
    expect(coordinator).toMatchObject({ phase: "retryable_failure", failureCode: NATIVE_RETAINED_OWNER_WAIT, leaseOwner: null });
    expect(issue.executionRunId).toBe(refusal.executionRunIsWaiter ? seeded.runId : otherRunId);
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  it("rechecks a refusal in the last 30 seconds at the bound, not a full interval later", async () => {
    const f = await waiter({ status: "blocked", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS - 15_000 });
    const { coordinator } = await read(f);
    const wait = coordinator.failureDetail?.waitingForOwner as { since: string };
    expect(await recheck(f.runId)).toEqual([]);
    const after = await read(f);
    expect(after.coordinator.nextAttemptAt?.getTime()).toBe(Date.parse(wait.since) + WARM_OWNER_HANDOVER_TIMEOUT_MS);
    expect(after.run.status).toBe("running");
  });

  it("keeps the next check when the worker's clock reaches the deadline before the database", async () => {
    const f = await waiter({ status: "blocked", waitedMs: 2 * 60_000 });
    const nextAttemptAt = new Date(Date.now() + 20_000);
    await db.update(nativeRunFinalizations).set({ nextAttemptAt }).where(and(eq(nativeRunFinalizations.companyId, f.companyId), eq(nativeRunFinalizations.runId, f.runId)));
    const deferred: string[] = [];
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "fast-worker", runIds: [f.runId],
      deferIneligible: false, now: new Date(Date.now() + 60_000), onDeferred: id => deferred.push(id) })).toEqual([]);
    expect(deferred).toEqual([f.runId]);
    expect((await read(f)).coordinator.nextAttemptAt).toEqual(nextAttemptAt);
  });

  it("resumes the same session at the next re-check once the task is open again", async () => {
    const seeded = await waiter({ status: "blocked", waitedMs: 2 * 60_000 });
    expect(await recheck(seeded.runId)).toEqual([]);
    await db.update(issues).set({ status: "in_progress" }).where(and(eq(issues.companyId, seeded.companyId), eq(issues.id, seeded.issueId)));
    const claims = await recheck(seeded.runId, new Date(Date.now() + 31_000));
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    const { run, coordinator } = await read(seeded);
    expect(run.status).toBe("running");
    expect(coordinator.phase).toBe("observed");
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  it("lets a task that is open take its claim past the bound", async () => {
    const seeded = await waiter({ status: "in_progress", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 });
    const claims = await recheck(seeded.runId);
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    expect((await read(seeded)).run.status).toBe("running");
  }, 30_000);

  // A Runner whose ownership the run holds is not proven gone: such a run is neither re-armed nor touched.
  for (const held of [
    { name: "ownership unverified", errorCode: NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE, nativePhase: "terminal_failure" },
    { name: "adopted Runner authentication timeout", errorCode: NATIVE_ADOPTED_RUNNER_AUTHENTICATION_TIMEOUT, nativePhase: "observed" },
  ]) {
    it(`leaves a refused waiter untouched while its Runner ownership is held (${held.name})`, async () => {
      const seeded = await waiter({ status: "blocked", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 });
      await db.update(heartbeatRuns).set({ errorCode: held.errorCode, nativePhase: held.nativePhase }).where(and(eq(heartbeatRuns.companyId, seeded.companyId), eq(heartbeatRuns.id, seeded.runId)));
      const before = await read(seeded);
      expect(await recheck(seeded.runId)).toEqual([]);
      const after = await read(seeded);
      expect(after.run.status).toBe("running");
      expect(after.coordinator).toEqual(before.coordinator);
      expect(after.issue.executionRunId).toBe(seeded.runId);
    }, 30_000);
  }

  it("never touches a waiter whose resume lease is live", async () => {
    const seeded = await waiter({ status: "blocked", waitedMs: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000, leaseLive: true });
    const before = await read(seeded);
    expect(await recheck(seeded.runId)).toEqual([]);
    const after = await read(seeded);
    expect(after.run.status).toBe("running");
    expect(after.coordinator).toEqual(before.coordinator);
    expect(after.issue.executionRunId).toBe(seeded.runId);
  }, 30_000);
});
