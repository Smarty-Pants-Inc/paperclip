import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, issueRecoveryActions, issueRelations, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A stalled blocker wakes its waiter (issue_blocker_stalled) on purpose while the blocker is still open, so the assignee
// can re-delegate, escalate or block. When that run then waits for a warm owner, its resume claim was refused on the same
// open blocker (and on the task's blocked status), so the run held its lock, workspace and a running row until the
// blocker closed. The resume admission applies the exception the start did: a run whose wake is a stall wake that still
// verifies against server state resumes; one that no longer verifies, or never was one, is refused as before.
describe("a stall wake's run that waits for a warm owner", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-stall-wake-resume-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };

  /**
   * The waiter's run waits on a warm owner (2 min in), its re-check due. The waiter task has an open blocker S, whose
   * stall is the current recovery action; `wake` shapes the run's own context.
   */
  async function waiter(input: { status: string; wake: "stall" | "stall_of_unrelated_issue" | "assigned"; stallOpen?: boolean;
    blockerDone?: boolean; wakeBy?: "system" | "user"; retryChain?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    const stalledId = randomUUID(), unrelatedId = randomUUID(), actionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stall wake", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Waiter", responsibleUserId: "test-board", status: input.status, assigneeAgentId: agentId });
    await db.insert(issues).values({ id: stalledId, companyId, title: "Stalled blocker", responsibleUserId: "test-board", status: input.blockerDone ? "done" : "blocked" });
    await db.insert(issues).values({ id: unrelatedId, companyId, title: "Unrelated", responsibleUserId: "test-board", status: "blocked" });
    await db.insert(issueRelations).values({ companyId, issueId: stalledId, relatedIssueId: issueId, type: "blocks" });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: stalledId, kind: "active_run_watchdog", cause: "stalled_blocker",
      fingerprint: `stall:${actionId}`, status: input.stallOpen === false ? "cancelled" : "active", ownerType: "board",
      outcome: input.stallOpen === false ? "cancelled" : null, nextAction: "Decide." } as typeof issueRecoveryActions.$inferInsert);
    const stall = { stalledIssueId: input.wake === "stall_of_unrelated_issue" ? unrelatedId : stalledId, recoveryAction: { id: actionId } };
    const context = input.wake === "assigned"
      ? { issueId, wakeReason: "issue_assigned" }
      : { issueId, wakeReason: "issue_blocker_stalled", dependencyBlockedInteraction: true, blockerStall: stall };
    const [wakeRequest] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: input.wake === "assigned" ? "issue_assigned" : "issue_blocker_stalled", status: "claimed",
      requestedByActorType: input.wakeBy ?? "system", requestedByActorId: input.wakeBy === "user" ? "test-board" : "blocker-stall-wakeups",
      payload: { issueId } } as typeof agentWakeupRequests.$inferInsert).returning();
    // Resource retries copy the stall context, not the original reason or receipt. Only the root has the wake.
    const retryContext = (retryOfRunId: string) => ({ ...context, wakeReason: "bounded_transient_heartbeat_retry",
      retryReason: "transient_failure", retryOfRunId });
    let parentId: string | null = null;
    if (input.retryChain) {
      const rootId = randomUUID();
      parentId = randomUUID();
      const failed = { companyId, agentId, issueId, nativeIssueId: issueId, status: "failed", runtimeMode: "native",
        invocationSource: "automation", finishedAt: new Date() };
      await db.insert(heartbeatRuns).values({ ...failed, id: rootId, wakeupRequestId: wakeRequest!.id, contextSnapshot: context });
      await db.insert(heartbeatRuns).values({ ...failed, id: parentId, retryOfRunId: rootId, contextSnapshot: retryContext(rootId) });
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      ...(parentId ? { retryOfRunId: parentId, contextSnapshot: retryContext(parentId) } : { wakeupRequestId: wakeRequest!.id, contextSnapshot: context }),
      nativeIssueId: issueId, issueId, scopeKind: "issue", invocationSource: "automation",
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(Date.now() - 1_000), failureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryState: "resuming_session",
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        providerSessionEstablished: false, providerEventsExist: false,
        waitingForOwner: { runId: ownerRunId, controllerBootId: randomUUID(), since: new Date(Date.now() - 2 * 60_000).toISOString() } } });
    return { companyId, agentId, issueId, runId, stalledId, actionId };
  }

  /** The live-recovery worker's per-run re-check. */
  const recheck = (runId: string, now = new Date()) => claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const coordinator = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;

  it.each(["blocked", "todo"])("resumes its session while the stall verifies and the task is %s with the blocker open", async status => {
    const seeded = await waiter({ status, wake: "stall" });
    const claims = await recheck(seeded.runId);
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
    expect(run.status).toBe("running");
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
    expect((await coordinator(seeded.runId)).phase).toBe("observed");
  }, 30_000);

  it.each(["system", "user"] as const)("checks the %s wake at the root of two retries, not just the copied stall", async wakeBy => {
    const { runId } = await waiter({ status: "blocked", wake: "stall", wakeBy, retryChain: true });
    const claims = await recheck(runId);
    expect(claims.map(claim => claim.runId)).toEqual(wakeBy === "system" ? [runId] : []);
    expect((await coordinator(runId)).phase).toBe(wakeBy === "system" ? "observed" : "retryable_failure");
  });

  it("refuses the former action even when a newer stall on the same blocker is current", async () => {
    const { companyId, stalledId, actionId, runId } = await waiter({ status: "todo", wake: "stall" });
    // A board-owned resolved/blocked action on a blocked task still verifies until superseded.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      createdAt: new Date(Date.now() - 60_000) }).where(eq(issueRecoveryActions.id, actionId));
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: stalledId, kind: "active_run_watchdog",
      cause: "stalled_blocker", fingerprint: randomUUID(), status: "active", ownerType: "board", nextAction: "Decide again." });
    expect(await recheck(runId)).toEqual([]);
    expect((await coordinator(runId)).phase).toBe("retryable_failure");
  });

  it("refuses a reassigned task, then checks the current assignee again when the waiter is due", async () => {
    const { companyId, issueId, runId, agentId } = await waiter({ status: "blocked", wake: "stall" });
    const [other] = await db.insert(agents).values({ companyId, name: "New owner", adapterType: "paperclip_runner" }).returning();
    await db.update(issues).set({ assigneeAgentId: other.id }).where(eq(issues.id, issueId));
    const now = new Date();
    expect(await recheck(runId, now)).toEqual([]);
    const due = new Date(now.getTime() + 30_000);
    expect(await coordinator(runId)).toMatchObject({ phase: "retryable_failure", nextAttemptAt: due });
    await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    expect((await recheck(runId, due)).map(claim => claim.runId)).toEqual([runId]);
  });

  it("does not claim the same stall twice on a second pass", async () => {
    const { runId } = await waiter({ status: "blocked", wake: "stall" });
    expect((await recheck(runId)).map(claim => claim.runId)).toEqual([runId]);
    const first = await coordinator(runId);
    expect(first.phase).toBe("observed");
    expect(await recheck(runId)).toEqual([]);
    expect(await coordinator(runId)).toEqual(first);
  });

  it("control: an ordinary run whose blocker is closed takes its claim, so the fixture itself is sound", async () => {
    const seeded = await waiter({ status: "in_progress", wake: "assigned", blockerDone: true });
    expect((await recheck(seeded.runId)).map(claim => claim.runId)).toEqual([seeded.runId]);
  }, 30_000);

  it("is refused as before once the stall no longer verifies (the purpose of the wake is gone)", async () => {
    const seeded = await waiter({ status: "blocked", wake: "stall", stallOpen: false });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await coordinator(seeded.runId)).phase).toBe("retryable_failure");
  }, 30_000);

  it("is refused when its context names a stall of an issue that does not block the task", async () => {
    const seeded = await waiter({ status: "blocked", wake: "stall_of_unrelated_issue" });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await coordinator(seeded.runId)).phase).toBe("retryable_failure");
  }, 30_000);

  it("is refused when a person's wake only claims to be a stall wake", async () => {
    const seeded = await waiter({ status: "blocked", wake: "stall", wakeBy: "user" });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await coordinator(seeded.runId)).phase).toBe("retryable_failure");
  }, 30_000);

  it("is refused for an ordinary run on a blocked task with an open blocker", async () => {
    const seeded = await waiter({ status: "blocked", wake: "assigned" });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await coordinator(seeded.runId)).phase).toBe("retryable_failure");
  }, 30_000);

  it("is refused for an ordinary run on a todo task with an open blocker", async () => {
    const seeded = await waiter({ status: "todo", wake: "assigned" });
    expect(await recheck(seeded.runId)).toEqual([]);
    expect((await coordinator(seeded.runId)).phase).toBe("retryable_failure");
  }, 30_000);

  it("never resumes a stall wake's run on a finished task", async () => {
    const seeded = await waiter({ status: "done", wake: "stall" });
    expect(await recheck(seeded.runId)).toEqual([]);
  }, 30_000);
});
