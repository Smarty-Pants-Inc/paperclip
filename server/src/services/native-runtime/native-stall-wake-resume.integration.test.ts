import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, issueRecoveryActions, issueRelations, issues,
  nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createPostgresRunDispatchAdapter } from "../../modules/run-dispatch/adapters/postgres.js";
import { reserveRunBudget } from "../budget-reservations.js";
import { heartbeatService } from "../heartbeat.js";
import { issueService } from "../issues.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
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
    // Stop after checkout at a deliberately unregistered sandbox provider, before any outside work.
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "test-no-lease" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Waiter", responsibleUserId: "test-board",
      status: input.status, assigneeAgentId: agentId }).returning();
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
    // Each resource retry may have its own system receipt, even if a person requested the original wake.
    const retryContext = (retryOfRunId: string) => ({ ...context, wakeReason: "bounded_transient_heartbeat_retry",
      retryReason: "transient_failure", retryOfRunId });
    const retryWake = async () => (await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "bounded_transient_heartbeat_retry", status: "claimed", requestedByActorType: "system",
      payload: { issueId } }).returning())[0]!.id;
    let parentId: string | null = null;
    if (input.retryChain) {
      const rootId = randomUUID();
      parentId = randomUUID();
      const failed = { companyId, agentId, issueId, nativeIssueId: issueId, status: "failed", runtimeMode: "native",
        invocationSource: "automation", finishedAt: new Date() };
      await db.insert(heartbeatRuns).values({ ...failed, id: rootId, wakeupRequestId: wakeRequest!.id, contextSnapshot: context });
      await db.insert(heartbeatRuns).values({ ...failed, id: parentId, retryOfRunId: rootId, wakeupRequestId: await retryWake(), contextSnapshot: retryContext(rootId) });
    }
    const { row, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: agentId });
    const nativeSessionId = randomUUID(), runnerInstanceId = randomUUID();
    const nativeExecutionInput = buildNativeExecutionInput({ companyId, agentId, issue, runId, normalizedSessionId: nativeSessionId,
      taskPrompt: "Review the stalled child.", workspace: { id: runId, cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: row.id, sha256: row.canonicalSha256, schemaVersion: row.schemaVersion, contract },
      runtimeContext: nativeRuntimeContextFixture() });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeSessionId,
      runnerInstanceId, completionContractId: row.id, completionContractSha256: row.canonicalSha256,
      ...(parentId ? { retryOfRunId: parentId, wakeupRequestId: await retryWake(), contextSnapshot: retryContext(parentId) }
        : { wakeupRequestId: wakeRequest!.id, contextSnapshot: context }),
      nativeIssueId: issueId, issueId, scopeKind: "issue", invocationSource: "automation",
      runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(Date.now() - 1_000), failureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryState: "resuming_session",
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        providerSessionEstablished: false, providerEventsExist: false,
        waitingForOwner: { runId: ownerRunId, controllerBootId: randomUUID(), since: new Date(Date.now() - 2 * 60_000).toISOString() } } });
    return { companyId, agentId, issueId, runId, stalledId, actionId, nativeSessionId, runnerInstanceId, contract, row };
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

  it("uses ordinary admission once the blocker is done and the waiter is ready", async () => {
    const { runId } = await waiter({ status: "todo", wake: "stall", blockerDone: true, stallOpen: false });
    expect((await recheck(runId)).map(claim => claim.runId)).toEqual([runId]);
  });

  it.each(["removed dependency", "different dependency", "separate action"] as const)("refuses a still-stalled child with a %s", async change => {
    const { companyId, issueId, stalledId, runId } = await waiter({ status: "blocked", wake: "stall" });
    await db.update(issues).set({ parentId: issueId }).where(eq(issues.id, stalledId));
    const otherId = randomUUID();
    await db.insert(issues).values({ id: otherId, companyId, title: "Different blocker", status: "todo", responsibleUserId: "test-board" });
    await issueService(db).update(issueId, { actorUserId: "test-board", ...(change === "separate action"
      ? { unblockDescriptor: { owner: "board" as const, action: "Wait for the board." } }
      : { blockedByIssueIds: change === "different dependency" ? [otherId] : [] }) });
    expect(await recheck(runId)).toEqual([]);
    expect((await coordinator(runId)).phase).toBe("retryable_failure");
  });

  it.each(["before claim", "after claim", "parked after claim", "dependency kept", "child finished"] as const)("checks the parent's decision before dispatch: %s", async when => {
    const { issueId, stalledId, runId } = await waiter({ status: "blocked", wake: "stall" });
    await db.update(issues).set({ parentId: issueId }).where(eq(issues.id, stalledId));
    const blockedTransitionAt = new Date(Date.now() - 60_000), blockedOwnerNotifiedAt = new Date();
    await db.update(issues).set({ blockedTransitionAt, blockedOwnerNotifiedAt }).where(eq(issues.id, issueId));
    const unblockDescriptor = { owner: "board" as const, action: "Wait for a separate decision." };
    const boardEdit = () => issueService(db).update(issueId, { actorUserId: "test-board",
      ...(when === "dependency kept" ? {} : { blockedByIssueIds: [] }),
      ...(when === "parked after claim" ? { status: "backlog" } : { unblockDescriptor }) });
    if (when === "before claim") await boardEdit();
    const attempts: string[] = [];
    const heartbeat = heartbeatService(db, { runtimeEnv: {}, beforeRunAttempt: async id => {
      if (when === "child finished") await db.update(issues).set({ status: "done" }).where(eq(issues.id, stalledId));
      else if (when !== "before claim") await boardEdit();
      attempts.push(id);
    } });
    const due = new Date();
    try {
      heartbeat.scheduleNativeSessionResumeDispatch(runId, due);
      // The worker either dispatched this run or re-armed its refused wait.
      await expect.poll(async () => attempts.length > 0 || ((await coordinator(runId)).nextAttemptAt?.getTime() ?? 0) > due.getTime(),
        { timeout: 15_000 }).toBe(true);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
    const [parent] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect((await issueService(db).getDependencyReadiness(issueId)).unresolvedBlockerIssueIds).toEqual(when === "dependency kept" ? [stalledId] : []);
    expect(parent).toMatchObject({ startedAt: null, checkoutRunId: null, ...(when === "parked after claim"
      ? { status: "backlog" } : { status: "blocked", unblockDescriptor: when === "child finished" ? null : unblockDescriptor,
        blockedTransitionAt, blockedOwnerNotifiedAt }) });
    expect(attempts).toEqual(when === "before claim" ? [] : [runId]);
    if (when !== "before claim") {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if (when === "child finished") {
        // No edit to the parent: a checkout conflict alone must not retire the stall wake.
        expect(run.resultJson).toMatchObject({ failureCause: "lease_acquire_failed" });
        return;
      }
      // A superseded attempt stops before even acquiring the sandbox, not at the provider boundary.
      expect(run).toMatchObject({ status: "cancelled", errorCode: "stall_resume_superseded" });
      expect(run.resultJson?.failureCause).toBeUndefined();
      expect(run.usageJson?.budgetDispatch).toBeUndefined();
      expect(parent.executionRunId).toBeNull();
      expect(await coordinator(runId)).toMatchObject({ phase: "terminal_failure", leaseOwner: null, nextAttemptAt: null });
      expect(await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
        .where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
    }
  }, 30_000);

  it.each(["unchanged", "new action", "own checkout", "later version"] as const)("rechecks the stall under the provider dispatch lock: %s", async change => {
    const checkedOut = change === "own checkout" || change === "later version";
    const edited = change === "new action" || change === "later version";
    const { companyId, issueId, runId, agentId } = await waiter({ status: checkedOut ? "todo" : "blocked", wake: "stall", blockerDone: checkedOut });
    const [claim] = await recheck(runId);
    if (checkedOut) await issueService(db).checkout(issueId, agentId, ["todo"], runId);
    const reservation = await reserveRunBudget(db, companyId, runId, null, {}, claim.leaseOwner);
    if (change === "new action") await issueService(db).update(issueId, { actorUserId: "test-board",
      unblockDescriptor: { owner: "board", action: "Hold for the board." } });
    if (change === "later version") {
      // Exercise the status trigger directly to isolate the version check: leave the
      // same checkout in place, unlike a board edit which also drops that lock.
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
      await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(task).toMatchObject({ checkoutRunId: runId, statusVersion: 3 });
    }
    let dispatched = false;
    const gate = await createPostgresRunDispatchAdapter(db).dispatchResolvedInteractionIfCurrent({ companyId, runId,
      reservationId: reservation.id, recoveryLeaseOwner: claim.leaseOwner, expectedStatus: "running", now: new Date(),
      enforceContinuationOwnership: false, dispatch: async () => { dispatched = true; } });
    expect(dispatched).toBe(!edited);
    expect(gate.dispatched).toBe(!edited);
    if (edited) {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run).toMatchObject({ status: "cancelled", errorCode: "stall_resume_superseded" });
      expect(run.usageJson?.budgetDispatch).not.toHaveProperty("handedOffAt");
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(task).toMatchObject({ executionRunId: null, checkoutRunId: null });
    }
  });

  it("keeps Done after the ready waiter's own todo checkout advances the issue version once", async () => {
    const { companyId, agentId, issueId, runId, nativeSessionId, runnerInstanceId, contract, row } =
      await waiter({ status: "todo", wake: "stall", blockerDone: true, stallOpen: false });
    const [claim] = await recheck(runId);
    const checkedOut = await issueService(db).checkout(issueId, agentId, ["todo"], runId);
    expect(checkedOut).toMatchObject({ status: "in_progress", checkoutRunId: runId, statusVersion: 1 });
    const store = new NativeRunCoordinatorStore(db, { companyId, agentId, issueId, runId, normalizedSessionId: nativeSessionId,
      runnerSourceInstanceId: runnerInstanceId, completionContractId: row.id, completionContractSha256: row.canonicalSha256,
      completionContractRevision: contract.revision, completionContractCriterionIds: contract.criteria.map(c => c.id) });
    const ref = `task:${issueId}`;
    await store.completeRun({ result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Review complete.",
      completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
        criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied" as const, evidenceRefs: [ref] })), remainingWork: [] },
      evidence: [{ ref }], verification: [{ commandOrCheck: "review", status: "passed", detail: "Checked", artifactRef: ref }],
      attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "done" } });
    await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null })
      .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner)));
    expect((await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true }))?.phase).toBe("committed");
    const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(after.status).toBe("done");
  });

  it.each(["unchanged", "new action", "new action without dependency"] as const)("settles the resumed agent's blocker against the decision at claim: %s", async edit => {
    const edited = edit !== "unchanged";
    const { companyId, agentId, issueId, runId, nativeSessionId, runnerInstanceId, contract, row } =
      await waiter({ status: "blocked", wake: "stall", retryChain: true });
    const [claim] = await recheck(runId);
    expect(claim?.runId).toBe(runId);
    const action = { owner: "board" as const, action: "Wait for a separate approval." };
    if (edited) await issueService(db).update(issueId, { actorUserId: "test-board", unblockDescriptor: action,
      ...(edit === "new action without dependency" ? { blockedByIssueIds: [] } : {}) });
    const [before] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(before.executionRunId).toBe(runId);
    const store = new NativeRunCoordinatorStore(db, { companyId, agentId, issueId, runId, normalizedSessionId: nativeSessionId,
      runnerSourceInstanceId: runnerInstanceId, completionContractId: row.id, completionContractSha256: row.canonicalSha256,
      completionContractRevision: contract.revision, completionContractCriterionIds: contract.criteria.map(c => c.id) });
    const unblockAction = "Follow up with the stalled dependency.";
    await store.completeRun({ result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked", summary: unblockAction,
      completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
        criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "not_satisfied" as const, evidenceRefs: [] })),
        remainingWork: [{ description: unblockAction, blocksCompletion: true }] },
      blocker: { owner: { kind: "agent", name: "Chat agent" }, scope: edit === "new action without dependency" ? "current_track" : "task_wide",
        reasonCode: "work_incomplete", unblockAction },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "blocked" } });
    await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null })
      .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner)));
    for (let pass = 0; pass < 2; pass++) {
      expect((await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true }))?.phase).toBe("committed");
      const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(after).toMatchObject({ status: "blocked", unblockDescriptor: edited ? action : { owner: { agentId }, action: unblockAction } });
      if (edited) expect(after).toMatchObject({ statusVersion: before.statusVersion, lastStatusDecisionId: before.lastStatusDecisionId,
        blockedTransitionAt: before.blockedTransitionAt, blockedOwnerNotifiedAt: before.blockedOwnerNotifiedAt });
    }
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decision.decisionJson).toMatchObject({ statusAction: edited ? "preserve" : "blocked" });
  });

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
