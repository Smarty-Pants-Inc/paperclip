import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, environmentLeases, environments,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { prepareConversationTurn } from "../agent-conversations.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../issue-queued-comment-queue.js";
import { requeueNativePreDispatchInput } from "./native-predispatch-input.js";
import { readStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { heartbeatService } from "../heartbeat.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { deferNativeControllerRecovery, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A conversation turn A waits on a warm owner that never hands its session over. A second message B is saved behind it
// while A holds the task. When A's wait ends at the bound, each of A's and B's messages must reach the task's next run
// exactly once, on the task's own session.
suite("a run whose wait on a warm owner ends at the bound", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-warm-owner-end-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "WOE",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** Waiter A holds the task; its message A is its owed input; message B is saved behind it. */
  async function waiterWithMessages(mode: "executor" | "refusal", options: { leaseLive?: boolean; otherRunHoldsLock?: boolean } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID(), ownerBootId = randomUUID(), ownBootId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: mode === "refusal" && !options.otherRunHoldsLock ? "blocked" : "in_progress", assigneeAgentId: agentId,
      conversationUserId: userId, conversationAgentId: agentId, conversationState: "active" } as typeof issues.$inferInsert);
    const say = async (body: string) => (await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body } as typeof issueComments.$inferInsert).returning())[0]!;
    const a = await say("Reply with A");
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", startedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented", wakeCommentId: a.id, wakeCommentIds: [a.id] },
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const since = new Date(Date.now() - WARM_OWNER_HANDOVER_TIMEOUT_MS - 60_000).toISOString();
    if (mode === "executor") {
      // The run's own resume claim is executing and re-enters the wait (deferNativeControllerRecovery ends it).
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", controllerBootId: ownBootId,
        recoveryHistory: [{ disposition: "same_run_resume", at: new Date().toISOString(), controllerBootId: ownBootId, controllerGeneration: 0,
          evidence: { waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBootId, since } } }] });
    } else {
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "issue",
        status: "claimed", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId, commentId: a.id } }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id }).where(eq(heartbeatRuns.id, runId));
      // Between re-checks, as deferNativeControllerRecovery left it; the task refuses the resume claim.
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
        nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "native_controller_recovery_waiting_for_owner", recoveryState: "resuming_session",
        ...(options.leaseLive ? { leaseOwner: "other-controller:resume:live", leaseExpiresAt: new Date(Date.now() + 600_000) } : {}),
        failureDetail: { originalFailureCode: "native_controller_recovery_waiting_for_owner", recoveryMode: "same_session_resume",
          providerSessionEstablished: false, providerEventsExist: false,
          waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBootId, since } } });
    }
    const otherRunId = randomUUID();
    if (options.otherRunHoldsLock) {
      // A scheduled retry of the task's earlier work holds the execution lock, as the stuck waiter's task showed.
      await db.insert(heartbeatRuns).values({ id: otherRunId, companyId, agentId, status: "scheduled_retry", runtimeMode: "native", nativeIssueId: issueId,
        issueId, contextSnapshot: { issueId }, invocationSource: "on_demand", scheduledRetryAt: new Date(Date.now() + 3_600_000) } as typeof heartbeatRuns.$inferInsert);
      await db.update(issues).set({ executionRunId: otherRunId }).where(eq(issues.id, issueId));
    }
    const b = await say("Reply with B");
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: b.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, commentId: b.id, wakeCommentId: b.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return { issueId, runId, ownerRunId, ownerBootId, otherRunId, a, b, heartbeat };
  }

  const nextRuns = (issueId: string, sourceRunId: string) => db.select().from(heartbeatRuns).where(and(
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${sourceRunId}`));

  /** The task's next runs: each message must be in exactly one of them. */
  const delivered = async (issueId: string, sourceRunId: string) => {
    const runs = await nextRuns(issueId, sourceRunId);
    return { runs, comments: runs.flatMap(run => (run.contextSnapshot as { wakeCommentIds?: string[] })?.wakeCommentIds ?? []).sort() };
  };
  const settleContinuation = async (heartbeat: ReturnType<typeof heartbeatService>) => {
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.resumeQueuedRuns();
  };
  const expectKeptSessionContinuation = async (f: Awaited<ReturnType<typeof waiterWithMessages>>, messages: string[]) => {
    const { runs, comments } = await delivered(f.issueId, f.runId);
    // Every message reaches the task's next run(s) exactly once.
    expect(comments).toEqual([...messages].sort());
    expect(runs.length).toBeGreaterThanOrEqual(1);
    const [first] = runs.sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime());
    expect(first.status).toBe("queued");
    expect(first.contextSnapshot).toMatchObject({ previousRunId: f.runId });
    expect(first.contextSnapshot).not.toHaveProperty("forceFreshSession");
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(hold.evidence).toMatchObject({ freshContinuation: { session: "kept", delivery: "saved_input", sourceRunId: f.runId,
      failureCode: "native_warm_owner_handover_timeout" } });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source.runnerProfileJson).toMatchObject({ sessionCheckpoint: { providerSessionId: "kept-provider-session" } });
    const wakes = await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`);
    expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  };

  it("executor end: A's and B's messages each reach the task's next run once, on the kept session", async () => {
    const f = await waiterWithMessages("executor");
    // The wait ends at the bound (deferNativeControllerRecovery), then the run's ordinary settlement. The reaper stands in
    // for the executor's failure write: it writes process_lost, the executor writes the run's own code.
    await expect(deferNativeControllerRecovery(db, { companyId, agentId, issueId: f.issueId, runId: f.runId,
      retryAt: new Date(Date.now() + 5_000), waitingForOwner: { runId: f.ownerRunId, controllerBootId: f.ownerBootId } }))
      .rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await db.update(heartbeatRuns).set({ errorCode: "native_warm_owner_handover_timeout" }).where(eq(heartbeatRuns.id, f.runId));
    // Occupy the agent's one execution slot so the queued input can be inspected before consumption.
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "running", startedAt: new Date() });
    await settleContinuation(f.heartbeat);
    await expectKeptSessionContinuation(f, [f.a.id, f.b.id]);
  }, 90_000);

  const expectSavedSource = async (f: Awaited<ReturnType<typeof waiterWithMessages>>) => {
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source.runnerProfileJson).toMatchObject({ sessionCheckpoint: { providerSessionId: "kept-provider-session" } });
    expect(source.contextSnapshot).toMatchObject({ wakeCommentIds: [f.a.id] });
    const ends = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId),
      eq(heartbeatRunEvents.eventType, "lifecycle"), sql`${heartbeatRunEvents.payload}->>'code' = 'native_warm_owner_handover_timeout'`));
    expect(ends).toHaveLength(1);
  };

  const waitingInput = async (issueId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));

  async function expectNextOpening(f: Awaited<ReturnType<typeof waiterWithMessages>>, later: string[]) {
    // The failed wake itself is not a delivery path. A must have a passive receipt even when
    // the lock moved and release recorded no continuation. A second release cannot duplicate it.
    const pending = await waitingInput(f.issueId);
    expect(pending.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).sort()).toEqual([f.a.id, ...later].sort());
    expect(pending.filter(wake => wake.payload?.preDispatchInputOnly)).toMatchObject([
      { runId: null, idempotencyKey: `continuous-unanswered:${f.runId}` },
    ]);
    await requeueNativePreDispatchInput(db, { companyId, id: f.runId });
    expect(await waitingInput(f.issueId)).toHaveLength(pending.length);

    // Once unblocked, or when the retry that holds the lock starts, prepare its real opening.
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const nextId = issue.executionRunId ?? randomUUID();
    if (issue.executionRunId) {
      await db.update(heartbeatRuns).set({ status: "running", responsibleUserId: userId }).where(eq(heartbeatRuns.id, nextId));
    } else {
      await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId,
        status: "running", runtimeMode: "native", responsibleUserId: userId, contextSnapshot: { issueId: f.issueId } });
      await db.update(issues).set({ status: "in_progress", executionRunId: nextId }).where(eq(issues.id, f.issueId));
    }
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, nextId));
    const opening = await prepareConversationTurn(db, next);
    expect(queuedCommentIdsFromRunContext(opening.context)).toEqual([f.a.id]);
  }

  const dumpState = async (f: Awaited<ReturnType<typeof waiterWithMessages>>) => ({
    run: (await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0],
    holds: (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).map(h => ({ cause: h.cause, status: h.status, outcome: h.outcome })),
    issue: (await db.select({ status: issues.status, executionRunId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId)))[0],
    wakes: (await waitingInput(f.issueId)).filter(w => !w.payload?.preDispatchInputOnly).map(w => ({ r: w.reason, s: w.status })),
    next: (await nextRuns(f.issueId, f.runId)).map(r => ({ s: r.status, ids: (r.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds })),
  });

  it("refusal end, task blocked by another decision: the lock is freed, the hold is recorded, and A, B and a later C stay saved", async () => {
    const f = await waiterWithMessages("refusal");
    // The boot-time recovery pass is the real caller of the resume claim (reapOrphanedRuns, unscoped).
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const [c] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Reply with C" } as typeof issueComments.$inferInsert).returning();
    await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: c.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: c.id, wakeCommentId: c.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await settleContinuation(f.heartbeat);
    const ended = await dumpState(f);
    expect(ended.run).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect(ended.issue).toEqual({ status: "blocked", executionRunId: null });
    // The task is blocked by someone else's decision: the hold records it, and nothing starts on it.
    expect(ended.holds).toEqual([{ cause: "native_continuation_requires_reconciliation", status: "resolved", outcome: "blocked" }]);
    expect(ended.next).toEqual([]);
    // B (saved before the end) and C (after it) wait, each once, with their messages; none was promoted or dropped.
    expect(ended.wakes).toHaveLength(2);
    expect(ended.wakes).toEqual(expect.arrayContaining([{ r: "issue_execution_deferred", s: "deferred_issue_execution" }, { r: "issue_commented", s: "deferred_issue_execution" }]));
    await expectNextOpening(f, [f.b.id, c.id]);
    await expectSavedSource(f);
    const [co] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(co).toMatchObject({ phase: "terminal_failure", leaseOwner: null, nextAttemptAt: null });
  }, 90_000);

  async function recoverPerRun(heartbeat: ReturnType<typeof heartbeatService>) {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await heartbeat.registerResidualRecoveryWork(coordinator, () => true).ready;
      expect(errors).toEqual([]);
    } finally {
      await coordinator.stop();
    }
  }

  it.each(["Stop", "provider turn"])("does not time out a waiter with a later %s", async (event) => {
    const f = await waiterWithMessages("refusal");
    if (event === "Stop") {
      await db.update(heartbeatRuns).set({ resultJson: { nativeCancellation: { scope: "issue", dispatchState: "pending" } } })
        .where(eq(heartbeatRuns.id, f.runId));
    } else {
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId: f.runId,
        eventType: "turn.started", stream: "system", level: "info", message: "Provider turn started" });
    }
    await recoverPerRun(f.heartbeat);
    const after = await dumpState(f);
    expect(after.run.status).toBe("running");
    expect(after.issue.executionRunId).toBe(f.runId);
    expect(after.next).toEqual([]);
  });

  it.each(["sweep", "per-run worker", "timer"])("refusal end via %s: another run keeps the task's lock and B stays saved behind it", async (path) => {
    const f = await waiterWithMessages("refusal", { otherRunHoldsLock: true });
    if (path === "sweep") {
      await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    } else if (path === "per-run worker") {
      await recoverPerRun(f.heartbeat);
    } else {
      f.heartbeat.scheduleNativeSessionResumeDispatch(f.runId, new Date());
      await vi.waitFor(async () => expect((await dumpState(f)).run.status).toBe("failed"), { timeout: 10_000 });
      await f.heartbeat.drainActiveRunExecutions();
    }
    await settleContinuation(f.heartbeat);
    const ended = await dumpState(f);
    expect(ended.run).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect(ended.issue).toEqual({ status: "in_progress", executionRunId: f.otherRunId });
    expect(ended.next).toEqual([{ s: "scheduled_retry", ids: undefined }]);
    expect(ended.wakes).toEqual([{ r: "issue_execution_deferred", s: "deferred_issue_execution" }]);
    await expectNextOpening(f, [f.b.id]);
    await expectSavedSource(f);
  }, 90_000);

  it.each(["another provider", "another generation"])("re-arms rather than dropping an opening from %s", async reason => {
    const f = await waiterWithMessages("refusal", { otherRunHoldsLock: true });
    if (reason === "another provider") {
      await db.update(agents).set({ adapterConfig: { provider: "codex" } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    } else {
      await db.update(issues).set({ conversationSessionGeneration: 1 }).where(and(eq(issues.companyId, companyId), eq(issues.id, f.issueId)));
    }
    const before = Date.now();
    try {
      await recoverPerRun(f.heartbeat);
      expect((await dumpState(f)).run.status).toBe("running");
      const [co] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
        eq(nativeRunFinalizations.runId, f.runId)));
      expect(co.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 25_000);
      expect((await waitingInput(f.issueId)).some(wake => wake.payload?.preDispatchInputOnly)).toBe(false);
    } finally {
      await db.update(agents).set({ adapterConfig: { provider: "pi_rpc" } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    }
  });

  it("keeps the reusable warm sandbox under stop-only cleanup if its plugin is unavailable", async () => {
    const f = await waiterWithMessages("refusal");
    const provider = "test-unavailable", pluginId = randomUUID(), providerLeaseId = randomUUID();
    const [environment] = await db.insert(environments).values({ name: "Warm", driver: "sandbox", config: { provider } }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      environmentId: environment.id, provider, providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { driver: "sandbox", provider, pluginId, sandboxProviderPlugin: true,
        reusableSandboxLease: { adapterType: "paperclip_runner" }, sandboxLeaseAcquisition: { outcome: "acquired" } } }).returning();
    await recoverPerRun(f.heartbeat);
    expect((await dumpState(f)).run.errorCode).toBe("native_warm_owner_handover_timeout");
    const [after] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, lease.id));
    // No provider is registered here. An unavailable stop must leave a durable stop-and-retain
    // intent for this exact allocation, never the ordinary release/destroy path.
    expect(readStopOnlyCleanup(after)).toMatchObject({ leaseId: lease.id, runId: f.runId, providerLeaseId, pluginId });
    expect(after.status).toBe("pending_cleanup");
  }, 30_000);

  it("never ends a waiter whose resume lease is live, whatever the task says", async () => {
    const f = await waiterWithMessages("refusal", { leaseLive: true });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source.status).toBe("running");
    expect((await nextRuns(f.issueId, f.runId))).toEqual([]);
  }, 90_000);
});
