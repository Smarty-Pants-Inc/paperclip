import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, environmentLeases, environments, agentTaskSessions,
  issueRelations, issueThreadInteractions, issueQuestionResponseDeliveries, controllerInstances, chatCompletionDeliveries, chatTaskHandoffs,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { createRunDispatch, WORKSPACE_BUSY_RETRY_REASON, WORKSPACE_BUSY_WAIT_KEY } from "../../modules/run-dispatch/index.js";
import { prepareConversationTurn } from "../agent-conversations.js";
import { claimFirstTurnQueuedInput } from "./first-turn-queued-input.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { materializeNativeInteractionResponses } from "./native-interaction-bridge.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { buildPaperclipWakePayload, createHeartbeatRunPreparation } from "../heartbeat/run-preparation.js";
import { documentAnnotationService } from "../document-annotations.js";
import { documentService } from "../documents.js";
import { chatCompletionDeliveryService, prepareChatCompletionTurn } from "../chat-completion-delivery.js";
import { createHeartbeatRunState, shouldResetTaskSessionForWake } from "../heartbeat/run-state.js";
import { issueService } from "../issues.js";
import { isVerifiedDependencyInteractionResponse } from "../queued-interaction-response.js";
import { promoteDeferredWorkIntentsAfterCommit } from "../work-intent-outbox.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../issue-queued-comment-queue.js";
import { requeueNativePreDispatchInput } from "./native-predispatch-input.js";
import { hasConfirmedSandboxStopAndRetain, readStopOnlyCleanup, settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { heartbeatService } from "../heartbeat.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { deferNativeControllerRecovery, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A conversation turn A waits on a warm owner that never hands its session over. A second message B is saved behind it
// while A holds the task. When A's wait ends at the bound, each of A's and B's messages must reach the task's next run
// exactly once, on the task's own session.
suite("a run whose wait on a warm owner ends at the bound", () => {
  let db!: ReturnType<typeof createDb>, peer!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-warm-owner-end-");
    db = createDb(temporary.connectionString);
    peer = createDb(temporary.connectionString);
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

  afterAll(async () => { await peer?.$client.end(); await db?.$client.end(); await temporary?.cleanup(); });

  const taskRow = (id: string) => and(eq(issues.companyId, companyId), eq(issues.id, id));
  const runRow = (id: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id));
  const taskHold = (id: string) => and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, id));

  type WaiterOptions = { leaseLive?: boolean; otherRunHoldsLock?: boolean; reset?: boolean; mutualWait?: boolean; peerSaving?: boolean };
  async function prepareWaiter(mode: "executor" | "refusal", options: WaiterOptions = {}) {
    const issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID(), ownerBootId = randomUUID(), ownBootId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: mode === "refusal" && !options.otherRunHoldsLock ? "blocked" : "in_progress", assigneeAgentId: agentId,
      conversationUserId: userId, conversationAgentId: agentId, conversationState: "active" } as typeof issues.$inferInsert);
    const say = async (body: string) => (await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body } as typeof issueComments.$inferInsert).returning())[0]!;
    const a = await say("Reply with A");
    const sessionId = randomUUID();
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionDisplayId: "kept-provider-session", sessionParamsJson: { sessionId } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", issueId, nativeIssueId: issueId,
      runtimeMode: "native", nativeSessionId: sessionId, status: "running", startedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented", wakeCommentId: a.id, wakeCommentIds: [a.id] },
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } } } });
    await db.update(issues).set({ executionRunId: runId }).where(taskRow(issueId));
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
      await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id }).where(runRow(runId));
      // Between re-checks, as deferNativeControllerRecovery left it; the task refuses the resume claim.
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, controllerBootId: ownBootId, phase: "retryable_failure",
        nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "native_controller_recovery_waiting_for_owner", recoveryState: "resuming_session",
        ...(options.leaseLive ? { leaseOwner: "other-controller:resume:live", leaseExpiresAt: new Date(Date.now() + 600_000) } : {}),
        failureDetail: { originalFailureCode: "native_controller_recovery_waiting_for_owner", recoveryMode: "same_session_resume",
          providerSessionEstablished: false, providerEventsExist: false,
          waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBootId, since } } });
    }
    if (mode === "refusal") {
      const lease = await seedReusableLease(runId, issueId);
      const ended = new Date(Date.now() - 12 * 60_000);
      // Separate controller connections, same allocation. An expired predecessor lease
      // is not proof that the peer finished saving its warm session.
      await peer.insert(heartbeatRuns).values({ id: ownerRunId, companyId, agentId, issueId, nativeIssueId: issueId,
        runtimeMode: "native", status: "succeeded", nativeSessionId: sessionId, createdAt: ended, finishedAt: ended,
        runnerProfileJson: { nativeExecutionInput: { session: { lifecyclePolicy: { mode: "warm" } } },
          sessionCheckpoint: { providerSessionId: "kept-provider-session" } } });
      await peer.insert(nativeRunFinalizations).values({ companyId, runId: ownerRunId, issueId, phase: "committed",
        controllerBootId: ownerBootId, leaseExpiresAt: ended });
      await peer.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: ownerRunId, environmentId: lease.environmentId,
        provider: lease.provider, providerLeaseId: lease.providerLeaseId, leasePolicy: "reuse_by_environment",
        status: "expired", acquiredAt: ended, releasedAt: ended, expiresAt: ended });
      if (!options.peerSaving) await recordWarmSessionOwnerClosed(peer, { companyId, runId: ownerRunId, controllerBootId: ownerBootId });
    }
    const otherRunId = randomUUID();
    if (options.otherRunHoldsLock) {
      // A scheduled retry of the task's earlier work holds the execution lock, as the stuck waiter's task showed.
      await db.insert(heartbeatRuns).values({ id: otherRunId, companyId, agentId, status: "scheduled_retry",
        ...(options.mutualWait ? {} : { runtimeMode: "native", nativeIssueId: issueId }),
        issueId, responsibleUserId: userId, invocationSource: "on_demand",
        scheduledRetryReason: options.mutualWait ? WORKSPACE_BUSY_RETRY_REASON : null,
        scheduledRetryAt: new Date(Date.now() + (options.mutualWait ? -1_000 : 3_600_000)),
        contextSnapshot: { issueId, ...(options.mutualWait ? { [WORKSPACE_BUSY_WAIT_KEY]: {
          key: `execution:${randomUUID()}`, holderRunId: runId, waitingSince: new Date().toISOString(),
          issueExecutionWorkspaceId: null, issueProjectWorkspaceId: null } } : {}) } });
      await db.update(issues).set({ executionRunId: otherRunId }).where(taskRow(issueId));
      if (options.mutualWait) {
        // The retry owns the task but cannot run until the waiter releases its workspace.
        const result = await createRunDispatch(db).promoteScheduledRetry({ companyId, runId: otherRunId });
        expect(result.outcome).toBe("not_promoted");
        const [parked] = await db.select().from(heartbeatRuns).where(runRow(otherRunId));
        expect(parked.scheduledRetryAt!.getTime()).toBeGreaterThan(Date.now());
      }
    }
    return { issueId, runId, ownerRunId, ownerBootId, ownBootId, otherRunId, sessionId, a, say, heartbeat: heartbeatService(db),
      reset: options.reset === true, mutualWait: options.mutualWait === true };
  }

  /** Waiter A holds the task; its message A is its owed input; message B is saved behind it. */
  async function waiterWithMessages(mode: "executor" | "refusal", options: WaiterOptions = {}) {
    const f = await prepareWaiter(mode, options);
    const { issueId, heartbeat } = f;
    const b = await f.say("Reply with B");
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: b.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, commentId: b.id, wakeCommentId: b.id, source: "issue.comment", wakeReason: "issue_commented",
        ...(options.reset ? { forceFreshSession: true } : {}) } });
    return { ...f, b };
  }

  const nextRuns = (issueId: string, sourceRunId: string) => db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${sourceRunId}`));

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
    const [hold] = await db.select().from(issueRecoveryActions).where(taskHold(f.issueId));
    expect(hold.evidence).toMatchObject({ freshContinuation: { session: "kept", delivery: "saved_input", sourceRunId: f.runId,
      failureCode: "native_warm_owner_handover_timeout" } });
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    expect(source.runnerProfileJson).toMatchObject({ sessionCheckpoint: { providerSessionId: "kept-provider-session" } });
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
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
    await db.update(heartbeatRuns).set({ errorCode: "native_warm_owner_handover_timeout" }).where(runRow(f.runId));
    // Occupy the agent's one execution slot so the queued input can be inspected before consumption.
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "running", startedAt: new Date() });
    await settleContinuation(f.heartbeat);
    await expectKeptSessionContinuation(f, [f.a.id, f.b.id]);
  }, 90_000);

  const expectSavedSource = async (f: Awaited<ReturnType<typeof waiterWithMessages>>) => {
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    expect(source.runnerProfileJson).toMatchObject({ sessionCheckpoint: { providerSessionId: "kept-provider-session" } });
    expect(source.contextSnapshot).toMatchObject({ wakeCommentIds: [f.a.id] });
    const ends = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, f.runId),
      eq(heartbeatRunEvents.eventType, "lifecycle"), sql`${heartbeatRunEvents.payload}->>'code' = 'native_warm_owner_handover_timeout'`));
    expect(ends).toHaveLength(1);
  };

  const waitingInput = async (issueId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));

  // Model the sandbox provider's acknowledgment at the external boundary only. The
  // release, stop-only claim, receipt validation and promotion are the real services.
  async function confirmStop(runId: string) {
    const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.heartbeatRunId, runId)));
    expect(readStopOnlyCleanup(lease)).toMatchObject({ leaseId: lease.id, runId, providerLeaseId: lease.providerLeaseId });
    const released = await settleStopOnlyCleanup(db, lease, { attemptId: String(lease.metadata?.pendingCleanupAttemptId),
      receipt: { providerLeaseId: lease.providerLeaseId, state: "stopped" } });
    expect(released && hasConfirmedSandboxStopAndRetain(released)).toBe(true);
    return released;
  }

  const slot = async () => (await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand",
    status: "running", startedAt: new Date() }).returning({ id: heartbeatRuns.id }))[0]!;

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

    const released = await confirmStop(f.runId);
    // The real worker claims the queued runs. Stop at executor entry to exercise the
    // production opening, prompt and seal without launching a provider in the test.
    let occupied = await slot();
    // Cleanup reoffers the saved comments immediately when the retry of the sandbox
    // stop succeeds. The board has not unblocked the task or released a different lock.
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    const before = await dumpState(f);
    await f.heartbeat.resumeRemoteStopComments(source);
    expect((await dumpState(f)).issue).toEqual(before.issue);
    expect((await nextRuns(f.issueId, f.runId)).filter(run => run.status === "queued")).toHaveLength(0);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    expect((await nextRuns(f.issueId, f.runId)).filter(run => run.status === "queued")).toHaveLength(0);
    const [issueWasHeld] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(runRow(f.otherRunId));
    if (f.mutualWait) {
      const result = await createRunDispatch(db).promoteScheduledRetry({ companyId, runId: f.otherRunId });
      expect(result.outcome).toBe("promoted");
    } else {
      if (issueWasHeld) {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), scheduledRetryAt: null }).where(runRow(f.otherRunId));
        await db.insert(nativeRunFinalizations).values({ companyId, issueId: f.issueId, runId: f.otherRunId, phase: "committed" });
      }
      await db.update(issues).set({ status: "in_progress", executionRunId: null }).where(taskRow(f.issueId));
    }
    await promoteDeferredWorkIntentsAfterCommit(db, { companyId, issueId: f.issueId, trigger: "lock_released" });
    const errors: unknown[] = [];
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: err => errors.push(err) });
    expect(errors).toEqual([]);
    await settleContinuation(f.heartbeat);
    if (!issueWasHeld) await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    // A joins the first opening: either the parked retry or B. C keeps its own turn.
    const preparation = createHeartbeatRunPreparation(db);
    const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    const delivered: string[] = [];
    const resetDecisions: boolean[] = [];
    const enter = async (id: string, expected: string[]) => {
      const [claimed] = await db.select().from(heartbeatRuns).where(runRow(id));
      expect(claimed.status).toBe("running");
      expect(claimed.startedAt).not.toBeNull();
      const [next] = await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: f.issueId }).where(runRow(id)).returning();
      const { context } = await prepareConversationTurn(db, next);
      expect(queuedCommentIdsFromRunContext(context)).toEqual(expected);
      // Explicit continuation runs get sessionIdBefore at execution, not at claim.
      const reset = shouldResetTaskSessionForWake(context);
      expect(reset).toBe(f.reset && expected.includes(f.b.id));
      resetDecisions.push(reset);
      const taskSession = await createHeartbeatRunState(db).getTaskSession(companyId, agentId, agent.adapterType, f.issueId);
      expect(taskSession).toMatchObject({ sessionDisplayId: "kept-provider-session", sessionParamsJson: { sessionId: f.sessionId } });
      const issue = await preparation.getIssueExecutionContext(companyId, f.issueId);
      const { paperclipWakePayload } = await prepareHeartbeatTaskContext(db, { run: next, agent,
        task: { issueRef: issue, issueContext: issue, context, taskSession },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
      const ids = paperclipWakePayload?.comments.map(comment => String(comment.id)) ?? [];
      expect(ids).toEqual(expected);
      delivered.push(...ids);
      await db.update(heartbeatRuns).set({ contextSnapshot: context }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, next.id)));
      expect(await claimFirstTurnQueuedInput(db, { companyId, issueId: f.issueId, agentId, runId: next.id })).toBeNull();
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId: next.id, eventType: "turn.accepted", stream: "system", level: "info", message: "Accepted" });
      await db.insert(nativeRunFinalizations).values({ companyId, runId: next.id, issueId: f.issueId, phase: "committed" });
      const [completed] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, next.id))).returning();
      await requeueNativePreDispatchInput(db, completed);
      await db.update(issues).set({ executionRunId: null }).where(and(taskRow(f.issueId), eq(issues.executionRunId, id)));
    };
    const turns = f.mutualWait ? [[f.a.id], [later[0]!], [later[1]!]] : [[f.a.id, later[0]!], [later[1]!]];
    for (const expected of turns) {
      const queued = (await nextRuns(f.issueId, f.runId)).filter(run => run.status === "queued");
      expect(queued).toHaveLength(1);
      const id = queued[0]!.id;
      let release!: () => void;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const attempts: string[] = [];
      const worker = heartbeatService(db, { beforeRunAttempt: async runId => { attempts.push(runId); await gate; } });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(runRow(occupied.id));
      try {
        await worker.resumeQueuedRunsForAgent(companyId, agentId);
        expect(attempts).toEqual([id]);
        await enter(id, expected);
      } finally {
        const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(runRow(id));
        if (current.status === "running") await worker.cancelRun(id, "Test stopped before provider launch");
        release();
        await worker.drainActiveRunExecutions();
      }
      occupied = await slot();
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    }
    expect(delivered).toEqual([f.a.id, ...later]);
    const remaining = await waitingInput(f.issueId);
    expect(remaining).toHaveLength(0);
    console.info("warm-owner-delivery-proof", JSON.stringify({ after: f.mutualWait ? "workspace retry" : issueWasHeld ? "lock transfer" : "unblock",
      countsABC: [f.a.id, ...later].map(id => delivered.filter(item => item === id).length), resetDecisions,
      pending: remaining.length, retained: released && hasConfirmedSandboxStopAndRetain(released) }));
  }

  const dumpState = async (f: Awaited<ReturnType<typeof prepareWaiter>>) => ({
    run: (await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(runRow(f.runId)))[0],
    holds: (await db.select().from(issueRecoveryActions).where(taskHold(f.issueId))).map(h => ({ cause: h.cause, status: h.status, outcome: h.outcome })),
    issue: (await db.select({ status: issues.status, executionRunId: issues.executionRunId }).from(issues).where(taskRow(f.issueId)))[0],
    wakes: (await waitingInput(f.issueId)).filter(w => !w.payload?.preDispatchInputOnly).map(w => ({ r: w.reason, s: w.status })),
    next: (await nextRuns(f.issueId, f.runId)).map(r => ({ s: r.status, ids: (r.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds })),
  });

  async function sendLaterMessage(f: Pick<Awaited<ReturnType<typeof prepareWaiter>>, "issueId" | "heartbeat">, reset = false) {
    const [c] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Reply with C" } as typeof issueComments.$inferInsert).returning();
    await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: c.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: c.id, wakeCommentId: c.id, source: "issue.comment", wakeReason: "issue_commented",
        ...(reset ? { forceFreshSession: true } : {}) } });
    return c;
  }

  async function boardBlock(issueId: string, action?: string) {
    await issueService(db).update(issueId, { status: "blocked", actorUserId: userId,
      ...(action ? { unblockDescriptor: { owner: "board" as const, action } } : {}) });
    expect(await db.select({ status: issues.status, execution: issues.executionRunId, checkout: issues.checkoutRunId })
      .from(issues).where(taskRow(issueId))).toEqual([{ status: "blocked", execution: null, checkout: null }]);
  }

  it.each([false, true])("a direct comment cannot overtake the board block between timeout and release (cleared pointers: %s)", async cleared => {
    const f = await prepareWaiter("refusal");
    const action = "Wait for the board to approve the change";
    if (cleared) {
      await db.update(issues).set({ status: "in_progress", checkoutRunId: f.runId }).where(taskRow(f.issueId));
      await boardBlock(f.issueId, action);
    }
    const block = async () => (await db.select({ status: issues.status, version: issues.statusVersion,
      descriptor: issues.unblockDescriptor, transition: issues.blockedTransitionAt, decision: issues.lastStatusDecisionId })
      .from(issues).where(taskRow(f.issueId)))[0]!;
    const before = await block();
    if (cleared) expect(before).toMatchObject({ descriptor: { owner: "board", action }, decision: null });
    await slot();
    let settle: Promise<void> | undefined;
    let laterId: string | undefined;
    try {
      // Pause the ordinary post-commit wake settlement, not the timeout transaction.
      await peer.transaction(async tx => {
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.runId, f.runId))).for("no key update");
        settle = recoverPerRun(f.heartbeat);
        await vi.waitFor(async () => expect((await dumpState(f)).run.status).toBe("failed"), { timeout: 10_000 });
        expect((await dumpState(f)).holds).toHaveLength(0);
        const c = await sendLaterMessage(f);
        laterId = c.id;
        expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
        expect((await waitingInput(f.issueId)).flatMap(w => queuedCommentIdsFromWakePayload(w.payload)).sort()).toEqual([f.a.id, c.id].sort());
      });
    } finally {
      await settle;
    }
    expect((await dumpState(f)).issue).toEqual({ status: "blocked", executionRunId: null });
    expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
    await confirmStop(f.runId);
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    await f.heartbeat.resumeRemoteStopComments(source);
    expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
    // A recent board block is not the failure's block. Run disposition while
    // the reply is still deferred, before anyone reopens the task.
    const [hold] = await db.select().from(issueRecoveryActions).where(taskHold(f.issueId));
    expect(hold.evidence).not.toHaveProperty("nativeFailureBlock");
    await settleContinuation(f.heartbeat);
    expect(await block()).toEqual(before);
    expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
    await issueService(db).update(f.issueId, { status: "in_progress", actorUserId: userId });
    await promoteDeferredWorkIntentsAfterCommit(db, { companyId, issueId: f.issueId, trigger: "lock_released" });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    expect(await nextRuns(f.issueId, f.runId)).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentId: laterId } }]);
  }, 30_000);

  it("releases the block the timeout itself wrote when its exact version is still current", async () => {
    const f = await prepareWaiter("refusal");
    await db.update(issues).set({ status: "in_progress" }).where(taskRow(f.issueId));
    const [dependency] = await db.insert(issues).values({ companyId, title: "Prerequisite", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: dependency.id, relatedIssueId: f.issueId, type: "blocks" });
    await slot();
    await recoverPerRun(f.heartbeat);
    const [hold] = await db.select().from(issueRecoveryActions).where(taskHold(f.issueId));
    const [blocked] = await db.select().from(issues).where(taskRow(f.issueId));
    expect(blocked.status).toBe("blocked");
    expect(hold.evidence.nativeFailureBlock).toEqual({ runId: f.runId, statusVersion: blocked.statusVersion });
    await confirmStop(f.runId);
    await db.update(issues).set({ status: "done" }).where(taskRow(dependency.id));
    await settleContinuation(f.heartbeat);
    expect((await dumpState(f)).issue.status).toBe("todo");
  }, 30_000);

  it.each(["before", "after"])("a workspace retry waits for reopen on a board block %s claim", async when => {
    const f = await waiterWithMessages("refusal", { otherRunHoldsLock: true, mutualWait: true });
    await recoverPerRun(f.heartbeat);
    await confirmStop(f.runId);
    const dispatch = createRunDispatch(db);
    expect((await dispatch.promoteScheduledRetry({ companyId, runId: f.otherRunId })).outcome).toBe("promoted");
    const [queued] = await db.select().from(heartbeatRuns).where(runRow(f.otherRunId));
    expect(queued).toMatchObject({ status: "queued", contextSnapshot: { workspaceBusyWait: { holderRunId: f.runId } } });
    if (when === "before") await boardBlock(f.issueId);
    const claims: string[] = [];
    const selected: string[] = [];
    const worker = heartbeatService(db, {
      beforeRunAttempt: async id => {
        claims.push(id);
        if (when === "after") await boardBlock(f.issueId);
      },
      beforeNativeRuntimeSelection: async id => {
        selected.push(id);
        await f.heartbeat.cancelRun(id, "Stop before provider launch");
      },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(claims).toEqual(when === "before" ? [] : [f.otherRunId]);
    expect(selected).toEqual([]);
    expect((await dumpState(f)).issue).toEqual({ status: "blocked", executionRunId: null });
    expect((await nextRuns(f.issueId, f.runId))).toMatchObject([{ id: f.otherRunId, status: "queued" }]);
    expect((await waitingInput(f.issueId)).flatMap(w => queuedCommentIdsFromWakePayload(w.payload)).sort()).toEqual([f.a.id, f.b.id].sort());
    await issueService(db).update(f.issueId, { status: "in_progress", actorUserId: userId });
    const reopened = heartbeatService(db, { beforeRunAttempt: async id => {
      claims.push(id);
      await f.heartbeat.cancelRun(id, "Stop after observing the reopened claim");
    } });
    await reopened.resumeQueuedRunsForAgent(companyId, agentId);
    await reopened.drainActiveRunExecutions();
    expect(claims).toEqual(when === "before" ? [f.otherRunId] : [f.otherRunId, f.otherRunId]);
  }, 30_000);

  it("a re-block just after the worker claim still prevents conversation preparation from reopening the task", async () => {
    const f = await prepareWaiter("refusal");
    await recoverPerRun(f.heartbeat);
    await settleContinuation(f.heartbeat);
    await confirmStop(f.runId);
    const occupied = await slot();
    await db.update(issues).set({ status: "in_progress", updatedAt: new Date() }).where(taskRow(f.issueId));
    await sendLaterMessage(f);
    const [reply] = await nextRuns(f.issueId, f.runId);
    expect(reply.status).toBe("queued");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(runRow(occupied.id));
    const claims: string[] = [];
    const selected: string[] = [];
    const worker = heartbeatService(db, {
      beforeRunAttempt: async id => {
        claims.push(id);
        await db.update(issues).set({ status: "blocked", updatedAt: new Date() }).where(taskRow(f.issueId));
      },
      beforeNativeRuntimeSelection: async id => {
        selected.push(id);
        await f.heartbeat.cancelRun(id, "Stop the test before provider launch");
      },
    });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(claims).toEqual([reply.id]);
    expect(selected).toEqual([]);
    expect((await dumpState(f)).issue).toEqual({ status: "blocked", executionRunId: null });
    expect(await nextRuns(f.issueId, f.runId)).toMatchObject([{ id: reply.id, status: "queued", wakeupRequestId: reply.wakeupRequestId }]);
    await db.update(issues).set({ status: "in_progress", updatedAt: new Date() }).where(taskRow(f.issueId));
    const reopened = heartbeatService(db, { beforeRunAttempt: async id => {
      claims.push(id);
      await f.heartbeat.cancelRun(id, "Stop after observing the reopened claim");
    } });
    await reopened.resumeQueuedRunsForAgent(companyId, agentId);
    await reopened.drainActiveRunExecutions();
    expect(claims).toEqual([reply.id, reply.id]);
  }, 30_000);

  it("a queued reply waits through a second board block, then becomes claimable on reopen", async () => {
    const f = await prepareWaiter("refusal");
    await recoverPerRun(f.heartbeat);
    await settleContinuation(f.heartbeat);
    await confirmStop(f.runId);
    const occupied = await slot();
    await db.update(issues).set({ status: "in_progress", updatedAt: new Date() }).where(taskRow(f.issueId));
    await sendLaterMessage(f);
    const [reply] = await nextRuns(f.issueId, f.runId);
    expect(reply.status).toBe("queued");
    await db.update(issues).set({ status: "blocked", updatedAt: new Date() }).where(taskRow(f.issueId));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(runRow(occupied.id));
    const starts: string[] = [];
    const worker = heartbeatService(db, { beforeRunAttempt: async id => {
      starts.push(id);
      await f.heartbeat.cancelRun(id, "Stop at observed executor entry");
    } });
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([]);
    expect((await dumpState(f)).issue).toEqual({ status: "blocked", executionRunId: null });
    expect((await nextRuns(f.issueId, f.runId))[0]).toMatchObject({ id: reply.id, status: "queued" });
    await db.update(issues).set({ status: "in_progress", updatedAt: new Date() }).where(taskRow(f.issueId));
    await worker.resumeQueuedRunsForAgent(companyId, agentId);
    await worker.drainActiveRunExecutions();
    expect(starts).toEqual([reply.id]);
  }, 30_000);

  it("cleanup reoffers the saved comment when the board has already reopened the task", async () => {
    const f = await waiterWithMessages("refusal");
    await recoverPerRun(f.heartbeat);
    await settleContinuation(f.heartbeat);
    await slot();
    await db.update(issues).set({ status: "in_progress" }).where(taskRow(f.issueId));
    await confirmStop(f.runId);
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    await f.heartbeat.resumeRemoteStopComments(source);
    const queued = await nextRuns(f.issueId, f.runId);
    expect(queued).toHaveLength(1);
    expect(queued[0]!.contextSnapshot).toMatchObject({ previousRunId: f.runId, wakeCommentId: f.b.id });
    expect(shouldResetTaskSessionForWake(queued[0]!.contextSnapshot)).toBe(false);
    expect((await waitingInput(f.issueId)).flatMap(w => queuedCommentIdsFromWakePayload(w.payload))).toEqual([f.a.id]);
  }, 30_000);

  it.each([
    { when: "before", reset: false }, { when: "before", reset: true },
    { when: "after", reset: false }, { when: "after", reset: true },
  ])("a first comment $when unblock waits for the board and honors reset=$reset", async ({ when, reset }) => {
    const f = await prepareWaiter("refusal");
    await recoverPerRun(f.heartbeat);
    await settleContinuation(f.heartbeat);
    await confirmStop(f.runId);
    await slot();
    if (when === "after") await db.update(issues).set({ status: "in_progress" }).where(taskRow(f.issueId));
    const c = await sendLaterMessage(f, reset);
    if (when === "before") {
      expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
      expect((await dumpState(f)).issue).toEqual({ status: "blocked", executionRunId: null });
      const saved = await waitingInput(f.issueId);
      expect(saved.flatMap(w => queuedCommentIdsFromWakePayload(w.payload)).sort()).toEqual([f.a.id, c.id].sort());
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
      expect(await nextRuns(f.issueId, f.runId)).toHaveLength(0);
      expect((await waitingInput(f.issueId)).map(w => w.id).sort()).toEqual(saved.map(w => w.id).sort());
      await db.update(issues).set({ status: "in_progress" }).where(taskRow(f.issueId));
      await promoteDeferredWorkIntentsAfterCommit(db, { companyId, issueId: f.issueId, trigger: "lock_released" });
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    }
    const queued = await nextRuns(f.issueId, f.runId);
    expect(queued).toHaveLength(1);
    expect(queued[0]!.contextSnapshot).toMatchObject({ previousRunId: f.runId, wakeCommentId: c.id });
    expect(shouldResetTaskSessionForWake(queued[0]!.contextSnapshot)).toBe(reset);
  }, 30_000);

  it.each([false, true])("refusal end, task blocked by another decision: the saved A, B, C reach the openings once after unblock (reset: %s)", async reset => {
    const f = await waiterWithMessages("refusal", { reset });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const c = await sendLaterMessage(f);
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
    const [co] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, f.runId)));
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
        .where(runRow(f.runId));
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
    const f = await waiterWithMessages("refusal", { otherRunHoldsLock: true, mutualWait: path === "per-run worker" });
    if (path === "sweep") {
      await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    } else if (path === "per-run worker") {
      await recoverPerRun(f.heartbeat);
    } else {
      f.heartbeat.scheduleNativeSessionResumeDispatch(f.runId, new Date());
      await vi.waitFor(async () => expect((await dumpState(f)).run.status).toBe("failed"), { timeout: 10_000 });
      await f.heartbeat.drainActiveRunExecutions();
    }
    if (!f.mutualWait) await settleContinuation(f.heartbeat);
    const ended = await dumpState(f);
    expect(ended.run).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect(ended.issue).toEqual({ status: "in_progress", executionRunId: f.otherRunId });
    expect(ended.next).toEqual([{ s: "scheduled_retry", ids: undefined }]);
    expect(ended.wakes).toEqual([{ r: "issue_execution_deferred", s: "deferred_issue_execution" }]);
    const c = await sendLaterMessage(f);
    await expectNextOpening(f, [f.b.id, c.id]);
    await expectSavedSource(f);
  }, 90_000);

  async function waitingChat() {
    const [chat] = await db.insert(issues).values({ companyId, title: "Waiting chat", status: "in_review", assigneeAgentId: agentId,
      responsibleUserId: userId, conversationUserId: userId, conversationAgentId: agentId, conversationState: "waiting" }).returning();
    return { issueId: chat.id, occupied: await slot(), heartbeat: heartbeatService(db) };
  }

  // Start with the actual queued wake and put its run at the refused owner wait.
  async function blockOpening(chat: Awaited<ReturnType<typeof waitingChat>>, id: string) {
    const issueId = chat.issueId;
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(runRow(chat.occupied.id));
    const [run] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), nativeIssueId: issueId,
      runtimeMode: "native", nativeSessionId: randomUUID(), runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { providerSessionId: "kept-provider-session" } } }).where(and(runRow(id), eq(heartbeatRuns.status, "queued"))).returning();
    await db.update(agentWakeupRequests).set({ status: "claimed" }).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.id, run.wakeupRequestId!)));
    const prepared = await prepareChatCompletionTurn(db, run);
    const { context } = await prepareConversationTurn(db, prepared);
    expect(context.conversationSessionGeneration).toBe(0);
    await db.insert(nativeRunFinalizations).values({ companyId, runId: id, issueId, phase: "retryable_failure", controllerBootId: randomUUID(),
      recoveryState: "resuming_session", failureCode: "native_controller_recovery_waiting_for_owner", nextAttemptAt: new Date(0),
      failureDetail: { recoveryMode: "same_session_resume", providerSessionEstablished: false, providerEventsExist: false,
        waitingForOwner: { runId: randomUUID(), controllerBootId: randomUUID(), since: new Date(Date.now() - WARM_OWNER_HANDOVER_TIMEOUT_MS - 1000).toISOString() } } });
    await boardBlock(issueId, "Wait for approval");
    return run;
  }

  async function reopenAndClaim(issueId: string, runId: string) {
    const [co] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.runId, runId)));
    expect(co.phase).toBe("retryable_failure");
    expect(co.nextAttemptAt!.getTime()).toBeGreaterThan(Date.now());
    await issueService(db).update(issueId, { status: "in_progress", actorUserId: userId });
    const claim = () => claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], now: co.nextAttemptAt! });
    expect((await claim()).map(c => c.runId)).toEqual([runId]);
    expect(await claim()).toEqual([]);
    return (await db.select().from(heartbeatRuns).where(runRow(runId)))[0]!;
  }

  it.each([false, true])("keeps an annotation question on its own run until reopen (also text: %s)", async mixed => {
    const chat = await waitingChat();
    const { issueId, heartbeat } = chat;
    const { document } = await documentService(db).upsertIssueDocument({ issueId, key: "plan", title: "Plan", format: "markdown", body: "One step" });
    const annotations = documentAnnotationService(db);
    const thread = await annotations.createThread(issueId, "plan", {
      baseRevisionId: document.latestRevisionId!, baseRevisionNumber: document.latestRevisionNumber,
      selector: { quote: { exact: "step", prefix: "One ", suffix: "" },
        position: { normalizedStart: 4, normalizedEnd: 8, markdownStart: 4, markdownEnd: 8 } }, body: "Check this step",
    }, { actorType: "agent", actorId: agentId, agentId });
    const annotation = thread.comments[0]!;
    const ask = () => annotations.setCommentReaction({ target: { kind: "issue", issueId, key: "plan" }, threadId: thread.id,
      commentId: annotation.id, reaction: "question", present: true, actor: { actorType: "user", actorId: userId, userId } });
    const request = await ask();
    expect(request.questionWakeRequestId).toBeTruthy();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: request.questionWakeRequestId! });
    const [receipt] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.id, request.questionWakeRequestId!)));
    expect(receipt.status).toBe("coalesced");
    const run = await blockOpening(chat, receipt.runId!);
    if (mixed) {
      const [text] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "More context" }).returning();
      await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || jsonb_build_object('wakeCommentId', ${text.id}::text)` })
        .where(runRow(run.id));
    }
    await recoverPerRun(heartbeat);
    const resumed = await reopenAndClaim(issueId, run.id);
    const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId: run.id, contextSnapshot: resumed.contextSnapshot! });
    expect(wake?.annotationDeltas).toMatchObject([{ id: annotation.id, threadId: thread.id,
      reaction: { name: "question", author: { type: "user", id: userId } } }]);
    expect((await ask()).questionWakeRequestId).toBeNull();
    expect(await waitingInput(issueId)).toHaveLength(0);
  }, 30_000);

  it("keeps a completion report with no comments resumable and a new reply behind the board block", async () => {
    const chat = await waitingChat();
    const { issueId, heartbeat } = chat;
    const [task] = await db.insert(issues).values({ companyId, title: "Completed handoff", status: "done", statusVersion: 2 }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id, conversationId: issueId, agentId, sessionGeneration: 0 });
    const [delivery] = await db.insert(chatCompletionDeliveries).values({ companyId, taskId: task.id, statusVersion: task.statusVersion,
      status: "pending", nextAttemptAt: new Date(0) }).returning();
    await chatCompletionDeliveryService(db, heartbeat).deliver(delivery.id);
    const [queued] = await db.select().from(chatCompletionDeliveries).where(and(eq(chatCompletionDeliveries.companyId, companyId),
      eq(chatCompletionDeliveries.id, delivery.id)));
    expect(queued.status).toBe("queued");
    const run = await blockOpening(chat, queued.targetRunId!);
    const occupied = await slot();
    const reply = () => sendLaterMessage({ issueId, heartbeat });
    let later: Awaited<ReturnType<typeof reply>> | undefined;
    // Send at the first post-commit opportunity, before cleanup can create a hold.
    await claimNativeSessionResumptions({ db, runIds: [run.id], runnerInstanceId: "worker", onEnded: async () => { later = await reply(); } });
    later ??= await reply();
    expect(await nextRuns(issueId, run.id)).toHaveLength(0);
    expect((await waitingInput(issueId)).flatMap(w => queuedCommentIdsFromWakePayload(w.payload))).toEqual([later.id]);
    const [blocked] = await db.select().from(issues).where(taskRow(issueId));
    expect(blocked).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for approval" } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(runRow(occupied.id));
    const resumed = await reopenAndClaim(issueId, run.id);
    expect(resumed.contextSnapshot?.chatCompletionDeliveryIds).toEqual([delivery.id]);
  }, 30_000);

  it("a verified card answer waiting behind a dependency keeps its original delivery path", async () => {
    const f = await waiterWithMessages("refusal");
    const issueId = f.issueId, interactionId = randomUUID();
    await db.update(issues).set({ status: "in_progress" }).where(taskRow(issueId));
    const [blocker] = await db.insert(issues).values({ companyId, title: "Prerequisite", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", resolvedAt: new Date(), resolvedByUserId: userId,
      payload: { version: 1, questions: [{ id: "color", prompt: "Color?", selectionMode: "single", required: true,
        allowOther: false, options: [{ id: "blue", label: "Blue" }, { id: "green", label: "Green" }] }] },
      result: { version: 1, answers: [{ questionId: "color", optionIds: ["blue"] }] } });
    await db.insert(issueQuestionResponseDeliveries).values({ companyId, issueId, interactionId, targetRunId: f.runId,
      status: "fallback_queued", deliveryMode: "wake_fallback", correlationId: randomUUID(), payloadSha256: "a".repeat(64) });
    const context = { issueId, conversationSessionGeneration: 0, mutation: "interaction", interactionId,
      interactionKind: "ask_user_questions", interactionStatus: "answered", source: "issue.interaction.respond" };
    await db.update(heartbeatRuns).set({ contextSnapshot: context }).where(runRow(f.runId));
    const wake = and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.runId, f.runId));
    await db.update(agentWakeupRequests).set({ payload: context, idempotencyKey: `question-response:${interactionId}` }).where(wake);
    expect(await isVerifiedDependencyInteractionResponse(db, { companyId, issueId, agentId, context })).toBe(true);
    expect((await issueService(db).getDependencyReadiness(issueId, db)).isDependencyReady).toBe(false);
    const before = Date.now();
    await recoverPerRun(f.heartbeat);
    const [run] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    expect(run).toMatchObject({ status: "running", contextSnapshot: { interactionId } });
    expect(await db.select().from(agentWakeupRequests).where(wake)).toMatchObject([{ status: "claimed", payload: { interactionId } }]);
    const [co] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, f.runId)));
    expect(co.nextAttemptAt!.getTime()).toBeGreaterThanOrEqual(before + 25_000);
    expect((await waitingInput(issueId)).some(w => w.payload?.preDispatchInputOnly)).toBe(false);
    await db.update(issues).set({ status: "done" }).where(taskRow(blocker.id));
    const claim = () => claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [f.runId], now: co.nextAttemptAt! });
    expect((await claim()).map(c => c.runId)).toEqual([f.runId]);
    expect(await claim()).toEqual([]);
    const [resumed] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    const responses = await materializeNativeInteractionResponses({ db, companyId, issueId, agentId, runId: resumed.id,
      interactionIds: [String(resumed.contextSnapshot?.interactionId)] });
    expect(responses.map(answer => answer.interactionId)).toEqual([interactionId]);
  }, 30_000);

  it.each(["another provider", "another generation", "a non-chat task", "an empty comment wake", "a spent receipt"])("re-arms rather than dropping an opening from %s", async reason => {
    const f = await waiterWithMessages("refusal", { otherRunHoldsLock: true });
    if (reason === "another provider") {
      await db.update(agents).set({ adapterConfig: { provider: "codex" } }).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    } else if (reason === "an empty comment wake") {
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented" } })
        .where(runRow(f.runId));
      await db.update(agentWakeupRequests).set({ payload: { issueId: f.issueId } }).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.runId, f.runId)));
    } else if (reason === "a spent receipt") {
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "issue", status: "completed", reason: "issue_commented",
        idempotencyKey: `continuous-unanswered:${f.runId}`, payload: { issueId: f.issueId }, finishedAt: new Date() });
    } else if (reason === "a non-chat task") {
      await db.update(issues).set({ conversationUserId: null, conversationAgentId: null, conversationState: null }).where(taskRow(f.issueId));
    } else {
      await db.update(issues).set({ conversationSessionGeneration: 1 }).where(taskRow(f.issueId));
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

  async function seedReusableLease(runId: string, issueId: string) {
    const provider = "test-unavailable", pluginId = randomUUID(), providerLeaseId = randomUUID();
    const [environment] = await db.insert(environments).values({ name: `Warm ${runId}`, driver: "sandbox", config: { provider } }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
      environmentId: environment.id, provider, providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { driver: "sandbox", provider, pluginId, sandboxProviderPlugin: true,
        reusableSandboxLease: { adapterType: "paperclip_runner" }, sandboxLeaseAcquisition: { outcome: "resumed" } } }).returning();
    return lease;
  }

  it("does not stop a peer’s reusable sandbox while its completed turn is still saving", async () => {
    const f = await waiterWithMessages("refusal", { peerSaving: true });
    const leaseExpiresAt = new Date(Date.now() + 60_000);
    await peer.insert(controllerInstances).values({ bootId: f.ownerBootId, processSpace: "saving", pid: 101, leaseExpiresAt });
    await db.insert(controllerInstances).values({ bootId: f.ownBootId, processSpace: "waiting", pid: 102, leaseExpiresAt });
    const currentLease = async () => (await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.heartbeatRunId, f.runId))))[0]!;
    const before = await currentLease();
    // Neither a lapsed run lease nor a different controller's close can authorize a stop.
    await recordWarmSessionOwnerClosed(db, { companyId, runId: f.ownerRunId, controllerBootId: f.ownBootId });
    await recoverPerRun(f.heartbeat);
    expect(await currentLease()).toEqual(before);
    expect((await dumpState(f)).run.status).toBe("running");
    const own = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, f.runId));
    const [waiting] = await db.select().from(nativeRunFinalizations).where(own);
    expect(waiting.nextAttemptAt!.getTime()).toBeGreaterThan(Date.now());
    await recordWarmSessionOwnerClosed(peer, { companyId, runId: f.ownerRunId, controllerBootId: f.ownerBootId });
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1) }).where(own);
    await recoverPerRun(f.heartbeat);
    expect(readStopOnlyCleanup(await currentLease())).toMatchObject({ leaseId: before.id, runId: f.runId });
    expect((await dumpState(f)).run.errorCode).toBe("native_warm_owner_handover_timeout");
  }, 30_000);

  it("keeps the reusable warm sandbox under stop-only cleanup if its plugin is unavailable", async () => {
    const f = await waiterWithMessages("refusal");
    const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.heartbeatRunId, f.runId)));
    await recoverPerRun(f.heartbeat);
    expect((await dumpState(f)).run.errorCode).toBe("native_warm_owner_handover_timeout");
    const [after] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, lease.id)));
    // No provider is registered here. An unavailable stop must leave a durable stop-and-retain
    // intent for this exact allocation, never the ordinary release/destroy path.
    expect(readStopOnlyCleanup(after)).toMatchObject({ leaseId: lease.id, runId: f.runId,
      providerLeaseId: lease.providerLeaseId, pluginId: lease.metadata?.pluginId });
    expect(after.status).toBe("pending_cleanup");
  }, 30_000);

  it("never ends a waiter whose resume lease is live, whatever the task says", async () => {
    const f = await waiterWithMessages("refusal", { leaseLive: true });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const [source] = await db.select().from(heartbeatRuns).where(runRow(f.runId));
    expect(source.status).toBe("running");
    expect((await nextRuns(f.issueId, f.runId))).toEqual([]);
  }, 90_000);
});
