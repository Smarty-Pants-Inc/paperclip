import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  activityLog, agentTaskSessions, agentWakeupRequests, agents, authUsers, companies,
  companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("restart recovery of a task with a kept native conversation", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID(), commenter = randomUUID();
  let sessionMetadata: Record<string, unknown>;
  const noProviderWork = () => heartbeatService(db, { nativeSessionBackendFactory: () => {
    throw new Error("no provider work in this test");
  } });

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("restart-recovery-kept-conversation-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values([
      { id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() },
      { id: commenter, name: "Commenter", email: `${commenter}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() },
    ]);
    await db.insert(companies).values({ id: companyId, name: "Restart recovery", issuePrefix: "RRK",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values([
      { companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: commenter, principalType: "user", status: "active", membershipRole: "member" },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner agent", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    // One real preparation records the configuration metadata a saved session carries.
    const bootstrapIssueId = randomUUID();
    await db.insert(issues).values({ id: bootstrapIssueId, companyId, title: "First task", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: bootstrapIssueId,
      sessionParamsJson: { sessionId: randomUUID() } });
    const heartbeat = noProviderWork();
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: bootstrapIssueId }, contextSnapshot: { issueId: bootstrapIssueId, taskId: bootstrapIssueId } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [prepared] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.taskKey, bootstrapIssueId)));
    expect(prepared?.sessionParamsJson, "the configuration metadata of a prepared session").toBeTruthy();
    sessionMetadata = prepared!.sessionParamsJson!;
  }, 60_000);

  afterAll(async () => {
    if (db) {
      await heartbeatService(db).drainActiveRunExecutions();
      await db.$client.end();
    }
    await temporary?.cleanup();
  });

  beforeEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases,
      execution_workspaces, heartbeat_run_events, heartbeat_runs, issues, chat_actions, chat_conversations, chat_endpoints cascade`);
  });

  /**
   * A task with a kept native conversation (saved session pointer + saved
   * checkpoint). A non-owner person commented last and the failed run's
   * responsible user is that commenter.
   */
  async function keptConversationTask(input: {
    /** The failed run failed after it started a provider turn, not only on a controller lease. */
    failedAfterTurn: boolean;
    errorCode?: string;
    error?: string;
    wake?: { actorType: "user" | "system"; actorId?: string; reason: string; commentId?: string };
    sessionKept?: boolean;
    checkpointSessionId?: string;
    lastRunId?: "prior" | "failed";
    failedRunOwnSession?: boolean;
    workspaceFinalizationPending?: boolean;
    issueStatus?: string;
    chatConversation?: boolean;
  }) {
    const issueId = randomUUID(), priorRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const now = Date.now();
    const errorCode = input.errorCode ?? "native_session_interrupted";
    const error = input.error ?? "runner_remote_process_identity_unavailable";
    await db.insert(issues).values({ id: issueId, companyId, title: "Long conversation task", status: input.issueStatus ?? "in_progress",
      priority: "medium", assigneeAgentId: agentId, responsibleUserId: owner, statusVersion: 4 });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: commenter,
      body: "The latest person input on this task." }).returning();
    const checkpoint = {
      backendKind: "runner", driverKind: "pi_rpc", sessionId: input.checkpointSessionId ?? sessionId,
      providerSessionId: "provider-thread-1", activeTurnId: null,
      identity: { runId: input.failedRunOwnSession ? runId : priorRunId, companyId, agentId, issueId,
        sessionId: input.checkpointSessionId ?? sessionId },
      terminal: { turnTerminalState: "completed" },
    };
    await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
        sessionIdAfter: sessionId, nativeSessionId: sessionId, driverKind: "pi_rpc",
        runnerProfileJson: { sessionCheckpoint: checkpoint },
        createdAt: new Date(now - 400_000), startedAt: new Date(now - 399_000), finishedAt: new Date(now - 340_000) },
    ]);
    const wakeCommentId = input.wake?.commentId ?? (input.wake?.reason === "issue_commented" ? comment!.id : undefined);
    let wakeId: string | undefined;
    if (input.wake) {
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
        reason: input.wake.reason, status: "finished", requestedByActorType: input.wake.actorType,
        requestedByActorId: input.wake.actorId ?? null,
        payload: { issueId, ...(wakeCommentId ? { commentId: wakeCommentId } : {}) } }).returning();
      wakeId = wake!.id;
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      issueId, wakeupRequestId: wakeId, invocationSource: input.wake?.actorType === "system" ? "assignment" : "automation",
      triggerDetail: input.wake?.actorType === "system" ? "system" : "manual",
      responsibleUserId: input.wake?.actorType === "system" ? commenter : (input.wake?.actorId ?? commenter),
      contextSnapshot: { issueId, taskId: issueId,
        wakeReason: input.wake?.reason ?? "issue_assigned",
        ...(wakeCommentId ? { wakeCommentId, commentId: wakeCommentId } : {}) },
      sessionIdBefore: sessionId, errorCode, nativePhase: "terminal_failure", error,
      nextEventSeq: input.failedAfterTurn ? 3 : 2,
      driverKind: input.failedRunOwnSession ? "pi_rpc" : null,
      nativeSessionId: input.failedRunOwnSession ? sessionId : null,
      runnerProfileJson: { sessionCheckpoint: checkpoint,
        ...(input.workspaceFinalizationPending ? { nativeWorkspaceFinalizationOwner: "cleanup-pending" } : {}) },
      createdAt: new Date(now - 300_000), startedAt: new Date(now - 299_000), finishedAt: new Date(now - 60_000) });
    if (wakeId) await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: errorCode,
      recoveryState: "blocked" });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { ...sessionMetadata, sessionId }, sessionDisplayId: sessionId,
      lastRunId: input.lastRunId === "failed" ? runId : priorRunId });
    if (input.failedAfterTurn) {
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId, agentId, eventType: "turn.started", stream: "provider", level: "info", message: "turn started",
          payload: { turnId: "turn-1" }, seq: 1 },
        { companyId, runId, agentId, eventType: "native.remote_runner_recovery_failed", stream: "system", level: "warn",
          message: "runner process is not running", seq: 2,
          payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: true } } },
      ]);
    } else {
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType: "native.remote_runner_recovery_failed",
        stream: "system", level: "warn", message: "runner process is not running", seq: 1,
        payload: { remoteRunnerRecovery: { stage: "process_verification", reason: "process_not_running", providerTurnIssued: false } } });
    }
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, nextAction: "Waiting for execution recovery.",
      maxAttempts: 3, evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    return { issueId, priorRunId, runId, sessionId, actionId: action!.id, commentId: comment!.id };
  }

  async function occupySlot() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
  }

  async function deliver() {
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }

  // (a) + (b) A system wake after a non-owner person's comment, failing before provider work and before any workspace
  // export. Today the automatic Retry is requested under the newest commenter's user id and starts a fresh session.
  it("retries a system wake's pre-provider failure under the task owner, never the newest commenter, and resumes the kept conversation", async () => {
    const f = await keptConversationTask({ failedAfterTurn: false,
      wake: { actorType: "system", reason: "issue_assigned" } });
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const retry = await requestInterruptedNativeTurnRetry(db, f.runId);
    expect(retry).toMatchObject({ requested: true });
    const requestId = (retry as { requestId: string }).requestId;
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId));
    expect.soft(receipt?.requestedByActorId, "the retry's acting user is the task owner, not the newest commenter").toBe(owner);
    const [activity] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.retry_requested")));
    expect.soft(activity?.details).toMatchObject({ initiatedBy: "restart_recovery", onBehalfOfUserId: owner });
    expect.soft(JSON.stringify(activity?.details)).not.toContain(commenter);
    const heartbeat = noProviderWork();
    await heartbeat.resumeTaskRetry(companyId, requestId);
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`));
    await heartbeat.drainActiveRunExecutions();
    expect.soft(next, "the automatic retry run").toBeDefined();
    expect.soft(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(next!.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  // (c) + (b) A kept conversation whose run failed after a provider turn ran (not only on a controller lease) and
  // exported no workspace. The recovery continuation must name the session kept, keep the isolation (fresh workspace)
  // apart from the session, and deliver a retry run that resumes the conversation in a fresh isolated workspace.
  it("keeps the conversation, not starts a fresh session, for a recovery continuation after a turn ran with no workspace export", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      workspaceFinalizationPending: true, issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded", isolation: "fresh_isolated_workspace" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold!.evidence.freshContinuation).toMatchObject({ isolation: "fresh_isolated_workspace", session: "kept" });
    await occupySlot();
    await deliver();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${f.runId}`));
    await heartbeatService(db).drainActiveRunExecutions();
    expect(next, "the continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next!.sessionIdBefore).toBe(f.sessionId);
    expect(next!.contextSnapshot?.freshContinuationIsolation).toBe(f.actionId);
  }, 60_000);

  // A run that failed with native_continuation_requires_reconciliation and a kept conversation continues that same
  // conversation from its last saved point: recovery must not call it fresh while a saved checkpoint can be accepted.
  it("continues the saved conversation when recovery resolves a native_continuation_requires_reconciliation failure", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, errorCode: "native_continuation_requires_reconciliation",
      error: "native session requires reconciliation", failedRunOwnSession: true, lastRunId: "failed",
      workspaceFinalizationPending: true, issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded", isolation: "fresh_isolated_workspace" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold!.resolutionNote).toBe("continued_kept_from_last_saved");
    await occupySlot();
    await deliver();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${f.runId}`));
    await heartbeatService(db).drainActiveRunExecutions();
    expect(next, "the continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next!.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  // (d) The saved person wake (the newest commenter's own deferred message) is the continuation carrier. It must not
  // be rewritten to force a fresh session when the task's conversation is kept; it continues the kept conversation.
  it("does not rewrite a saved person wake to force a fresh session when the task has a kept conversation", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed" });
    const [savedWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: commenter,
      payload: { issueId: f.issueId, commentId: f.commentId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeCommentId: f.commentId, commentId: f.commentId, wakeCommentIds: [f.commentId], wakeReason: "issue_commented",
        source: "issue.comment" } } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, savedWake!.id));
    const context = (wake!.payload as { _paperclipWakeContext?: Record<string, unknown> })._paperclipWakeContext ?? {};
    expect(context.forceFreshSession).not.toBe(true);
    expect(context.previousRunId).toBe(f.runId);
    expect(context.savedInputFreshContinuation).toMatchObject({ sourceRunId: f.runId });
    await occupySlot();
    await deliver();
    const heartbeat = noProviderWork();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`,
      sql`${heartbeatRuns.id} <> ${f.priorRunId}`));
    expect(next, "the saved-input continuation run").toBeDefined();
    expect(next!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next!.sessionIdBefore).toBe(f.sessionId);
    expect(next!.responsibleUserId, "the saved-input continuation acts for the task owner, not the commenter").toBe(owner);
  }, 60_000);

  // A checkpoint that cannot be accepted (it names another session) must not silently be called kept: the task records
  // a named reason for starting fresh.
  it("names why the kept conversation cannot continue when the saved checkpoint cannot be accepted", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      checkpointSessionId: randomUUID(), issueStatus: "blocked" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const fresh = hold!.evidence.freshContinuation as Record<string, unknown>;
    expect(fresh.session).not.toBe("kept");
    expect(fresh.sessionKeepRefusal).toMatchObject({ code: "native_session_checkpoint_mismatch" });
    expect(String(hold!.nextAction)).toContain("native_session_checkpoint_mismatch");
  }, 60_000);

  // After a forced start-over, the new conversation belongs to the task owner (never the newest commenter),
  // so the next ordinary run acting for that owner resumes it instead of starting fresh again.
  it("acts for the task owner after a forced start-over and resumes that conversation on the next ordinary run", async () => {
    const f = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed",
      checkpointSessionId: randomUUID(), issueStatus: "blocked" });
    const [savedWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: commenter,
      payload: { issueId: f.issueId, commentId: f.commentId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        wakeCommentId: f.commentId, commentId: f.commentId, wakeCommentIds: [f.commentId], wakeReason: "issue_commented",
        source: "issue.comment" } } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, savedWake!.id));
    const context = (wake!.payload as { _paperclipWakeContext?: Record<string, unknown> })._paperclipWakeContext ?? {};
    expect(context.forceFreshSession).toBe(true);
    expect(context.responsibleUserId).toBe(owner);
    await occupySlot();
    await deliver();
    const heartbeat = noProviderWork();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [startOver] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`,
      sql`${heartbeatRuns.id} <> ${f.priorRunId}`));
    expect(startOver, "the forced start-over run").toBeDefined();
    expect(startOver!.responsibleUserId, "the start-over acts for the task owner").toBe(owner);
    expect(startOver!.responsibleUserId).not.toBe(commenter);
    // The new conversation was stored for the owner (as a real provider turn would); an ordinary monitor wake resumes it.
    const newSessionId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "succeeded", sessionIdAfter: newSessionId, nativeSessionId: newSessionId,
      runnerProfileJson: { sessionCheckpoint: { sessionId: newSessionId, identity: { runId: startOver!.id, companyId, agentId,
        issueId: f.issueId, sessionId: newSessionId }, terminal: { turnTerminalState: "completed" } } } })
      .where(eq(heartbeatRuns.id, startOver!.id));
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...sessionMetadata, sessionId: newSessionId,
      paperclipAiCredentialIdentity: `owner-identity` }, sessionDisplayId: newSessionId, lastRunId: startOver!.id })
      .where(eq(agentTaskSessions.taskKey, f.issueId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
        wakeReason: "issue_monitor_due", source: "issue.monitor" } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const ordinary = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'issue_monitor_due'`,
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`))).at(-1);
    expect(ordinary, "the next ordinary monitor run").toBeDefined();
    expect(ordinary!.responsibleUserId).toBe(owner);
    expect(ordinary!.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(ordinary!.sessionIdBefore).toBe(newSessionId);
  }, 60_000);

  // Controls: an explicit person reset still starts fresh, and a person's own comment retry keeps its actor.
  it("keeps an explicit person reset fresh and a person's own retry actor", async () => {
    const reset = await keptConversationTask({ failedAfterTurn: true, failedRunOwnSession: true, lastRunId: "failed" });
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, reset.issueId));
    const heartbeat = noProviderWork();
    const personWake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: commenter,
      payload: { issueId: reset.issueId, commentId: reset.commentId },
      contextSnapshot: { issueId: reset.issueId, taskId: reset.issueId, wakeReason: "issue_commented",
        commentId: reset.commentId, wakeCommentId: reset.commentId, forceFreshSession: true } });
    await heartbeat.drainActiveRunExecutions();
    expect(personWake, "the person's explicit fresh run").toBeDefined();
    if (personWake) {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, personWake.id));
      expect(run!.contextSnapshot?.forceFreshSession).toBe(true);
    }
    // The person's own comment retry (non-system wake) is still requested on their behalf.
    const own = await keptConversationTask({ failedAfterTurn: false,
      wake: { actorType: "user", actorId: commenter, reason: "issue_commented" } });
    const ownRetry = await requestInterruptedNativeTurnRetry(db, own.runId);
    expect(ownRetry).toMatchObject({ requested: true });
    const [ownReceipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, (ownRetry as { requestId: string }).requestId));
    expect(ownReceipt?.requestedByActorId).toBe(commenter);
  }, 60_000);
});
