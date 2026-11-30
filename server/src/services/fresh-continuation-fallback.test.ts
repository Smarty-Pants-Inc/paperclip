import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentTaskSessions, agentWakeupRequests, agents, approvals, authUsers, companies, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issueApprovals, issueRecoveryActions, issueThreadInteractions,
  heartbeatRunEvents, issueComments, issues, nativeRunFinalizations, toolInvocations, companyMemberships, instanceSettings,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions, unresolvedExecutionDispositions } from "./execution-recovery-resolution.js";
import { PENDING_CONTINUATION_BOUND_MS } from "./recovery-continuation-pacing.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import {
  FRESH_CONTINUATIONS_PER_HOUR, FRESH_CONTINUATION_SCHEMA, PERSON_OWNED_FAILURE_CODES, continueHeldExecutions, ensureFreshContinuation,
  resetBacklogContinuationPacingForTests,
  continueFreshInTransaction, expediteFreshContinuationChecks, freshContinuationNote, heldExecutionsAwaitingFreshContinuation, runsAwaitingSystemContinuation, nextFreshContinuationCheckAt, recordFreshContinuationCheck, FRESH_CONTINUATION_PENDING_BOUND_MS, FRESH_CONTINUATION_PROGRESS_BOUND_MS, FRESH_CONTINUATION_SAVED_WORK_BOUND_MS,
} from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { currentProcessSpaceHash, observedProcessStartedAt } from "./controller-process-identity.js";
import { executionControlSchedule, registerExecutionControlWork } from "./execution-control-work.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "./delivery-work-notifications.js";
import { readFreshWorkspaceReadiness } from "./fresh-workspace-continuation.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { agentRunWritesRevoked, assertAgentRunWriteAllowed } from "../agent-run-cancellation.js";
import { loadAgentRunAuthentication } from "../middleware/agent-run-authentication.js";
import { SERVER_RESTART_RETRY_MAX_ATTEMPTS, SERVER_RESTART_RETRY_WINDOW_MS } from "./execution-recovery-attempt.js";
import { FRESH_CONTINUATION_WINDOW_MS } from "./fresh-continuation-fallback.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { requestTaskRetry } from "./task-retry.js";
import { terminalizeLegacyExecution } from "./legacy-execution-recovery.js";
import { sharedContinuationAttempts } from "./recovery/continuation-ledger.js";
import { taskAutomaticAttempts } from "./recovery/task-automatic-attempts.js";
import { conversationOwedInputs } from "./conversation-owed-input.js";
import { publishContinuousNativeReply } from "./native-runtime/native-continuous-reply.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "./heartbeat/session-preparation.js";
import { getAdapterSessionCodec } from "./heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "./heartbeat/workspaces.js";
import { requeueContinuousUnanswered } from "./native-runtime/native-continuous-unanswered.js";
import { notifySavedPersonExecutionDisposition } from "./execution-control-notifications.js";
import { interruptionEligibility } from "./fresh-continuation-eligibility.js";
import { isPersonOwnWake, isPersonOwnWakeSql } from "./person-own-wake.js";
import { recoveryService } from "./recovery/service.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { nativeReplacementPending } from "./native-runtime/native-safe-replacement.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Copy shown to people never asks them to inspect or repair a sandbox, workspace or run.
const adminText = /sandbox|inspect|repair|administrator|reconcile/i;

type Seed = {
  runtime: "native" | "legacy"; status?: "failed" | "interrupted" | "timed_out" | "cancelled";
  errorCode: string; error?: string;
  /** How today's code leaves the run: an active hold (before disposition) or a settled-but-blocked hold (older releases). */
  hold?: "active" | "settled_blocked" | "none";
  coordinatorState?: string;
};

suite("fresh-continuation fallback", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-fresh-continuation-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "FCF",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.delete(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalId, userId), eq(companyMemberships.principalType, "user")));
    // The drain covers every background run, wake and resume dispatch, so
    // nothing still holds these tables. A deadlock here is a leak to fix.
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A run that ended without finishing, in the shape today's release leaves it. */
  async function unfinishedRun(seed: Seed) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: seed.runtime === "native" ? issueId : null, runtimeMode: seed.runtime,
      status: seed.status ?? "failed", errorCode: seed.errorCode, error: seed.error ?? seed.errorCode,
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      ...(seed.runtime === "native" ? { nativePhase: "terminal_failure" }
        : { runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } }) });
    if (seed.runtime === "native") {
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
        recoveryState: seed.coordinatorState ?? "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    }
    let actionId: string | null = null;
    if ((seed.hold ?? "active") !== "none") {
      const native = seed.runtime === "native";
      const settled = seed.hold === "settled_blocked";
      const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: settled ? "resolved" : "active", outcome: settled ? "blocked" : null, resolvedAt: settled ? finishedAt : null,
        ownerType: "board", returnOwnerAgentId: agentId,
        cause: native ? "native_continuation_requires_reconciliation" : "legacy_execution_requires_reconciliation",
        fingerprint: native ? `native-continuation:${runId}` : `legacy-execution:${runId}`,
        nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
        maxAttempts: 3, createdAt: finishedAt,
        evidence: { runId, originalFailureCode: seed.errorCode, nativeFailureBlock: { runId, statusVersion: 4 },
          ...(settled ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked",
            actionOutcome: "unknown", recordedAt: finishedAt.toISOString() } } : {}) } }).returning();
      actionId = action!.id;
    }
    return { issueId, runId, actionId };
  }

  const issue = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const successors = async (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
  /** Keeps the agent's only slot busy, so a delivered continuation stays observable as queued. */
  async function occupySlot() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
  }
  async function deliver() {
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }

  async function expectOneFreshSuccessor(f: { issueId: string; runId: string }) {
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    expect(await issue(f.issueId)).toMatchObject({ status: "todo" });
    await occupySlot();
    await deliver();
    const next = await successors(f.runId);
    expect(next).toHaveLength(1);
    expect(next[0]!.contextSnapshot).toMatchObject({ issueId: f.issueId, previousRunId: f.runId, forceFreshSession: true,
      wakeReason: "issue_recovery_action_restored" });
    const [record] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      sql`${issueRecoveryActions.evidence}->'freshContinuation' is not null`));
    expect(record!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: next[0]!.id,
      freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: f.runId },
      executionReconciliation: { runId: f.runId, providerStopped: true, actionOutcome: "mixed" } });
    expect(record!.nextAction).not.toMatch(adminText);
    expect(record!.ownerType).toBe("system");
    return next[0]!;
  }

  // Catch: recovery must not resubmit an impossible retained Pi session without a fresh-session escape.
  it.each([
    { chat: true, enabled: undefined }, { chat: true, enabled: true },
    { chat: false, enabled: undefined }, { chat: false, enabled: false },
  ].flatMap(setting => (["active", "restored", "fresh", "admission"] as const).map(phase => ({ ...setting, phase }))))(
    "stops exact retained-binding recovery once (chat=$chat, enabled=$enabled, phase=$phase)", async ({ chat, enabled, phase }) => {
    const refusal = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation" });
    const sessionId = randomUUID();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      // Omitted setting exercises the real default, not only an explicit false.
      await db.insert(instanceSettings).values({ singletonKey: "default", experimental: enabled === undefined ? {} : { autoFreshSessionOnRecovery: enabled } })
        .onConflictDoUpdate({ target: instanceSettings.singletonKey, set: { experimental: enabled === undefined ? {} : { autoFreshSessionOnRecovery: enabled } } });
      await db.update(issues).set({ status: "todo", ...(chat ? { conversationAgentId: agentId, conversationUserId: userId,
        conversationState: "waiting" } : {}) }).where(eq(issues.id, f.issueId));
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId, processPid: 999999999,
        error: `native_session_interrupted: old failure; exact checkpoint resume refused: ${refusal}`,
        resultJson: { nativeExactResumeRefusal: { refusal } },
        runnerProfileJson: { sessionCheckpoint: { goal: { status: "paused" } } },
      }).where(eq(heartbeatRuns.id, f.runId));
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionDisplayId: sessionId, sessionParamsJson: { sessionId }, lastRunId: f.runId });
      if (phase !== "active") await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored",
        cause: phase === "fresh" ? "fresh_continuation" : "native_continuation_requires_reconciliation",
        evidence: { runId: f.runId, continuationDelivery: "pending", executionReconciliation: {
          runId: f.runId, providerStopped: true, actionOutcome: "mixed", outcomeEvidence: "The original execution stopped." } },
        wakePolicy: { kind: "resume_native_run", runId: f.runId }, monitorPolicy: { kind: "run_status", runId: f.runId },
      }).where(eq(issueRecoveryActions.id, f.actionId!));
      if (phase === "restored") await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
        triggerDetail: "system", reason: "issue_recovery_action_restored", status: "queued",
        requestedByActorType: "system", requestedByActorId: "execution-recovery",
        idempotencyKey: `execution-reconciliation:${f.actionId}`, payload: { issueId: f.issueId, recoveryActionId: f.actionId } });
      if (phase === "active") await settleUnrecoverableExecutions(db);
      if (phase === "admission") await heartbeatService(db).wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "issue_recovery_action_restored",
        idempotencyKey: `execution-reconciliation:${f.actionId}`,
        requestedByActorType: "system", requestedByActorId: "execution-recovery",
        payload: { issueId: f.issueId, recoveryActionId: f.actionId },
        contextSnapshot: { issueId: f.issueId, recoveryActionId: f.actionId, previousRunId: f.runId,
          retryOfRunId: f.runId, forceFreshSession: true, wakeReason: "issue_recovery_action_restored", source: "execution.reconciled" },
      });
      for (const offset of [0, 30_000, 60_000, FRESH_CONTINUATION_WINDOW_MS + 1]) {
        await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
        await settleUnrecoverableExecutions(db, new Date(Date.now() + offset));
      }
      await heartbeatService(db).drainActiveRunExecutions();
      expect(await successors(f.runId)).toHaveLength(0);
      expect(await issue(f.issueId)).toMatchObject({ status: "blocked" });
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
      const note = "Automatic recovery stopped. Recorded work is preserved; actions with unverified outcomes will not be repeated.";
      expect(action).toMatchObject({ status: "resolved", outcome: "blocked", wakePolicy: null, monitorPolicy: null,
        resolutionNote: note, nextAction: note, evidence: { automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked" } } });
      expect(action.evidence.continuationDelivery).not.toBe("pending");
      expect(await nextFreshContinuationCheckAt(db)).toBeNull();
      expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId),
        eq(heartbeatRunEvents.message, note)))).toHaveLength(1);
      expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`, inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])))).toHaveLength(0);
      expect((await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.issueId)))[0].sessionDisplayId).toBe(sessionId);
      process.stdout.write(`RETAINED-RECOVERY ${JSON.stringify({ chat, enabled: enabled ?? "default", phase, sourceRunId: f.runId, actionId: f.actionId,
        sessionId, status: action.status, outcome: action.outcome, notices: 1, successors: 0 })}\n`);
      if (phase !== "admission") {
        // Stopping automation does not consume or prohibit a later person's intent.
        await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
        await occupySlot();
        if (phase === "active") {
          const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId,
            observedRunId: f.runId, idempotencyKey: randomUUID() });
          expect(retry).toMatchObject({ accepted: true, stale: false });
          await heartbeatService(db).resumeTaskRetry(companyId, retry.requestId!);
          const personalRuns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
            sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${retry.requestId}`));
          expect(personalRuns).toHaveLength(1);
        } else {
          const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
            authorUserId: userId, body: "Continue with my new message." }).returning();
          const personalRun = await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual",
            reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
            payload: { issueId: f.issueId, commentId: comment.id },
            contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id } });
          expect(personalRun).not.toBeNull();
        }
      }
    } finally {
      await db.update(instanceSettings).set({ experimental: {} }).where(eq(instanceSettings.singletonKey, "default"));
      await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId));
    }
  });

  // BUGS-80: the retained-session refusal is terminal, including the active
  // ambiguous-state watchdog and its separately resolved saved-work sibling.
  it.each(["terminal", "stranded", "saved-work sibling"] as const)(
    "BUGS-80 settles retained native interruption without replay: %s", async shape => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    const sessionId = randomUUID();
    const refusal = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
    const check = { kind: "not_applicable", reason: "retained_chat_session_cannot_resume", nextCheckAt: null };
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      await db.insert(instanceSettings).values({ singletonKey: "default", experimental: {} })
        .onConflictDoUpdate({ target: instanceSettings.singletonKey, set: { experimental: {} } });
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId, error: refusal,
        resultJson: { nativeExactResumeRefusal: { refusal } },
      }).where(eq(heartbeatRuns.id, f.runId));
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionDisplayId: sessionId, sessionParamsJson: { sessionId }, lastRunId: f.runId });
      await db.update(issueRecoveryActions).set({ cause: "native_session_interrupted",
        wakePolicy: { kind: "resume_native_run", runId: f.runId }, monitorPolicy: { kind: "run_status", runId: f.runId },
        evidence: { runId: f.runId, recoveryMode: "ambiguous_state", recoveryDisposition: "native_session_interrupted",
          nativeFailureBlock: { runId: f.runId, statusVersion: 4 },
          ...(shape !== "terminal" ? { freshContinuationCheck: check } : {}) },
      }).where(eq(issueRecoveryActions.id, f.actionId!));
      let siblingId: string | null = null;
      if (shape === "saved-work sibling") {
        const [sibling] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId,
          kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "board",
          cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${f.runId}`,
          nextAction: "Saved files recovered.", resolvedAt: new Date(), evidence: { runId: f.runId,
            continuationDelivery: "invalidated", workspaceRecovery: { status: "recovered" },
            systemRecovery: { ...createSystemRecovery(f.runId), state: "complete", phase: "reconcile_effects", nextAttemptAt: null },
            automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked", actionOutcome: "unknown" },
          } }).returning();
        siblingId = sibling.id;
      }
      // No wake or live run contributes to this projection: only the separate
      // saved-work sibling defaults its missing check to exact_recovery_pending.
      const before = await taskInterruptionPresentation(db, await issue(f.issueId));
      if (siblingId) {
        expect(before).toMatchObject({ responsibility: "system", state: "working", canRetry: false });
        expect(await runsAwaitingSystemContinuation(db, companyId, [f.issueId], [f.runId]))
          .toEqual(new Set([`${f.issueId}:${f.runId}`]));
      }
      const [automatic] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
        triggerDetail: "system", reason: "issue_recovery_action_restored", status: "queued",
        requestedByActorType: "system", requestedByActorId: "execution-recovery",
        payload: { issueId: f.issueId, recoveryActionId: f.actionId },
      }).returning();
      // These receipts are NOT the failed automatic intent: preserve each one.
      const controls = await db.insert(agentWakeupRequests).values([
        { companyId, agentId, source: "on_demand", reason: "task_retry", status: "deferred_issue_execution",
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: f.issueId, recoveryActionId: f.actionId } },
        { companyId, agentId, source: "automation", reason: "issue_recovery_action_restored", status: "queued",
          requestedByActorType: "system", requestedByActorId: "execution-recovery", payload: { issueId: f.issueId, recoveryActionId: randomUUID() } },
        { companyId, agentId, source: "automation", reason: "issue_recovery_action_restored", status: "queued", runId: f.runId,
          requestedByActorType: "system", requestedByActorId: "execution-recovery", payload: { issueId: f.issueId, recoveryActionId: f.actionId } },
      ]).returning();
      expect.soft((await unresolvedExecutionDispositions(db, 25)).map(row => row.action.id)).toContain(f.actionId);
      expect.soft(await executionControlSchedule(db).disposition()).not.toBeNull();
      let committedSiblingCheck: unknown;
      // Observe the real DB immediately after the watchdog's settlement commits,
      // before the separate (paced) held-run sweep can repair the sibling later.
      // No transaction, SQL result, or recovery decision is mocked here.
      const observedDb = siblingId ? new Proxy(db, { get(target, key, receiver) {
        if (key !== "transaction") return Reflect.get(target, key, receiver);
        return async (callback: Parameters<typeof db.transaction>[0]) => {
          const result = await target.transaction(callback);
          const [committed] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
          if (committed.status === "resolved" && committedSiblingCheck === undefined) {
            const [sibling] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, siblingId!));
            committedSiblingCheck = sibling.evidence.freshContinuationCheck ?? null;
          }
          return result;
        };
      } }) : db;
      await settleUnrecoverableExecutions(observedDb);
      if (siblingId) expect.soft(committedSiblingCheck).toMatchObject(check);
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
      expect.soft(action).toMatchObject({ status: "resolved", outcome: "blocked", wakePolicy: null, monitorPolicy: null,
        evidence: { runId: f.runId, recoveryMode: "ambiguous_state", continuationDelivery: "invalidated",
          automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" } } });
      expect.soft((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, automatic.id)))[0])
        .toMatchObject({ status: "skipped", error: "retained_chat_session_cannot_resume", runId: null });
      expect.soft(await db.select().from(agentWakeupRequests).where(inArray(agentWakeupRequests.id, controls.map(row => row.id))))
        .toEqual(controls);
      // Remove unrelated intent controls before exercising later recovery scans.
      await db.delete(agentWakeupRequests).where(inArray(agentWakeupRequests.id, controls.map(row => row.id)));
      const after = await taskInterruptionPresentation(db, await issue(f.issueId));
      expect.soft(after).toMatchObject({ responsibility: "system", state: "failed", canRetry: true, observedRunId: f.runId });
      await db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, agentId));
      expect.soft(await taskInterruptionPresentation(db, await issue(f.issueId)))
        .toMatchObject({ responsibility: "user", state: "waiting_for_user", userAction: "resume", canRetry: false });
      await db.update(agents).set({ status: "idle", pauseReason: null }).where(eq(agents.id, agentId));
      const settled = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect.soft(settled.every(row => row.status === "resolved" && row.outcome === "blocked")).toBe(true);
      if (siblingId) expect.soft(settled.find(row => row.id === siblingId)?.evidence).toMatchObject({
        freshContinuationCheck: check, automaticRecovery: { actionOutcome: "unknown", replay: "blocked" } });
      expect.soft((await unresolvedExecutionDispositions(db, 25)).map(row => row.action.id)).not.toContain(f.actionId);
      expect.soft(await runsAwaitingSystemContinuation(db, companyId, [f.issueId], [f.runId])).toEqual(new Set());
      // Revisit through both task-recovery sweeps (the hourly backstop owners)
      // as well as the native restart/orphan pair; no scan grants new intent.
      const heartbeat = heartbeatService(db);
      const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
      for (const offset of [0, 3_600_001]) {
        await recovery.reconcileStrandedAssignedIssues({ companyId, issueId: f.issueId });
        await recovery.reconcileActiveRecoveryActions({ companyId });
        await heartbeat.recoverNativeRunsAfterRestart(new Date(Date.now() + offset));
        await heartbeat.reapOrphanedRuns();
        await settleUnrecoverableExecutions(db, new Date(Date.now() + offset));
        await continueHeldExecutions(db, new Date(Date.now() + offset));
        await deliverReconciledExecutions(db, heartbeat.wakeup);
      }
      expect.soft(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toEqual(settled);
      expect.soft(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId))).toHaveLength(1);
      expect.soft(await successors(f.runId)).toHaveLength(0);
      expect.soft(await nextFreshContinuationCheckAt(db)).toBeNull();
      expect.soft(await executionControlSchedule(db).disposition()).toBeNull();
      expect.soft(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
        eq(activityLog.action, "issue.execution_recovery_settled")))).toHaveLength(1);
      process.stdout.write(`BUGS-80 ${JSON.stringify({ shape, issueId: f.issueId, runId: f.runId, actionId: f.actionId,
        siblingId, before, after, status: action.status, outcome: action.outcome, settledActions: settled.length })}\n`);
    } finally {
      await db.update(agents).set({ adapterConfig: {}, status: "idle", pauseReason: null }).where(eq(agents.id, agentId));
    }
  }, 60_000);

  it("BUGS-80 rediscovers only the exact stranded identity and never converts its recorded refusal into work", async () => {
    const check = { kind: "not_applicable", reason: "retained_chat_session_cannot_resume", nextCheckAt: null };
    const controls = [];
    for (const variant of ["matching", "wrong issue", "wrong run", "non-native", "other reason", "missing deadline", "other cause"]) {
      const f = await unfinishedRun({ runtime: variant === "non-native" ? "legacy" : "native", errorCode: "native_session_interrupted" });
      const other = variant === "wrong issue" ? await unfinishedRun({ runtime: "native", errorCode: "other", hold: "none" }) : null;
      await db.update(issueRecoveryActions).set({ cause: variant === "other cause" ? "native_restart_recovery_blocked" : "native_session_interrupted",
        ...(other ? { sourceIssueId: other.issueId } : {}),
        evidence: { runId: variant === "wrong run" ? randomUUID() : f.runId,
          freshContinuationCheck: variant === "missing deadline" ? { kind: check.kind, reason: check.reason }
            : { ...check, ...(variant === "other reason" ? { reason: "another_refusal" } : {}) } },
      }).where(eq(issueRecoveryActions.id, f.actionId!));
      controls.push({ variant, ...f, before: (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!)))[0] });
    }
    const matching = controls[0];
    expect((await unresolvedExecutionDispositions(db, 1)).map(row => row.action.id)).toEqual([matching.actionId]);
    // No retained session exists now. Rediscovery must honor the terminal
    // decision already recorded, not retry because today's gate changed.
    await settleUnrecoverableExecutions(db);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, matching.actionId!)))[0])
      .toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { actionOutcome: "unknown", replay: "blocked" } } });
    expect(await successors(matching.runId)).toHaveLength(0);
    for (const control of controls.slice(1)) expect((await db.select().from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.id, control.actionId!)))[0]).toEqual(control.before);
    expect(await unresolvedExecutionDispositions(db, 25)).toEqual([]);
  }, 60_000);

  it("BUGS-80 keeps an ordinary native interruption continuable and a non-native interruption untouched", async () => {
    const native = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    const legacy = await unfinishedRun({ runtime: "legacy", errorCode: "native_session_interrupted" });
    await db.update(issueRecoveryActions).set({ cause: "native_session_interrupted" })
      .where(inArray(issueRecoveryActions.id, [native.actionId!, legacy.actionId!]));
    const [legacyBefore] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, legacy.actionId!));
    expect((await unresolvedExecutionDispositions(db, 25)).map(row => row.action.id)).toEqual([native.actionId]);
    await settleUnrecoverableExecutions(db);
    await expectOneFreshSuccessor(native);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, legacy.actionId!)))[0]).toEqual(legacyBefore);
    expect(await successors(legacy.runId)).toHaveLength(0);
  }, 60_000);

  it.each([
    { name: "another missing-evidence suffix", refusal: "native_controller_recovery_missing_evidence:runner_not_settled", error: "old failure" },
    { name: "unsettled runner", refusal: "remote_warm_session_not_idle", error: "old failure" },
    { name: "ordinary retained chat", refusal: null, error: "ordinary provider failure" },
    { name: "historical chain only", refusal: null, error: "native_controller_recovery_missing_evidence:retained_sandbox_binding; exact checkpoint resume refused: remote_warm_session_not_idle" },
    { name: "current structured refusal overrides historical exact error", refusal: "remote_warm_session_not_idle", error: "native_controller_recovery_missing_evidence:retained_sandbox_binding" },
  ].map(control => ({ ...control, chat: true, enabled: false, fresh: false })).concat([
    { name: "non-chat exact retained binding with fresh-session recovery enabled", refusal: "native_controller_recovery_missing_evidence:retained_sandbox_binding", error: "old failure", chat: false, enabled: true, fresh: true },
    { name: "non-chat different refusal with fresh-session recovery disabled", refusal: "native_controller_recovery_missing_evidence:runner_not_settled", error: "old failure", chat: false, enabled: false, fresh: false },
    { name: "non-chat different refusal with fresh-session recovery enabled", refusal: "native_controller_recovery_missing_evidence:runner_not_settled", error: "old failure", chat: false, enabled: true, fresh: false },
  ]))("preserves today's session choice for $name", async ({ refusal, error, chat, enabled, fresh }) => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", error });
    const sessionId = randomUUID();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      await db.insert(instanceSettings).values({ singletonKey: "default", experimental: { autoFreshSessionOnRecovery: enabled } })
        .onConflictDoUpdate({ target: instanceSettings.singletonKey, set: { experimental: { autoFreshSessionOnRecovery: enabled } } });
      if (chat) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: userId, conversationState: "waiting" }).where(eq(issues.id, f.issueId));
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId,
        resultJson: refusal ? { nativeExactResumeRefusal: { refusal } } : {},
      }).where(eq(heartbeatRuns.id, f.runId));
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionDisplayId: sessionId, sessionParamsJson: { sessionId }, lastRunId: f.runId });
      await settleUnrecoverableExecutions(db);
      const next = await expectOneFreshSuccessor(f);
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const preparation: HeartbeatSessionPreparationInput = {
        run: next, agent,
        task: { context: { ...next.contextSnapshot }, issueRef: { id: f.issueId }, issueContext: null,
          taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
          acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null,
          explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
        config: { runtimeConfig: agent.adapterConfig, agentIdentity: undefined, issueAssigneeOverrides: null,
          originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
          secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: {} as never,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
        environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null,
          selectedEnvironmentForConfig: null }, getLatestAgentConfigRevision: async () => ({ id: agent.id, changedKeys: [], createdAt: agent.createdAt }),
      };
      const baseline = await prepareHeartbeatSession(db, preparation);
      const [saved] = await db.update(agentTaskSessions).set({ sessionParamsJson:
        attachPaperclipSessionMetadataToSessionParams({ sessionId }, null, baseline.sessionConfigMetadata),
      }).where(eq(agentTaskSessions.taskKey, f.issueId)).returning();
      const resumed = await prepareHeartbeatSession(db, { ...preparation, session: { ...preparation.session,
        taskSession: saved, taskSessionDecodedParams: { sessionId } } });
      expect(resumed.resetTaskSession).toBe(fresh);
      expect(resumed.taskResumeSessionId).toBe(fresh ? null : sessionId);
      if (fresh) {
        expect(resumed.previousSessionParams).toBeNull();
        expect(preparation.task.context.warmRecoveryFreshSession).toMatchObject({ runId: next.id, refusedRunId: f.runId, retainedSessionId: sessionId });
      } else expect(resumed.previousSessionParams).toMatchObject({ sessionId });
      process.stdout.write(`RETAINED-SESSION-CHOICE ${JSON.stringify({ chat, enabled, refusal, sourceRunId: f.runId,
        successorRunId: next.id, sessionId, reset: resumed.resetTaskSession, resumedSessionId: resumed.taskResumeSessionId })}\n`);
    } finally {
      await db.update(instanceSettings).set({ experimental: {} }).where(eq(instanceSettings.singletonKey, "default"));
      await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId));
    }
  });

  it.each(["per_run", "task_retry", "task_retry_lost_context"] as const)("a person's new-session Retry attributes its answer to the source question and clears interruption: %s", async route => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "reusable_sandbox_resume_failed", hold: "none" });
    const questionId = randomUUID(), oldSessionId = randomUUID(), newSessionId = randomUUID();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
      await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: userId, conversationState: "waiting" }).where(eq(issues.id, f.issueId));
      await db.insert(issueComments).values({ id: questionId, companyId, issueId: f.issueId, authorType: "user", authorUserId: userId,
        body: "Please answer this saved question.", createdAt: new Date(Date.now() - 120_000) });
      await db.update(heartbeatRuns).set({ nativeSessionId: oldSessionId, createdAt: new Date(Date.now() - 119_000),
        startedAt: new Date(Date.now() - 118_000), contextSnapshot: { issueId: f.issueId,
          ...(route === "task_retry_lost_context" ? {} : { wakeCommentId: questionId }), conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, f.runId));
      expect((await conversationOwedInputs(db, companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(questionId);
      await occupySlot();
      if (route !== "per_run") {
        const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId, observedRunId: f.runId,
          idempotencyKey: randomUUID() });
        await heartbeatService(db).resumeTaskRetry(companyId, retry.requestId!);
      } else await heartbeatService(db).wakeup(agentId, { failedRunId: f.runId,
        source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
      const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
        sql`${heartbeatRuns.id} <> ${f.runId}`));
      expect(next).toBeDefined();
      expect(next!.contextSnapshot).toMatchObject({ forceFreshSession: true, wakeCommentIds: [questionId] });
      const { personRetryOwedQuestionIds } = await import("./fresh-continuation-retry-fold.js");
      expect(await personRetryOwedQuestionIds(db, { companyId, issueId: f.issueId, agentId, sourceRunId: f.runId, userId: "another-person" })).toEqual([]);
      const currentIssue = await issue(f.issueId);
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: f.issueId,
        nativeSessionId: newSessionId, startedAt: new Date(), contextSnapshot: { ...next.contextSnapshot,
          conversationSessionGeneration: currentIssue.conversationSessionGeneration } }).where(eq(heartbeatRuns.id, next.id));
      await db.update(issues).set({ status: "in_progress", executionRunId: next.id, conversationState: "active" }).where(eq(issues.id, f.issueId));
      await publishContinuousNativeReply({ db, cursor: 10,
        execution: { binding: { companyId, issueId: f.issueId, runId: next.id, agentId }, provider: { kind: "pi_rpc" } },
        event: { eventType: "item.completed", runId: next.id, normalizedSessionId: newSessionId,
          sourceEventId: "person-retry-final", itemId: "person-retry-final", turnId: "replacement-turn",
          payload: { kind: "agentMessage", channel: "final", text: "Here is the answer to your saved question." } } });
      const [answered] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.id));
      expect(answered.resultJson?.continuousReplies).toMatchObject({ "person-retry-final": { questionCommentIds: [questionId], commentId: expect.any(String) } });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.id));
      await db.update(issues).set({ executionRunId: null, conversationState: "waiting" }).where(eq(issues.id, f.issueId));
      expect((await conversationOwedInputs(db, companyId, [f.issueId])).has(f.issueId)).toBe(false);
      const presentation = await taskInterruptionPresentation(db, await issue(f.issueId));
      expect(presentation).toBeNull();
      expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
      process.stdout.write("person-retry-answer-proof " + JSON.stringify({ route, sourceRunId: f.runId, successorRunId: next.id,
        oldSessionId, newSessionId, questionId, replies: answered.resultJson?.continuousReplies, owedAfterAnswer: false, presentation }) + "\n");
    } finally { await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  // The five most frequent endings on staging (2026-11-12): each left the task
  // Blocked for a person with no successor run.
  it.each([
    { errorCode: "native_continuation_requires_reconciliation", error: "runner_remote_process_identity_unavailable", runtime: "native" as const },
    { errorCode: "controller_lease_lost", error: "Legacy controller lease lost", runtime: "legacy" as const },
    { errorCode: "process_lost", error: "Process lost -- server may have restarted; retrying once", runtime: "legacy" as const },
    { errorCode: "server_shutdown_interrupted", error: "Interrupted by graceful server shutdown (SIGTERM)", runtime: "legacy" as const,
      status: "interrupted" as const },
    { errorCode: "native_session_interrupted", error: "runner_ingress_auth_failed: Runner ingress did not complete PRP authentication",
      runtime: "native" as const },
  ])("continues a task whose run ended with $errorCode in exactly one fresh run from saved work", async seed => {
    const f = await unfinishedRun(seed);
    await settleUnrecoverableExecutions(db);
    const hold = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!)))[0]!;
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(hold.evidence.automaticRecovery).toBeUndefined();
    await expectOneFreshSuccessor(f);
  }, 60_000);

  // The only native swap failure left on a later staging swap: the Runner
  // resumed a harness that was not suspended or was gone.
  // Exact resume is fixed elsewhere; whatever still fails must fall back.
  it.each([
    { errorCode: "native_session_interrupted",
      error: "runner_ingress_unavailable: runnerd process failed: runner_harness_state_mismatch: resumed_not_suspended" },
    { errorCode: "native_session_interrupted",
      error: "runner_ingress_unavailable: runnerd process failed: runner_harness_state_mismatch: resumed_unavailable" },
    { errorCode: "runner_harness_state_mismatch", error: "runner_harness_state_mismatch: resumed_unavailable" },
  ])("continues a task whose resumed Runner harness was in the wrong state ($error)", async seed => {
    const f = await unfinishedRun({ runtime: "native", ...seed });
    await settleUnrecoverableExecutions(db);
    await expectOneFreshSuccessor(f);
  }, 60_000);

  // Staging: the person had already pressed Retry, and the automatic successor
  // could not carry that authorization forward. That is the system's failure,
  // not the person's: the task continues under its responsible user.
  it("starts the continuation when the failed run's exhaustion hold lands after the continuation was recorded", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_runner_process_exited",
      error: "native_session_recovery_failed: Error: runner_local_connect_failed: runnerd exited unexpectedly" });
    await settleUnrecoverableExecutions(db);
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "native_session_retry_exhausted", fingerprint: `native-retry:${f.runId}`,
      nextAction: "Automatic recovery stopped.", maxAttempts: 3,
      evidence: { runId: f.runId, coordinatorAttempt: 3, recoveryDisposition: "native_session_retry_exhausted" } });
    await deliver();
    await continueHeldExecutions(db); await settleUnrecoverableExecutions(db); await deliver();
    expect(await successors(f.runId)).toHaveLength(1);
  }, 60_000);

  it("keeps a person's newer block when the failed run's exhaustion hold lands after the continuation was recorded", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_runner_process_exited",
      error: "native_session_recovery_failed: Error: runner_local_connect_failed: runnerd exited unexpectedly" });
    await settleUnrecoverableExecutions(db);
    const decisionId = randomUUID();
    await db.update(issues).set({ status: "blocked", statusVersion: 9, lastStatusDecisionId: decisionId, blockedTransitionAt: new Date() })
      .where(eq(issues.id, f.issueId));
    const [late] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "native_session_retry_exhausted", fingerprint: `native-retry:${f.runId}`,
      nextAction: "Automatic recovery stopped.", maxAttempts: 3,
      evidence: { runId: f.runId, coordinatorAttempt: 3, recoveryDisposition: "native_session_retry_exhausted", nativeFailureBlock: { runId: f.runId, statusVersion: 4 } } }).returning();
    await settleUnrecoverableExecutions(db);
    expect(await issue(f.issueId)).toMatchObject({ status: "blocked", lastStatusDecisionId: decisionId });
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, late!.id)))[0]).toMatchObject({ status: "resolved", ownerType: "system" });
  }, 60_000);

  it("continues a task whose automatic retry lost the person's continuation authorization", async () => {
    expect(PERSON_OWNED_FAILURE_CODES).not.toContain("continuation_user_authorization_missing");
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "continuation_user_authorization_missing",
      error: "The automatic retry could not revalidate the original user continuation" });
    await settleUnrecoverableExecutions(db);
    const next = await expectOneFreshSuccessor(f);
    expect(next.responsibleUserId).toBe(userId);
  }, 60_000);

  it("falls back for a failure code nobody has classified yet", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "runner_new_failure_added_next_week" });
    await settleUnrecoverableExecutions(db);
    await expectOneFreshSuccessor(f);
  }, 60_000);

  it("creates one successor when two servers call it at once", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable" });
    const results = await Promise.all([
      ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }),
      ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }),
      settleUnrecoverableExecutions(db).then(() => null),
    ]);
    expect(results.filter(result => result?.kind === "continued")).toHaveLength(1);
    expect(results.filter(result => result && result.kind !== "continued").map(result => result!.kind))
      .toEqual([expect.stringMatching(/already_continued|successor_exists/)]);
    await expectOneFreshSuccessor(f);
    // A later call, from either server or a sweep, adds nothing.
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: expect.stringMatching(/already_continued|successor_exists/) });
    await deliver();
    expect(await successors(f.runId)).toHaveLength(1);
  }, 60_000);

  // Upgrade safety: rows saved by the previous release (a settled-but-blocked
  // no-replay hold, its coordinator still awaiting a runner reattach) and a
  // task already Blocked continue on the first pass after deploy, without Retry.
  it("continues tasks that older releases left blocked by these codes", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable", hold: "settled_blocked", coordinatorState: "awaiting_runner_reattach" });
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toMatchObject({ recoveryActionId: f.actionId });
    await settleUnrecoverableExecutions(db);
    await expectOneFreshSuccessor(f);
  }, 60_000);

  /** A held record from an older release (settled blocked), its source run ended `ageMs` ago with `errorCode`. */
  async function heldBacklog(errorCode: string, ageMs: number) {
    const f = await unfinishedRun({ runtime: "native", errorCode, hold: "settled_blocked" });
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - ageMs) }).where(eq(heartbeatRuns.id, f.runId));
    return f;
  }
  const continuedFrom = async (runId: string) => db.select().from(issueRecoveryActions)
    .where(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${runId}`);
  const evidenceOf = async (actionId: string) =>
    (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, actionId)))[0]!;

  // Catch: DEFERRED.md §2, saved person input must wake the sleeping disposition owner without restart.
  it.each(["retry", "comment", "answer", "remote_cleanup", "old_hold_comment_listed"] as const)("saved person %s wakes disposition without restart and continues once", async route => {
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await occupySlot();
    // Both old-hold routes need make-due AND durable backlog listing.
    let f = route === "retry" || route === "old_hold_comment_listed"
      ? await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000) : null;
    if (f) {
      const endedAt = new Date(Date.now() - 3 * 86_400_000);
      await db.update(heartbeatRuns).set({ createdAt: new Date(endedAt.getTime() - 11 * 60_000),
        startedAt: new Date(endedAt.getTime() - 10 * 60_000), finishedAt: endedAt }).where(eq(heartbeatRuns.id, f.runId));
    }
    const neverDue = { kind: "not_applicable", reason: "previously_ineligible", checks: 1, checkedAt: Date.now(), nextCheckAt: null };
    if (f) await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
      || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
    let unrelated: Awaited<ReturnType<typeof unfinishedRun>> | null = null;
    let passes = 0;
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true,
      onError: error => { errors.push(error); } });
    let requestId = "", commentId: string | null = null, interactionId: string | null = null;
    try {
      await registerExecutionControlWork(coordinator, [{ queue: DELIVERY_QUEUES.executionDisposition,
        run: async () => { passes++; await settleUnrecoverableExecutions(db); },
        next: executionControlSchedule(db).disposition }]).ready;
      expect(passes).toBe(1);
      expect(coordinator.nextWakeAt()).toBeNull();
      f ??= await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked", hold: "settled_blocked" });
      await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
        || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
      if (route === "remote_cleanup") {
        unrelated = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked", hold: "settled_blocked" });
        await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
          || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, unrelated.actionId!));
        const [environment] = await db.insert(environments).values({ name: `wakeedge-${f.runId}`, driver: "sandbox" }).returning();
        await db.insert(environmentLeases).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
          environmentId: environment!.id, provider: "daytona", providerLeaseId: `wakeedge-${f.runId}`, status: "pending_cleanup",
          leasePolicy: "retain_on_failure", cleanupStatus: "failed", metadata: { remoteCwd: "/home/daytona/work", driver: "sandbox" } });
      }
      if (route === "retry") await db.update(issues).set({ conversationAgentId: agentId,
        conversationUserId: userId, conversationState: "waiting" }).where(eq(issues.id, f.issueId));
      const source = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
      const [unknownEffect] = await db.insert(toolInvocations).values({ companyId, agentId, issueId: f.issueId, runId: f.runId,
        toolName: "github.merge_pull_request", riskLevel: "write", status: "executing", startedAt: new Date() }).returning();
      if (route === "retry") {
        const [question] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
          authorUserId: userId, body: "Please answer WAKEEDGE-RETRY.", createdAt: new Date(source.createdAt.getTime() - 1000) }).returning();
        commentId = question.id;
        await db.update(heartbeatRuns).set({ contextSnapshot: { ...source.contextSnapshot, wakeCommentIds: [commentId] } })
          .where(eq(heartbeatRuns.id, f.runId));
        const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId,
          observedRunId: f.runId, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        requestId = retry.requestId!;
      } else {
        if (route !== "answer") {
          const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
            authorUserId: userId, body: "Please answer WAKEEDGE-COMMENT." }).returning();
          commentId = comment.id;
        } else {
          const [answer] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId,
            kind: "ask_user_questions", status: "answered", sourceRunId: f.runId,
            createdByAgentId: agentId, resolvedByUserId: userId,
            resolvedAt: new Date(), payload: { version: 1, questions: [{ id: "scope", label: "What should continue?", options: [] }] },
            result: { version: 1, answers: [{ questionId: "scope", optionIds: [], otherText: "WAKEEDGE-ANSWER" }] } } as never).returning();
          interactionId = answer.id;
        }
        await heartbeatService(db).wakeup(agentId, { source: route === "answer" ? "automation" : "on_demand",
          triggerDetail: route === "answer" ? "system" : "manual", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: userId,
          payload: { issueId: f.issueId, ...(commentId ? { commentId, mutation: "comment" }
            : { interactionId, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered",
              sourceCommentId: null, sourceRunId: f.runId }) },
          contextSnapshot: { issueId: f.issueId, ...(commentId ? { wakeCommentId: commentId }
            : { interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered" }) } });
        const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`, eq(agentWakeupRequests.status, "deferred_issue_execution")));
        expect(saved).toBeDefined();
        requestId = saved.id;
        if (route === "remote_cleanup") expect(saved.payload).toMatchObject({ executionWait: { reason: "remote_cleanup" } });
      }
      const checkAfterSave = (await evidenceOf(f.actionId!)).evidence.freshContinuationCheck;
      if (route === "old_hold_comment_listed") {
        expect(checkAfterSave).toMatchObject({ ...neverDue, nextCheckAt: expect.any(Number) });
        expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100)).toContainEqual(expect.objectContaining({ runId: f.runId }));
      }
      if (unrelated) expect((await evidenceOf(unrelated.actionId!)).evidence.freshContinuationCheck).toEqual(neverDue);
      process.stdout.write(`WAKEEDGE-SAVED ${JSON.stringify({ route, issueId: f.issueId, sourceRunId: f.runId,
        actionId: f.actionId, requestId, commentId, interactionId, passes, checkAfterSave })}\n`);
      const fixture = f;
      await expect.poll(async () => {
        const hold = await evidenceOf(fixture.actionId!);
        return { passes: passes > 1, continuation: Boolean(hold.evidence.freshContinuation) };
      }, { timeout: 22_000, interval: 50 }).toEqual({ passes: true, continuation: true });
      expect(checkAfterSave).toMatchObject({ ...neverDue, nextCheckAt: expect.any(Number) });
      expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
      // Normal receipt/continuation admission, never a direct fallback call or a restart.
      for (let pass = 0; pass < 3; pass++) {
        if (route === "retry") await heartbeatService(db).resumeTaskRetry(companyId, requestId);
        await deliver();
        await heartbeatService(db).resumeQueuedRuns();
      }
      const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.issueId, f.issueId), sql`${heartbeatRuns.id} <> ${f.runId}`));
      expect(next).toHaveLength(1);
      expect(next[0]!.sessionIdBefore).toBeNull();
      if (route === "retry") expect(next[0]!.contextSnapshot?.forceFreshSession).toBe(true);
      if (commentId) expect(next[0]!.contextSnapshot?.wakeCommentIds).toContain(commentId);
      if (interactionId) {
        expect(next[0]!.contextSnapshot?.interactionId).toBe(interactionId);
        expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interactionId)))[0]!.result)
          .toMatchObject({ answers: [{ otherText: "WAKEEDGE-ANSWER" }] });
      }
      expect(await db.select().from(toolInvocations).where(eq(toolInvocations.issueId, f.issueId)))
        .toEqual([expect.objectContaining({ id: unknownEffect.id, runId: f.runId, status: "executing" })]);
      expect((await evidenceOf(f.actionId!)).evidence.freshContinuationSettlement).toMatchObject({ replay: "none" });
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.status).toBe("failed");
      if (unrelated) expect((await evidenceOf(unrelated.actionId!)).evidence.freshContinuationCheck).toEqual(neverDue);
      await expect.poll(() => coordinator.nextWakeAt(), { timeout: 20_000, interval: 50 }).toBeNull();
      const settledPasses = passes;
      await new Promise(resolve => setTimeout(resolve, 100));
      expect(passes).toBe(settledPasses);
      expect(errors).toEqual([]);
      process.stdout.write(`WAKEEDGE-GREEN ${JSON.stringify({ route, issueId: f.issueId, sourceRunId: f.runId,
        requestId, successorRunId: next[0]!.id, commentId, interactionId, passes, nextWakeAt: coordinator.nextWakeAt(),
        sourceStatus: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.status,
        unknownEffectStatus: "executing", replay: "none" })}\n`);
    } finally {
      process.stdout.write(`WAKEEDGE-END ${JSON.stringify({ route, requestId, passes, errors: errors.map(String),
        hold: f?.actionId ? await evidenceOf(f.actionId) : null,
        receipt: requestId ? (await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
          payload: agentWakeupRequests.payload })
          .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0] : null })}\n`);
      await coordinator.stop();
    }
  }, 70_000);

  it.each(["system", "automatic_owed", "no_hold", "rollback", "retry_system", "retry_no_hold", "retry_rollback"] as const)(
    "saved-input disposition wake preserves %s behavior", async control => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked",
      hold: control.endsWith("no_hold") ? "none" : "settled_blocked" });
    if (f.actionId) await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
      || ${JSON.stringify({ freshContinuationCheck: { kind: "not_applicable", checkedAt: Date.now(), nextCheckAt: null } })}::jsonb` })
      .where(eq(issueRecoveryActions.id, f.actionId));
    const notifications: number[] = [];
    const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.executionDisposition, () => { notifications.push(Date.now()); });
    try {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "WAKEEDGE-CONTROL",
        ...(control === "automatic_owed" ? { createdAt: new Date(Date.now() - 120_000) } : {}) }).returning();
      if (control === "automatic_owed") {
        // The failed turn already owed C. Its automatic successor carries C
        // again; neither that run nor its system receipt is a person's write.
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, wakeCommentIds: [comment.id] } })
          .where(eq(heartbeatRuns.id, f.runId));
        await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, status: "failed", retryOfRunId: f.runId,
          scheduledRetryReason: "transient_failure", contextSnapshot: { issueId: f.issueId, wakeCommentIds: [comment.id],
            previousRunId: f.runId, wakeReason: "issue_recovery_action_restored" } });
      }
      const save = async (database: typeof db) => {
        if (control.startsWith("retry_")) return requestTaskRetry({ db: database, companyId, issueId: f.issueId,
          actorId: userId, observedRunId: f.runId, idempotencyKey: randomUUID(),
          ...(control === "retry_system" ? { initiatedBy: "restart_recovery" as const } : {}) });
        return heartbeatService(database).wakeup(agentId, { source: "on_demand", triggerDetail: "manual",
          reason: control === "automatic_owed" ? "issue_recovery_action_restored" : "issue_commented",
          requestedByActorType: control === "system" || control === "automatic_owed" ? "system" : "user", requestedByActorId: userId,
          payload: { issueId: f.issueId, commentId: comment.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id } });
      };
      await occupySlot();
      const before = (await evidenceOf(f.actionId ?? "00000000-0000-0000-0000-000000000000"))?.evidence;
      if (control.endsWith("rollback")) await expect(db.transaction(async tx => {
        await save(tx as unknown as typeof db);
        expect(notifications).toEqual([]); // A released savepoint is not an outer commit.
        throw new Error("rollback saved input");
      })).rejects.toThrow("rollback saved input");
      else await save(db);
      // The existing work-signal protocol may notify after rollback to reconcile
      // an uncertain XID; no receipt or recovery decision may have committed.
      if (!control.endsWith("rollback")) expect(notifications).toEqual([]);
      if (f.actionId) expect((await evidenceOf(f.actionId)).evidence).toEqual(before);
      if (control.endsWith("rollback")) expect(await db.select().from(agentWakeupRequests)
        .where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)).toHaveLength(0);
      process.stdout.write(`WAKEEDGE-CONTROL ${JSON.stringify({ control, issueId: f.issueId, dispositionNotifications: notifications.length })}\n`);
    } finally { unsubscribe(); }
  }, 60_000);

  // BUGS-41 v5 §7.1: obtain the hand-back through the exact producer run-control calls.
  it("handback_not_person keeps the real producer's receipt from making a hold due", async () => {
    const f = await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000);
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "ACKNOWLEDGED BUT UNANSWERED" }).returning();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
        [comment.id]: { status: "acknowledged", acknowledgedAt: new Date().toISOString() },
      } } }).where(eq(heartbeatRuns.id, f.runId));
      const neverDue = { kind: "not_applicable", reason: "retained_chat_session_cannot_resume", nextCheckAt: null };
      await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
        || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
      // An ancillary effective blocker need not carry a source run marker.
      // A hand-back is still not a person's own act for ANY hold of this task.
      const [ancillary] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId,
        kind: "active_run_watchdog", status: "active", ownerType: "board", cause: "native_continuation_requires_reconciliation",
        nextAction: "Waiting for the previous execution to settle.",
        fingerprint: `handback-ancillary:${f.runId}`, evidence: { freshContinuationCheck: neverDue } }).returning();
      const before = JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck);
      const ancillaryBefore = JSON.stringify(ancillary.evidence.freshContinuationCheck);
      const notifications: number[] = [];
      const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.executionDisposition, () => notifications.push(Date.now()));
      try {
        await requeueContinuousUnanswered(db, { id: f.runId, companyId });
        const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
        const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id,
          String(source.resultJson!.continuousUnansweredWakeId)));
        expect(wake).toMatchObject({ requestedByActorType: "user", status: "deferred_issue_execution" });
        expect(wake.payload?.preDispatchInputOnly).not.toBe(true);
        expect(notifications).toEqual([]); // The real producer itself never signals disposition.
        // Check the saved-receipt consumer on that real row as well. This is
        // the predicate regression (fix2's actor-only helper signals here),
        // not a claim that the producer currently calls this notification.
        await db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, f.issueId))).for("update");
          await notifySavedPersonExecutionDisposition(tx, { companyId, issueId: f.issueId, actorType: wake.requestedByActorType, wake });
        });
        expect(notifications).toEqual([]);
        expect(JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck)).toBe(before);
        expect(JSON.stringify((await evidenceOf(ancillary.id)).evidence.freshContinuationCheck)).toBe(ancillaryBefore);
        expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100)).not.toContainEqual(expect.objectContaining({ runId: f.runId }));
        await continueHeldExecutions(db);
        expect(await continuedFrom(f.runId)).toHaveLength(0);
        expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
          sql`${heartbeatRuns.id} <> ${f.runId}`))).toHaveLength(0);
        process.stdout.write(`WAKEEDGE-FIX3 ${JSON.stringify({ cell: "handback_not_person", issueId: f.issueId,
          sourceRunId: f.runId, wakeId: wake.id, notifications: notifications.length, before,
          after: JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck),
          ancillaryHoldId: ancillary.id, ancillaryUnchanged: true, successors: 0 })}\n`);
      } finally { unsubscribe(); }
    } finally { await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  /** H belongs to R0; only later failed R1 names the real producer's W1. */
  async function laterRunHandback(hold: "none" | "settled") {
    const f = await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000);
    const oldEnd = new Date(Date.now() - 3 * 86_400_000), laterEnd = new Date(Date.now() - 2 * 86_400_000);
    await db.update(heartbeatRuns).set({ createdAt: new Date(oldEnd.getTime() - 11 * 60_000),
      startedAt: new Date(oldEnd.getTime() - 10 * 60_000), finishedAt: oldEnd }).where(eq(heartbeatRuns.id, f.runId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "LATER RUN ACKNOWLEDGED BUT UNANSWERED", createdAt: new Date(laterEnd.getTime() - 30_000) }).returning();
    const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, runtimeMode: "native", status: "failed",
      // Exercise both indexed task links, without a coincidental second link.
      issueId: hold === "none" ? f.issueId : null, nativeIssueId: hold === "settled" ? f.issueId : null,
      responsibleUserId: userId, errorCode: "native_restart_recovery_blocked", error: "native_restart_recovery_blocked",
      createdAt: new Date(laterEnd.getTime() - 11 * 60_000), startedAt: new Date(laterEnd.getTime() - 10 * 60_000), finishedAt: laterEnd,
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" }, resultJson: { queuedSteeringAcknowledgements: {
        [comment.id]: { status: "acknowledged", acknowledgedAt: new Date(laterEnd.getTime() - 20_000).toISOString() },
      } } }).returning();
    const neverDue = { kind: "not_applicable", reason: "retained_chat_session_cannot_resume", nextCheckAt: null };
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
      || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
    let laterHoldId: string | null = null;
    if (hold === "settled") {
      const [laterHold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId,
        kind: "active_run_watchdog", status: "resolved", outcome: "blocked", resolvedAt: laterEnd, ownerType: "board",
        returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `later-handback:${later.id}`,
        nextAction: "Automatic recovery stopped.", evidence: { runId: later.id, nativeFailureBlock: { runId: later.id, statusVersion: 4 },
          automaticRecovery: { policy: "preserve_without_replay_v1", runId: later.id, replay: "blocked", actionOutcome: "unknown",
            recordedAt: laterEnd.toISOString() }, freshContinuationCheck: neverDue } }).returning();
      laterHoldId = laterHold.id;
    }
    await requeueContinuousUnanswered(db, { id: later.id, companyId });
    const [producedBy] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, later.id));
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id,
      String(producedBy.resultJson!.continuousUnansweredWakeId)));
    expect(wake).toMatchObject({ companyId, requestedByActorType: "user", status: "deferred_issue_execution" });
    expect(wake.payload?.preDispatchInputOnly).not.toBe(true);
    expect(wake.requestedAt.getTime()).toBeGreaterThan(oldEnd.getTime());
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    return { ...f, source, later: producedBy, wake, laterHoldId, commentId: comment.id };
  }

  async function personAskedFor(issueId: string, runId: string) {
    const { personAsked } = interruptionEligibility({ now: new Date(), companyId: sql`${companyId}::uuid`,
      issueId: sql`${issueId}::uuid`, sourceRunId: sql`${runId}` });
    const [result] = await db.select({ asked: personAsked }).from(issues).where(eq(issues.id, issueId));
    return result.asked;
  }

  // BUGS-41 v5 §7.1(ii): hand-back ownership follows ANY run of the company/task, not a hold's source.
  it.each(["none", "settled"] as const)("later_run_handback_not_person with later run hold %s", async hold => {
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    const notifications: number[] = [];
    const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.executionDisposition, () => notifications.push(Date.now()));
    try {
      const f = await laterRunHandback(hold);
      const before = JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck);
      const laterBefore = f.laterHoldId ? JSON.stringify((await evidenceOf(f.laterHoldId)).evidence.freshContinuationCheck) : null;
      const ownTs = await isPersonOwnWake(f.wake, db);
      const [ownSql] = await db.select({ own: isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`,
        companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
        payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` }) })
        .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
      const asked = await personAskedFor(f.issueId, f.runId);
      await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, f.issueId))).for("update");
        await notifySavedPersonExecutionDisposition(tx, { companyId, issueId: f.issueId, wake: f.wake });
      });
      const after = JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck);
      const laterAfter = f.laterHoldId ? JSON.stringify((await evidenceOf(f.laterHoldId)).evidence.freshContinuationCheck) : null;
      const listed = (await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100)).some(row => row.runId === f.runId);
      await continueHeldExecutions(db);
      const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`(${heartbeatRuns.issueId} = ${f.issueId} or ${heartbeatRuns.nativeIssueId} = ${f.issueId})`,
        sql`${heartbeatRuns.id} not in (${f.runId}::uuid, ${f.later.id}::uuid)`));
      process.stdout.write(`WAKEEDGE-FIX3B ${JSON.stringify({ cell: "later_run_handback_not_person", hold, issueId: f.issueId,
        sourceRunId: f.runId, laterRunId: f.later.id, wakeId: f.wake.id, ownTs, ownSql: ownSql.own, personAsked: asked,
        notifications: notifications.length, before, after, laterBefore, laterAfter, listed, successors: next.length })}\n`);
      expect.soft(ownTs).toBe(false);
      expect.soft(ownSql.own).toBe(false);
      expect.soft(asked).toBe(false);
      expect.soft(notifications).toEqual([]);
      expect.soft(after).toBe(before);
      expect.soft(laterAfter).toBe(laterBefore);
      expect.soft(listed).toBe(false);
      expect(next).toHaveLength(0);
    } finally { unsubscribe(); await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  it("later_run_handback_then_real_person_comment delivers once at task scope without continuing H or a system successor", async () => {
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await occupySlot();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      const f = await laterRunHandback("settled");
      expect(await personAskedFor(f.issueId, f.runId)).toBe(false);
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "A REAL NEW PERSON ACT AFTER W1" }).returning();
      await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: f.issueId, commentId: comment.id },
        contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id } });
      const [personWake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`));
      expect(personWake).toBeDefined();
      expect(await isPersonOwnWake(personWake, db)).toBe(true);
      expect(await personAskedFor(f.issueId, f.runId)).toBe(true);
      const listed = await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100);
      // Reference §5.iii: "Every refusal in the continuation path saves the message and names the hold."
      // "Step 4: a new conversation, not a replay." §6.iii: the saved row is reconsidered under ordinary admission.
      // H is superseded by the newest failed run's hold; delivery belongs to the task, not H's listing.
      const passes = [];
      for (let pass = 0; pass < 2; pass++) {
        passes.push(await continueHeldExecutions(db)); await deliver(); await heartbeatService(db).resumeQueuedRuns();
      }
      const next = await db.select({ run: heartbeatRuns, actorType: agentWakeupRequests.requestedByActorType })
        .from(heartbeatRuns).leftJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId)))
        .where(and(eq(heartbeatRuns.companyId, companyId),
          sql`(${heartbeatRuns.issueId} = ${f.issueId} or ${heartbeatRuns.nativeIssueId} = ${f.issueId}
            or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId})`,
          sql`${heartbeatRuns.id} not in (${f.runId}::uuid, ${f.later.id}::uuid)`));
      const deliveredCommentRuns = next.filter(({ run }) => run.contextSnapshot?.wakeCommentId === comment.id
        || (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(comment.id));
      const continuationsNamingH = next.filter(({ run }) => {
        const context = run.contextSnapshot;
        const explicit = context?.explicitUserContinuation as { recoveryActionIds?: string[] } | undefined;
        return context?.recoveryActionId === f.actionId || context?.freshContinuationIsolation === f.actionId
          || explicit?.recoveryActionIds?.includes(f.actionId!);
      });
      const systemActorSuccessors = next.filter(({ actorType }) => actorType === "system");
      const counts = { deliveredCommentRuns: deliveredCommentRuns.length,
        continuationsNamingH: continuationsNamingH.length, systemActorSuccessors: systemActorSuccessors.length };
      process.stdout.write(`WAKEEDGE-FIX3C ${JSON.stringify({ cell: "later_run_handback_then_real_person_comment", issueId: f.issueId,
        oldSourceRunId: f.runId, oldHoldId: f.actionId, laterRunId: f.later.id, effectiveHoldId: f.laterHoldId,
        handbackWakeId: f.wake.id, personWakeId: personWake.id, commentId: comment.id,
        personAskedOldHold: await personAskedFor(f.issueId, f.runId), listedRunIds: listed.map(row => row.runId), passes,
        blocker: await getExecutionBlocker(db, companyId, f.issueId), oldHold: await evidenceOf(f.actionId!),
        latestHold: await evidenceOf(f.laterHoldId!), counts,
        successors: next.map(({ run, actorType }) => ({ id: run.id, wakeupRequestId: run.wakeupRequestId,
          actorType, contextSnapshot: run.contextSnapshot })) })}\n`);
      expect.soft(counts.deliveredCommentRuns).toBe(1);
      expect.soft(counts.continuationsNamingH).toBe(0);
      expect(counts.systemActorSuccessors).toBe(0);
    } finally { await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  // Never-OK: BUGS-77, a person's saved comment must not disappear behind two holds.
  it.each(["single_hold_person", "two_holds_agent", "two_holds_two_people", "old_human_gate",
    "old_restore_hold", "old_cleanup_pending", "old_writer_alive", "old_operator_stop",
    "old_remote_unconfirmed", "old_remote_confirmed", "old_remote_wrong_run"] as const)("bugs77 %s", async cell => {
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await occupySlot();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      const single = cell === "single_hold_person";
      const actor = cell === "two_holds_agent" ? "agent" : "user";
      const f: Awaited<ReturnType<typeof heldBacklog>> & {
        later?: typeof heartbeatRuns.$inferSelect; laterHoldId?: string | null;
      } = single ? await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000) : await laterRunHandback("settled");
      if (single) {
        const ended = new Date(Date.now() - 3 * 86_400_000);
        await db.update(heartbeatRuns).set({ createdAt: new Date(ended.getTime() - 60_000), finishedAt: ended }).where(eq(heartbeatRuns.id, f.runId));
        await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, { kind: "not_applicable", reason: "retained_chat_session_cannot_resume" });
      }
      if (cell === "old_human_gate") await db.update(issueRecoveryActions).set({ ownerUserId: userId }).where(eq(issueRecoveryActions.id, f.actionId!));
      if (cell === "old_restore_hold") await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
        || '{"workspaceRestoreFailure":"restore_unsafe_archive"}'::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
      if (cell === "old_cleanup_pending") await db.update(nativeRunFinalizations).set({ leaseOwner: "bugs77-live-owner" }).where(eq(nativeRunFinalizations.runId, f.runId));
      if (cell === "old_writer_alive") await db.update(heartbeatRuns).set(await liveIdentity()).where(eq(heartbeatRuns.id, f.runId));
      if (cell === "old_operator_stop") await db.update(heartbeatRuns).set({ resultJson: { operatorInterrupted: true } }).where(eq(heartbeatRuns.id, f.runId));
      if (cell.startsWith("old_remote_")) {
        const [environment] = await db.insert(environments).values({ name: `bugs77-${cell}`, driver: "sandbox" }).returning();
        const [lease] = await db.insert(environmentLeases).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
          environmentId: environment.id, provider: "daytona", providerLeaseId: `bugs77-${f.runId}`, status: "released",
          leasePolicy: "retain_on_failure", cleanupStatus: "success", releasedAt: new Date() }).returning();
        if (cell !== "old_remote_unconfirmed") {
          const receipt = remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" })!;
          await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination: { ...receipt,
            ...(cell === "old_remote_wrong_run" ? { runId: randomUUID() } : {}) } } }).where(eq(environmentLeases.id, lease.id));
        }
      }
      const [effect] = await db.insert(toolInvocations).values({ companyId, agentId, issueId: f.issueId, runId: f.runId,
        toolName: "github.merge_pull_request", riskLevel: "write", status: "executing", startedAt: new Date() }).returning();
      const before = await evidenceOf(f.actionId!);
      const commentIds: string[] = [], wakeIds: string[] = [];
      for (let index = 0; index < (cell === "two_holds_two_people" ? 2 : 1); index++) {
        const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: actor,
          ...(actor === "user" ? { authorUserId: userId } : { authorAgentId: agentId }), body: `BUGS-77 ${cell} input ${index}` }).returning();
        commentIds.push(comment.id);
        await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
          requestedByActorType: actor, requestedByActorId: actor === "user" ? userId : agentId,
          payload: { issueId: f.issueId, commentId: comment.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id } });
        const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          sql`${agentWakeupRequests.payload}->>'commentId' = ${comment.id}`));
        wakeIds.push(wake.id);
      }
      const passes = [];
      for (let pass = 0; pass < 2; pass++) {
        passes.push(await continueHeldExecutions(db)); await deliver(); await heartbeatService(db).resumeQueuedRuns();
      }
      const excluded = [f.runId, ...(f.later ? [f.later.id] : [])];
      const next = await db.select({ run: heartbeatRuns, actorType: agentWakeupRequests.requestedByActorType })
        .from(heartbeatRuns).leftJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
        .where(and(eq(heartbeatRuns.companyId, companyId),
          sql`(${heartbeatRuns.issueId} = ${f.issueId} or ${heartbeatRuns.nativeIssueId} = ${f.issueId}
            or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId})`,
          sql`${heartbeatRuns.id} not in (${sql.join(excluded.map(id => sql`${id}::uuid`), sql`, `)})`));
      const wakes = await db.select().from(agentWakeupRequests).where(inArray(agentWakeupRequests.id, wakeIds));
      const after = await evidenceOf(f.actionId!);
      const latestHold = await evidenceOf((f.laterHoldId ?? f.actionId)!);
      const [retired] = await db.select({ run: heartbeatRuns, finalization: nativeRunFinalizations, replacementPending: nativeReplacementPending()! })
        .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
        .where(eq(heartbeatRuns.id, f.runId));
      const expected = single || cell === "two_holds_two_people" || cell === "old_remote_confirmed" ? 1 : 0;
      process.stdout.write(`BUGS77 ${JSON.stringify({ cell, issueId: f.issueId, sourceRunId: f.runId,
        latestRunId: f.later?.id ?? f.runId, oldHoldId: f.actionId,
        latestHoldId: f.laterHoldId ?? f.actionId, commentIds, wakeIds, passes, expected,
        before, after, latestHold, retired, wakes, successors: next,
        sourceLeases: await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, f.runId)),
        unknownEffect: (await db.select().from(toolInvocations).where(eq(toolInvocations.id, effect.id)))[0] })}\n`);
      expect((await db.select().from(toolInvocations).where(eq(toolInvocations.id, effect.id)))[0].status).toBe("executing");
      expect(next).toHaveLength(expected);
      if (expected) {
        expect(retired.run.resultJson?.freshContinuationSupersededAt).toEqual(expect.any(String));
        expect(retired.finalization.failureDetail?.replacementDenied).toBe("fresh_continuation");
        expect(retired.replacementPending).toBe(false);
        expect((latestHold.evidence.freshContinuation as { unverifiedActions: string[] }).unverifiedActions).toContain("github.merge_pull_request");
        expect(next[0].actorType).toBe("user");
        for (const id of commentIds) expect(next[0].run.contextSnapshot?.wakeCommentIds).toContain(id);
        for (const wake of wakes) expect(wake.runId).toBe(next[0].run.id);
        if (!single) {
          expect(after.evidence.freshContinuation).toBeUndefined();
          expect(after.evidence.automaticRecoveryHistory).toEqual(before.evidence.automaticRecovery);
          expect(after.evidence.executionReconciliation).toMatchObject({ runId: f.runId, providerStopped: true,
            providerStopProof: cell === "old_remote_confirmed" ? "remote_termination_receipt" : "writer_ended" });
        }
      } else {
        expect(after.evidence.automaticRecovery).toEqual(before.evidence.automaticRecovery);
        expect(after.evidence.executionReconciliation).toBeUndefined();
      }
    } finally { await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  it("old_hold_unrelated_stays unlisted even when its existing check is due", async () => {
    const f = await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000);
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, { kind: "not_applicable", reason: "retained_chat_session_cannot_resume" });
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck,nextCheckAt}', ${JSON.stringify(Date.now() - 1)}::jsonb)` }).where(eq(issueRecoveryActions.id, f.actionId!));
    const before = JSON.stringify((await evidenceOf(f.actionId!)).evidence);
    expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100)).not.toContainEqual(expect.objectContaining({ runId: f.runId }));
    await continueHeldExecutions(db);
    expect(await successors(f.runId)).toHaveLength(0);
    expect(JSON.stringify((await evidenceOf(f.actionId!)).evidence)).toBe(before);
    process.stdout.write(`WAKEEDGE-FIX3 ${JSON.stringify({ cell: "old_hold_unrelated_stays", issueId: f.issueId,
      sourceRunId: f.runId, listed: false, successors: 0, unchanged: true })}\n`);
  }, 60_000);

  it.each(["comment", "retry"] as const)("rollback_no_commit %s awaits the reread pass without granting work", async route => {
    await occupySlot();
    let passes = 0;
    const errors: unknown[] = [];
    let finishPass!: () => void;
    const rereadFinished = new Promise<void>(resolve => { finishPass = resolve; });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    try {
      await registerExecutionControlWork(coordinator, [{ queue: DELIVERY_QUEUES.executionDisposition,
        run: async () => { await settleUnrecoverableExecutions(db); if (++passes > 1) finishPass(); },
        next: executionControlSchedule(db).disposition }]).ready;
      const f = await heldBacklog("native_restart_recovery_blocked", 3 * 86_400_000);
      const neverDue = { kind: "not_applicable", reason: "retained_chat_session_cannot_resume", nextCheckAt: null };
      await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
        || ${JSON.stringify({ freshContinuationCheck: neverDue })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
      const before = JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck);
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
        authorUserId: userId, body: "ROLLED BACK RECEIPT" }).returning();
      await expect(db.transaction(async tx => {
        const database = tx as unknown as typeof db;
        if (route === "retry") await requestTaskRetry({ db: database, companyId, issueId: f.issueId, actorId: userId,
          observedRunId: f.runId, idempotencyKey: randomUUID() });
        else await heartbeatService(database).wakeup(agentId, { source: "on_demand", triggerDetail: "manual",
          reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
          payload: { issueId: f.issueId, commentId: comment.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id } });
        throw new Error("rollback saved input");
      })).rejects.toThrow("rollback saved input");
      // Await the actual post-rollback reread, not a fixed sleep or merely its notification.
      await expect.poll(() => passes, { timeout: 22_000, interval: 50 }).toBeGreaterThan(1);
      await rereadFinished;
      await coordinator.stop(); // Includes the pass's pending/deadline read and finally.
      expect(await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)).toHaveLength(0);
      expect(JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck)).toBe(before);
      expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
        sql`${heartbeatRuns.id} <> ${f.runId}`))).toHaveLength(0);
      expect(errors).toEqual([]);
      process.stdout.write(`WAKEEDGE-FIX3 ${JSON.stringify({ cell: "rollback_no_commit", route, issueId: f.issueId,
        sourceRunId: f.runId, passes, wakes: 0, before, after: JSON.stringify((await evidenceOf(f.actionId!)).evidence.freshContinuationCheck),
        successors: 0 })}\n`);
    } finally { await coordinator.stop(); }
  }, 70_000);

  it("person-own wake TS and SQL agree on person, hand-back, input-only and system rows", async () => {
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, agentId));
    try {
      const f = await laterRunHandback("none");
      const labels = ["person_comment", "handback", "preDispatchInputOnly", "system", "interaction_retained", "postpress", "automatic_retry", "later_run_handback"];
      const ids = [...labels.slice(0, -1).map(() => randomUUID()), f.wake.id];
      await db.update(heartbeatRuns).set({ resultJson: { continuousUnansweredWakeId: ids[1] } }).where(eq(heartbeatRuns.id, f.runId));
      for (const [index, id] of ids.slice(0, -1).entries()) await db.insert(agentWakeupRequests).values({ id, companyId, agentId,
        source: "on_demand", status: "deferred_issue_execution", reason: "issue_commented",
        requestedByActorType: index === 3 ? "system" : "user",
        idempotencyKey: index === 4 ? `interaction-retained:${f.runId}:${id}` : index === 5 ? `person-stop-postpress:${f.runId}:${id}` : null,
        payload: { issueId: f.issueId, ...(index === 2 ? { preDispatchInputOnly: true } : {}),
          ...(index === 6 ? { taskRetry: { initiatedBy: "restart_recovery" } } : {}) } });
      const rows = await db.select({ wake: agentWakeupRequests, own: isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`,
        companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
        payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` }) })
        .from(agentWakeupRequests).where(inArray(agentWakeupRequests.id, ids));
      for (const row of rows) {
        const expected = row.wake.id === ids[0], ownTs = await isPersonOwnWake(row.wake, db);
        expect.soft(ownTs).toBe(expected);
        expect.soft(row.own).toBe(expected);
        process.stdout.write(`WAKEEDGE-FIX3 ${JSON.stringify({ cell: "ts_sql_agree", kind: labels[ids.indexOf(row.wake.id)],
          wakeId: row.wake.id, ts: ownTs, sql: row.own })}\n`);
      }
    } finally { await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, agentId)); }
  }, 60_000);

  it("continues only recent interruptions from the held backlog, newest first, and leaves the rest untouched (staging herd)", async () => {
    // paperclip.staging, 22:53Z: the first release with the fallback continued 176 held tasks in 30 minutes;
    // 74 had a source run that ended more than 7 days ago, many with configuration or provider failures.
    const HOUR = 60 * 60_000;
    const recentOld = await heldBacklog("native_restart_recovery_blocked", 6 * HOUR);
    const recentNew = await heldBacklog("native_continuation_requires_reconciliation", 1 * HOUR);
    const weekOld = await heldBacklog("native_restart_recovery_blocked", 3 * 24 * HOUR);
    const monthOld = await heldBacklog("native_session_interrupted", 28 * 24 * HOUR);
    const providerFailure = await heldBacklog("runner_remote_provider_artifact_incompatible", 2 * HOUR);
    const adapterFailure = await heldBacklog("adapter_failed", 2 * HOUR);
    const untouched = [weekOld, monthOld, providerFailure, adapterFailure];
    const before = await Promise.all(untouched.map(f => evidenceOf(f.actionId!)));

    expect(await continueHeldExecutions(db, new Date(), 1)).toMatchObject({ continued: 1 });
    expect(await continuedFrom(recentNew.runId)).toHaveLength(1);
    expect(await continuedFrom(recentOld.runId)).toHaveLength(0);
    for (let pass = 0; pass < 3; pass += 1) await continueHeldExecutions(db, new Date());
    expect(await continuedFrom(recentOld.runId)).toHaveLength(1);
    for (const [index, f] of untouched.entries()) {
      expect(await continuedFrom(f.runId)).toHaveLength(0);
      const after = await evidenceOf(f.actionId!);
      expect({ status: after.status, evidence: after.evidence, updatedAt: after.updatedAt })
        .toEqual({ status: before[index]!.status, evidence: before[index]!.evidence, updatedAt: before[index]!.updatedAt });
    }
  }, 120_000);

  it("paces the held backlog to ten continuations a minute per server", async () => {
    const records = [];
    for (let index = 0; index < 12; index += 1) records.push(await heldBacklog("native_restart_recovery_blocked", (index + 1) * 60_000));
    const now = new Date();
    for (let pass = 0; pass < 4; pass += 1) await continueHeldExecutions(db, now);
    const started = (await Promise.all(records.map(f => continuedFrom(f.runId)))).filter(rows => rows.length > 0).length;
    expect(started).toBe(10);
    // The next minute has room again.
    await continueHeldExecutions(db, new Date(now.getTime() + 61_000));
    expect((await Promise.all(records.map(f => continuedFrom(f.runId)))).filter(rows => rows.length > 0).length).toBe(12);
  }, 180_000);

  const sweepWake = (issueId: string) => heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system",
    reason: "issue_continuation_needed", payload: { issueId }, requestedByActorType: "system",
    requestedByActorId: "idle-task-sweep", contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" } });
  const pendingRecord = async (issueId: string) => (await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->'freshContinuation' is not null`)))[0];

  // An ordinary system wake (the idle-task sweep's) reaches the fallback. The
  // continuation is recorded pending and counts as delivered only once a run
  // for it exists.
  it("records a pending continuation for an ordinary continuation wake and delivers it once", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable", hold: "settled_blocked" });
    await occupySlot();
    expect(await sweepWake(f.issueId)).toBeNull();
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    expect((await pendingRecord(f.issueId))!.evidence).toMatchObject({ continuationDelivery: "pending",
      freshContinuation: { sourceRunId: f.runId, trigger: "continuation_wake", delivery: "recorded" } });
    // A second sweep wake adds nothing.
    expect(await sweepWake(f.issueId)).toBeNull();
    await deliver();
    expect(await successors(f.runId)).toHaveLength(1);
    expect((await pendingRecord(f.issueId))!.evidence.continuationDelivery).toBe("delivered");
  }, 60_000);

  it("runs a person's Retry pressed before delivery as the recorded isolated continuation, never in the shared directory", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ projectId: null, projectWorkspaceId: null, executionWorkspaceId: null }).where(eq(issues.id, f.issueId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    await occupySlot();
    const taskRuns = async () => db.select().from(heartbeatRuns).where(and(
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
    const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId, observedRunId: f.runId, idempotencyKey: randomUUID() })
      .catch((error: unknown) => ({ error: String(error) }));
    await deliver();
    expect(retry).toMatchObject({ accepted: true });
    const retryWake = async () => (await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, (retry as { requestId: string }).requestId)))[0];
    const runs = await taskRuns();
    expect(runs).toHaveLength(1);
    expect(await retryWake()).toMatchObject({ status: "coalesced", runId: runs[0]!.id });
    expect(runs[0]!.contextSnapshot).toMatchObject({ freshContinuationIsolation: f.actionId });
    expect(await readFreshWorkspaceReadiness(db, runs[0]!)).toMatchObject({ mode: "fresh_isolated_workspace", retryIntentId: f.actionId });
    const endedAt = new Date();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: endedAt })
      .where(and(eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.contextSnapshot}->>'issueId' <> ${f.issueId}`));
    await heartbeatService(db).cancelRun(runs[0]!.id);
    await heartbeatService(db).resumeQueuedRuns();
    await deliver();
    const later = (await taskRuns()).filter(run => run.id !== runs[0]!.id);
    expect(later.filter(run => run.wakeupRequestId === (retry as { requestId: string }).requestId
      || run.contextSnapshot?.wakeReason === "task_retry")).toEqual([]);
    expect(await retryWake()).toMatchObject({ status: "coalesced", runId: runs[0]!.id });
  }, 60_000);

  it("consumes a person's Retry exactly once when the server stops right after admitting the isolated continuation", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ projectId: null, projectWorkspaceId: null, executionWorkspaceId: null }).where(eq(issues.id, f.issueId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    await occupySlot();
    const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId, observedRunId: f.runId, idempotencyKey: randomUUID() });
    expect(retry).toMatchObject({ accepted: true });
    const retryWake = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!)))[0];
    const taskRuns = async () => db.select().from(heartbeatRuns).where(and(
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
    const admitted = await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_recovery_action_restored", idempotencyKey: `execution-reconciliation:${f.actionId}`,
      payload: { issueId: f.issueId, recoveryActionId: f.actionId }, requestedByActorType: "system", requestedByActorId: "execution-recovery",
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, recoveryActionId: f.actionId, previousRunId: f.runId, retryOfRunId: f.runId,
        forceFreshSession: true, wakeReason: "issue_recovery_action_restored", source: "execution.reconciled",
        freshContinuationIsolation: f.actionId } });
    expect(admitted).toBeTruthy();
    expect(await retryWake()).toMatchObject({ status: "coalesced", runId: admitted!.id });
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null })
      .where(eq(agentWakeupRequests.id, retry.requestId!));
    await deliver();
    expect((await taskRuns()).map(run => run.id)).toEqual([admitted!.id]);
    expect(await retryWake()).toMatchObject({ status: "coalesced", runId: admitted!.id });
    expect((await pendingRecord(f.issueId))!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: admitted!.id });
  }, 60_000);

  it("never folds a Retry for the admitted continuation's own failure into that ended continuation", async () => {
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "member" });
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ projectId: null, projectWorkspaceId: null, executionWorkspaceId: null }).where(eq(issues.id, f.issueId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    const admitted = await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_recovery_action_restored", idempotencyKey: `execution-reconciliation:${f.actionId}`,
      payload: { issueId: f.issueId, recoveryActionId: f.actionId }, requestedByActorType: "system", requestedByActorId: "execution-recovery",
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, recoveryActionId: f.actionId, previousRunId: f.runId, retryOfRunId: f.runId,
        forceFreshSession: true, wakeReason: "issue_recovery_action_restored", source: "execution.reconciled",
        freshContinuationIsolation: f.actionId } });
    await heartbeatService(db).cancelRun(admitted!.id);
    const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId, observedRunId: admitted!.id, idempotencyKey: randomUUID() });
    expect(retry).toMatchObject({ accepted: true });
    await deliver();
    await heartbeatService(db).resumeQueuedRuns();
    await vi.waitFor(async () => {
      const [retryWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.requestId!));
      expect(retryWake!.runId, JSON.stringify(retryWake)).toBeTruthy();
      expect(retryWake!.runId).not.toBe(admitted!.id);
    }, { timeout: 20_000, interval: 200 });
  }, 60_000);

  it("re-drives an isolated continuation pending past the bound itself; a repair wake never replaces it", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ projectId: null, projectWorkspaceId: null, executionWorkspaceId: null }).where(eq(issues.id, f.issueId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    await occupySlot();
    const taskRuns = async () => db.select().from(heartbeatRuns).where(and(
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
    expect(await sweepWake(f.issueId)).toBeNull();
    expect(await taskRuns()).toHaveLength(0);
    const recordedAt = new Date(Date.now() - PENDING_CONTINUATION_BOUND_MS - 60_000).toISOString();
    await db.update(issueRecoveryActions).set({ resolvedAt: new Date(recordedAt), evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuation,recordedAt}', to_jsonb(${recordedAt}::text))` }).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await sweepWake(f.issueId)).toBeNull();
    expect(await taskRuns()).toHaveLength(0);
    await deliver();
    const runs = await taskRuns();
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot).toMatchObject({ freshContinuationIsolation: f.actionId, forceFreshSession: true });
    expect(await readFreshWorkspaceReadiness(db, runs[0]!)).toMatchObject({ mode: "fresh_isolated_workspace", retryIntentId: f.actionId });
    const [record] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(record!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: runs[0]!.id });
    await sweepWake(f.issueId);
    await deliver();
    expect(await taskRuns()).toHaveLength(1);
  }, 60_000);

  // A gate after the hook must never consume the recovery: it stays pending
  // and is delivered once the gate clears.
  it("keeps the continuation pending while the agent's daily run limit declines it, then delivers it", async () => {
    // The daily limit counts runs started in the current UTC day, and it reads
    // the clock on every check. Freeze Date (timers stay real) so every check in
    // this test sees the same day, even when UTC midnight passes mid-test.
    const now = new Date();
    vi.useFakeTimers({ toFake: ["Date"], now });
    try {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted", hold: "settled_blocked" });
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, maxDailyRuns: 1 } } }).where(eq(agents.id, agentId));
      // Pin the runs to that day so the result does not depend on the hour:
      // the source run started yesterday (as it does just after 00:00 UTC), and
      // another run started today used the single run.
      const todayStart = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate());
      await db.update(heartbeatRuns).set({ startedAt: new Date(todayStart - 60_000), createdAt: new Date(todayStart - 120_000) })
        .where(eq(heartbeatRuns.id, f.runId));
      const [other] = await db.insert(issues).values({ companyId, title: "Used today's run", status: "done", assigneeAgentId: agentId }).returning();
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "succeeded",
        startedAt: now, finishedAt: now, contextSnapshot: { issueId: other!.id } });
      expect(await sweepWake(f.issueId)).toBeNull();
      await deliver();
      expect(await successors(f.runId)).toHaveLength(0);
      expect((await pendingRecord(f.issueId))!.evidence.continuationDelivery).toBe("pending");
      // The limit clears: the next pass delivers it.
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      await occupySlot();
      await deliver();
      expect(await successors(f.runId)).toHaveLength(1);
    } finally {
      vi.useRealTimers();
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    }
  }, 60_000);

  it("leaves a paused agent's task waiting with that reason, not idle and not consumed", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted", hold: "settled_blocked" });
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    try {
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "continuation_wake" }))
        .toEqual({ kind: "person_owned", reason: "agent_not_available" });
      expect(await pendingRecord(f.issueId)).toBeUndefined();
      expect(await getExecutionBlocker(db, companyId, f.issueId)).toMatchObject({ recoveryActionId: f.actionId });
    } finally {
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
    }
  }, 60_000);

  // The chaos repro: the agent's only slot is held. The delivered continuation
  // waits queued (never lost) and starts as soon as the slot frees.
  it("leaves the delivered continuation queued while the agent's slot is full and starts it when the slot frees", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [other] = await db.insert(issues).values({ companyId, title: "Holds the slot", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [holder] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running",
      contextSnapshot: { issueId: other!.id } }).returning();
    await deliver();
    const [next] = await successors(f.runId);
    expect(next).toMatchObject({ status: "queued" });
    expect((await pendingRecord(f.issueId))!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: next!.id });
    // The slot frees: the queued continuation is dispatched.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, holder!.id));
    await heartbeatService(db).resumeQueuedRuns();
    await vi.waitFor(async () => {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id));
      expect(current!.status).not.toBe("queued");
    }, { timeout: 20_000, interval: 100 });
  }, 60_000);

  // The Retry banner never shows while Paperclip is continuing the task itself.
  it("presents a task whose continuation is recorded or scheduled as continuing, with no Retry", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
    const presentation = async () => {
      const task = await issue(f.issueId);
      return taskInterruptionPresentation(db, { id: task.id, companyId, status: task.status,
        assigneeAgentId: task.assigneeAgentId, projectId: task.projectId });
    };
    // A scheduled check (exact recovery still has its chance): a timed wait, no Retry.
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! },
      { kind: "exact_recovery_pending", reason: "native_finalizer_active", retryAt: new Date(Date.now() + 60_000) });
    expect(await presentation()).toMatchObject({ state: "retry_scheduled", canRetry: false });
    // Recorded, not yet started: continuing, no Retry.
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    expect(await presentation()).toMatchObject({ state: "working", canRetry: false });
  }, 60_000);

  it("never starts a second run when a person's Retry already continued the task", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    // A person's Retry started a run before the continuation was delivered.
    const [retry] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId,
      status: "queued", contextSnapshot: { issueId: f.issueId, wakeReason: "task_retry" } }).returning();
    await deliver();
    expect(await successors(f.runId)).toHaveLength(0);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId))).toHaveLength(2);
    expect((await pendingRecord(f.issueId))!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: retry!.id });
  }, 60_000);

  /** The continuation's own wake, exactly as the delivery worker sends it, without its pre-check. */
  async function deliveryWake(f: { issueId: string; runId: string }) {
    const record = (await pendingRecord(f.issueId))!;
    return heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_recovery_action_restored", idempotencyKey: `execution-reconciliation:${record.id}`,
      payload: { issueId: f.issueId, recoveryActionId: record.id }, requestedByActorType: "system", requestedByActorId: "execution-recovery",
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, recoveryActionId: record.id, previousRunId: f.runId,
        retryOfRunId: f.runId, forceFreshSession: true, wakeReason: "issue_recovery_action_restored", source: "execution.reconciled" } });
  }

  it("lets a run that started and finished in the delivery window consume the continuation under the task lock", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    // Between the worker's pre-check and admission, saved input ran and finished.
    const [intervening] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId,
      status: "succeeded", finishedAt: new Date(), contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" } }).returning();
    await occupySlot();
    expect(await deliveryWake(f)).toBeNull();
    expect(await successors(f.runId)).toHaveLength(0);
    expect((await pendingRecord(f.issueId))!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: intervening!.id });
  }, 60_000);

  it("starts no run for a task that moved to review in the delivery window", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await occupySlot();
    expect(await deliveryWake(f)).toBeNull();
    expect(await successors(f.runId)).toHaveLength(0);
    expect((await pendingRecord(f.issueId))!.evidence.continuationDelivery).toBe("invalidated");
  }, 60_000);

  it("settles coalesced holds with their primary, so a task back in todo is not shown as working and the sweep sees it", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    // A second no-replay hold of the same run, settled together with the first.
    const [sibling] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_restart_recovery_blocked",
      fingerprint: `native-restart:${f.runId}`, nextAction: "held", resolvedAt: new Date(),
      evidence: { runId: f.runId, automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked" } } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, sibling!.id)))[0]!.evidence.continuationDelivery)
      .toBe("coalesced");
    // The task moves to review before delivery: the primary is cancelled, and so is its sibling.
    await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await occupySlot();
    expect(await deliveryWake(f)).toBeNull();
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, sibling!.id)))[0]!.evidence.continuationDelivery)
      .toBe("invalidated");
    // Back to todo with nothing pending: a failed attempt with Retry, not "working".
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    const task = await issue(f.issueId);
    expect(await taskInterruptionPresentation(db, { id: task.id, companyId, status: task.status,
      assigneeAgentId: task.assigneeAgentId, projectId: task.projectId })).toMatchObject({ state: "failed", canRetry: true });
    // The assigned-work sweep sees it as left with nothing pending: inside its
    // settle window after the recent change it schedules the recheck, never "ok".
    const check = await heartbeatService(db).checkAssignedWorkInvariant({ companyId, issueId: f.issueId });
    expect(["violation", "settling"]).toContain(check?.verdict.kind);
  }, 60_000);

  // The agent is told to check, redo what is missing, and ask only through the
  // normal approval step; never that someone must restore the previous attempt.
  it("guides the agent to check and redo, never to wait for an operator to recover the previous attempt", async () => {
    for (const unverified of [[], ["github.merge_pull_request"]]) {
      const note = freshContinuationNote({ runId: randomUUID(), unverified, workspace: "restored_last_save" });
      if (unverified.length) expect(note).toContain("first check whether it took effect");
      expect(note).toContain("do it again and continue the task");
      // It does not contradict "do not repeat completed actions": it scopes itself to unknown outcomes.
      expect(note).toContain("Completed actions with recorded results are still not repeated");
      expect(note).toContain("request it through the normal approval step");
      expect(note).not.toMatch(/operator|recover its result|execution state|authorize rerunning/i);
    }
    // The same holds for the continuation context the agent actually receives.
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const continuation = await buildExecutionContinuation({ db, companyId, issueId: f.issueId, agentId,
      context: { previousRunId: f.runId }, summary: null, exposeLowTrustRaw: false });
    const text = JSON.stringify(continuation);
    expect(text).toContain("was cut off before it finished");
    expect(text).not.toMatch(/operator must|recover its result|recover .*execution state|authorize rerunning/i);
  }, 60_000);

  // A task whose run completes normally gets no fallback activity at all, even
  // with an older hold on the task (a run queued across a swap that then ran).
  it("leaves a task that completes normally alone, even with an older run's hold", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: f.issueId } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" })).toEqual({ kind: "successor_exists" });
    expect(await ensureFreshContinuation(db, { companyId, runId: later!.id, trigger: "held_recovery" }))
      .toEqual({ kind: "not_applicable", reason: "run_not_unfinished" });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    await settleUnrecoverableExecutions(db);
    await occupySlot();
    expect(await sweepWake(f.issueId)).toBeNull();
    await deliver();
    expect(await pendingRecord(f.issueId)).toBeUndefined();
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.issueId))).toHaveLength(2);
  }, 60_000);

  it("starts no run for a task that finished while its continuation was pending", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    await deliver();
    expect(await successors(f.runId)).toHaveLength(0);
    expect((await pendingRecord(f.issueId))!.evidence.continuationDelivery).toBe("invalidated");
  }, 60_000);

  // Crash between writes: the decision committed, the process died before any
  // run was created. Nothing is lost: the next delivery pass starts it.
  it("delivers a committed continuation after a crash before its run was created", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    expect(await successors(f.runId)).toHaveLength(0);
    // A new process: a fresh service instance and worker pass.
    await occupySlot();
    await deliver();
    expect(await successors(f.runId)).toHaveLength(1);
  }, 60_000);

  // The cut-off run's agent may still be alive in its old, unreachable sandbox.
  // Once the continuation is recorded it can neither write to the task through
  // the API nor publish its workspace, and the next run restores the last save
  // into a new root on a new allocation.
  it("fences the cut-off run: its API writes are refused and its workspace epoch is abandoned", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable" });
    const workspaceId = randomUUID(), snapshotId = null, leaseId = randomUUID(), environmentId = randomUUID();
    const location = { environmentId, leaseId, providerLeaseId: "sandbox-1", remoteCwd: "/home/daytona/.paperclip-workspaces/a" };
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: f.issueId, mode: "isolated",
      strategyType: "remote", name: "Task workspace", providerType: "remote", providerRef: location.remoteCwd,
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 3, snapshotId,
        source: { kind: "empty" }, location, writerRunId: f.runId, dirty: true } } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
      workspaceId, leaseId, providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd, epoch: 3,
      state: "prepared", snapshotId } } }).where(eq(heartbeatRuns.id, f.runId));
    // Today a failed run's token still writes.
    const [before] = await loadAgentRunAuthentication(db, { runId: f.runId, companyId, agentId });
    expect(agentRunWritesRevoked(before)).toBe(false);

    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });

    // The auth middleware's own row read refuses every write of the old token.
    const [after] = await loadAgentRunAuthentication(db, { runId: f.runId, companyId, agentId });
    expect(agentRunWritesRevoked(after)).toBe(true);
    await expect(db.transaction(tx => assertAgentRunWriteAllowed(tx as unknown as typeof db, companyId, { agentId, runId: f.runId })))
      .rejects.toMatchObject({ status: 403, details: { code: "agent_run_superseded" } });
    // The workspace writer is fenced out and the next preparation starts from the last save in a new root.
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    expect(workspace!.metadata!.remoteWorkspace).toMatchObject({ epoch: 4, writerRunId: null, dirty: false, location: null });
    expect(workspace!.providerRef).toBeNull();
    expect(workspace!.metadata!.remoteWorkspaceAbandonedEpochs).toEqual([expect.objectContaining({ epoch: 3, runId: f.runId, location })]);
    // The continuation's own token is unaffected.
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    await expect(db.transaction(tx => assertAgentRunWriteAllowed(tx as unknown as typeof db, companyId, { agentId, runId: next!.id })))
      .resolves.toBeTruthy();
  }, 60_000);

  // The staging shape: the new server cannot re-reach the old Runner, so the old
  // run's sandbox lease is still active (or its cleanup is pending) with no stop
  // receipt. The continuation must still start, not wait behind that cleanup.
  it.each(["active", "pending_cleanup"] as const)("starts the continuation while the unreachable old lease is %s", async leaseStatus => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable" });
    const [environment] = await db.insert(environments).values({ name: `sandbox-${f.runId}`, driver: "sandbox" }).returning();
    await db.insert(environmentLeases).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      environmentId: environment!.id, provider: "daytona", providerLeaseId: `sandbox-${f.runId}`, status: leaseStatus,
      leasePolicy: "retain_on_failure", metadata: { remoteCwd: "/home/daytona/work", driver: "sandbox" } });
    await settleUnrecoverableExecutions(db);
    await deliver();
    const [next] = await successors(f.runId);
    expect(next).toBeTruthy();
    // Admission claims it: it leaves the queue instead of being declined for the old run's cleanup.
    await vi.waitFor(async () => {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id));
      expect(current!.status).not.toBe("queued");
    }, { timeout: 20_000, interval: 100 });
    // The abandoned allocation stays fenced: the old run still cannot write.
    const [old] = await loadAgentRunAuthentication(db, { runId: f.runId, companyId, agentId });
    expect(agentRunWritesRevoked(old)).toBe(true);
  }, 60_000);

  // A legacy run whose local process may still be alive: the continuation must
  // never write the same directory. It gets a new isolated workspace and the
  // decision records the stop as unproven.
  it("gives the continuation a new isolated workspace while the old local writer may be alive", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    // Its controller ran on another host (the replaced server), so no probe from here can prove it gone.
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(hold!.evidence).toMatchObject({ freshContinuation: { isolation: "fresh_isolated_workspace", stopProof: "unproven_isolated" },
      executionReconciliation: { providerStopProof: "isolated" } });
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    expect(next!.contextSnapshot).toMatchObject({ freshContinuationIsolation: f.actionId });
    // Workspace selection gives it a new isolated workspace, never the old directory.
    expect(await readFreshWorkspaceReadiness(db, next!)).toEqual({ mode: "fresh_isolated_workspace", retryIntentId: f.actionId,
      sourceRunId: f.runId, retainedSourceIds: [] });
  }, 60_000);

  // The recorded process identity (host, PID space, start time) of this process.
  const liveIdentity = async () => {
    const startedAt = await observedProcessStartedAt(process.pid);
    if (startedAt === null) throw new Error("This host cannot report this process's start time");
    return { processPid: process.pid, processHostHash: currentProcessSpaceHash(), processStartedAt: new Date(startedAt) };
  };

  /** Moves the recorded start of the pending wait into the past. */
  async function waitedFor(actionId: string, ms: number) {
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck,firstPendingAt}', to_jsonb(${Date.now() - ms}::bigint))` }).where(eq(issueRecoveryActions.id, actionId));
  }

  it("lets a previous process still running on this host settle first, for about ten minutes at most", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "process_lost" });
    await db.update(heartbeatRuns).set(await liveIdentity()).where(eq(heartbeatRuns.id, f.runId));
    const first = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(first).toMatchObject({ kind: "exact_recovery_pending", reason: "previous_process_running" });
    // Rechecks back off from one minute.
    expect((first as { retryAt: Date }).retryAt.getTime()).toBeLessThanOrEqual(Date.now() + 61_000);
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, first);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(hold!.evidence.freshContinuationCheck).toMatchObject({ checks: 1, firstPendingAt: expect.any(Number) });
    // Past the bound it stops waiting and continues in a new isolated workspace.
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
  }, 60_000);

  it("keeps waiting up to fifteen minutes while the exact-recovery owner shows progress", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost" });
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 365 * 86_400_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    const waiting = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, waiting);
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000);
    // The owner renewed its lease since the last check: progress.
    await db.update(heartbeatRuns).set({ lastOutputAt: new Date(Date.now() + 1_000) }).where(eq(heartbeatRuns.id, f.runId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "exact_recovery_pending", reason: "controller_lease_live" });
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PROGRESS_BOUND_MS + 1_000);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
  }, 60_000);

  it("does not mistake a recycled PID for the old writer", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "process_lost" });
    // The PID is alive now, but it belongs to a process that started after the old one was recorded.
    await db.update(heartbeatRuns).set({ ...(await liveIdentity()), processStartedAt: new Date("2020-01-01T00:00:00Z") })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  /** A saved-work (workspace) recovery generation on the run's hold, as workspace recovery records it. */
  async function savedWorkRecovery(f: { runId: string; actionId: string | null }, state: "awaiting_evidence" | "running") {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
      systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, phase: "reconcile_effects", state,
        sourceRunId: f.runId, attempts: 1, retriesUsed: 0, revision: 2, failure: null, intentId: null, deadlineAt: null,
        nextAttemptAt: null, firstFailureAt: null, freshAttemptRunId: null, providerCooldownAt: null,
        attemptId: randomUUID(), generationId: randomUUID(), preservationOperationIds: [] } } })
      .where(eq(issueRecoveryActions.id, f.actionId!));
  }

  it("bounds a saved-work recovery that is waiting with no progress, on a scheduled deadline", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "server_shutdown_interrupted", status: "interrupted" });
    await savedWorkRecovery(f, "awaiting_evidence");
    // The held-run scan selects it: exact recovery keeps its first chance.
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(hold!.evidence.freshContinuationCheck).toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
    // With no other event, the worker is scheduled for the next check.
    expect(await nextFreshContinuationCheckAt(db)).toBe((hold!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt);
    // No progress by the bound: the task continues fresh in a new root, and the
    // preempted recovery is no longer scheduled (its hold carries the decision),
    // so a late result cannot reach the new workspace.
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000);
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck,nextCheckAt}', to_jsonb(${Date.now() - 1_000}::bigint))` }).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
    const [settled] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(settled!.evidence).toMatchObject({ executionReconciliation: { runId: f.runId },
      freshContinuation: { isolation: "fresh_isolated_workspace" } });
  }, 60_000);

  async function setupFailedAfterWork(state: "scheduled" | "complete" | "exhausted") {
    const f = await unfinishedRun({ runtime: "native", errorCode: "setup_failed", hold: "settled_blocked" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const recovery = { ...createSystemRecovery(f.runId), state, phase: state === "complete" ? "reconcile_effects" : "verify_execution",
      ...(state === "exhausted" ? { failure: { code: "export_interrupted", retryClass: "retry_transient", evidenceFingerprint: "x" } } : {}) };
    await db.update(issueRecoveryActions).set({ ownerType: state === "exhausted" ? "board" : "system", evidence: { ...hold!.evidence,
      workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
      systemRecovery: recovery } }).where(eq(issueRecoveryActions.id, f.actionId!));
    return f;
  }

  it("continues a setup failure of a run that already did work once its saved work is recovered", async () => {
    const f = await setupFailedAfterWork("complete");
    expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 10)).toEqual([expect.objectContaining({ id: f.actionId })]);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
    expect((await evidenceOf(f.actionId!)).evidence).toMatchObject({ freshContinuation: { sourceRunId: f.runId, failureCode: "setup_failed" } });
  }, 60_000);

  it("keeps a setup failure whose saved-work recovery is still under way with that recovery, then continues it on completion", async () => {
    const f = await setupFailedAfterWork("scheduled");
    expect(await continueHeldExecutions(db)).toMatchObject({ checked: 1, continued: 0 });
    const waiting = (await evidenceOf(f.actionId!)).evidence.freshContinuationCheck as { kind: string; nextCheckAt: number };
    expect(waiting).toMatchObject({ kind: "exact_recovery_pending" });
    expect(waiting.nextCheckAt).toBeGreaterThan(Date.now());
    expect(await runsAwaitingSystemContinuation(db, companyId, [f.issueId], [f.runId])).toEqual(new Set([`${f.issueId}:${f.runId}`]));
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,state}', '"complete"')` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    await db.transaction(tx => expediteFreshContinuationChecks(tx as unknown as typeof db, { companyId, issueId: f.issueId, runId: f.runId }));
    const due = (await evidenceOf(f.actionId!)).evidence.freshContinuationCheck as { nextCheckAt: number; firstPendingAt: number };
    expect(due.nextCheckAt).toBeLessThanOrEqual(Date.now());
    expect(due.firstPendingAt).toBe((waiting as unknown as { firstPendingAt: number }).firstPendingAt);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
  }, 60_000);

  it("makes a recovery that completes while the backlog pass decides due at once, not at the backed-off check", async () => {
    const f = await setupFailedAfterWork("scheduled");
    let completion: Promise<unknown> | undefined;
    await db.transaction(async tx => {
      const decided = await continueFreshInTransaction(tx as unknown as typeof db, { companyId, runId: f.runId, trigger: "held_recovery" });
      expect(decided).toMatchObject({ kind: "exact_recovery_pending" });
      completion = db.transaction(async other => {
        await other.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,state}', '"complete"')` })
          .where(eq(issueRecoveryActions.id, f.actionId!));
        await expediteFreshContinuationChecks(other as unknown as typeof db, { companyId, issueId: f.issueId, runId: f.runId });
      });
      await new Promise(resolve => setTimeout(resolve, 200));
      await recordFreshContinuationCheck(tx as unknown as typeof db, { companyId, actionId: f.actionId! }, decided);
    });
    await completion;
    const check = (await evidenceOf(f.actionId!)).evidence.freshContinuationCheck as { nextCheckAt: number };
    expect(check.nextCheckAt).toBeLessThanOrEqual(Date.now());
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
  }, 60_000);

  it("does not present the hourly-cap backoff check as a scheduled retry", async () => {
    const f = await setupFailedAfterWork("complete");
    const nextCheckAt = Date.now() + 30 * 60_000;
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      freshContinuationCheck: { kind: "backoff", checks: 1, checkedAt: Date.now(), nextCheckAt } })}::jsonb` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await runsAwaitingSystemContinuation(db, companyId, [f.issueId], [f.runId])).toEqual(new Set());
    // 63821e053b698c2775f8b52b4b75e7ad28d01712: a backoff check is not a retry.
    expect(await nextFreshContinuationCheckAt(db)).toBe(nextCheckAt);
    // This fixture still has an unverified restore hold; backoff does not lift its Retry fence.
    expect((await getExecutionBlocker(db, companyId, f.issueId))?.canRetry).toBe(false);
    expect(await taskInterruptionPresentation(db, await issue(f.issueId))).toMatchObject({ state: "failed", canRetry: false,
      nextRetryAt: null });
  }, 60_000);

  it("leaves a setup failure for a person once its saved-work recovery is exhausted", async () => {
    const f = await setupFailedAfterWork("exhausted");
    expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 10)).toEqual([]);
    expect(await runsAwaitingSystemContinuation(db, companyId, [f.issueId], [f.runId])).toEqual(new Set());
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
  }, 60_000);

  it("lets a running saved-work recovery that keeps advancing use its own budget", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "server_shutdown_interrupted", status: "interrupted" });
    await savedWorkRecovery(f, "running");
    const first = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, first);
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PROGRESS_BOUND_MS + 1_000);
    // The recovery advanced (a new attempt) since the last check: it keeps going past 15 minutes.
    await db.update(issueRecoveryActions).set({ updatedAt: new Date(Date.now() + 1_000),
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,attempts}', '2'::jsonb)` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
    // Its 30-minute budget is the cap.
    await waitedFor(f.actionId!, FRESH_CONTINUATION_SAVED_WORK_BOUND_MS + 1_000);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
  }, 60_000);

  it("bounds every exact-recovery wait, here a controller lease that never lapses", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost" });
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 365 * 86_400_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    const waiting = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(waiting).toMatchObject({ kind: "exact_recovery_pending", reason: "controller_lease_live" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, waiting);
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace" });
  }, 60_000);

  it("keeps the task workspace when the old local writer is proven gone", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "process_lost" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "writer_ended" });
  }, 60_000);

  it("settles only the reconciliation holds it owns and leaves restore holds and history alone", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    const [history] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      status: "cancelled", outcome: "cancelled", ownerType: "board", cause: "native_restart_recovery_blocked",
      fingerprint: `history:${f.runId}`, nextAction: "Old note", resolutionNote: "kept", resolvedAt: new Date(),
      evidence: { runId: f.runId } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [untouched] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, history!.id));
    expect(untouched).toMatchObject({ status: "cancelled", nextAction: "Old note", resolutionNote: "kept", ownerType: "board" });
    expect(untouched!.evidence).toEqual({ runId: f.runId });

    // A restore hold that workspace recovery has not finished keeps the task with it.
    const g = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    const [restore] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: g.issueId, kind: "active_run_watchdog",
      status: "resolved", outcome: "blocked", ownerType: "system", cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-workspace:${g.runId}`, nextAction: "Recovering saved work", resolvedAt: new Date(),
      evidence: { runId: g.runId, workspaceRestoreFailure: "restore_unsafe_archive",
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: g.runId, replay: "blocked" } } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: g.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore" });
    const [kept] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, restore!.id));
    expect(kept!.evidence).toMatchObject({ workspaceRestoreFailure: "restore_unsafe_archive", automaticRecovery: { replay: "blocked" } });
    expect(kept!.evidence.executionReconciliation).toBeUndefined();
  }, 60_000);

  it("schedules no recheck for a held task nothing would act on", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted", hold: "settled_blocked" });
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      freshContinuationCheck: { kind: "person_owned", reason: "approval_pending", checkedAt: Date.now() - 7_200_000,
        nextCheckAt: Date.now() - 3_600_000 } })}::jsonb` }).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await nextFreshContinuationCheckAt(db)).not.toBeNull();
    // The task was cancelled after that check: the schedule goes quiet.
    await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, f.issueId));
    expect(await nextFreshContinuationCheckAt(db)).toBeNull();
    expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(), 10)).toEqual([]);
    expect(await executionControlSchedule(db).disposition()).toBeNull();
  }, 60_000);

  it("schedules no disposition scan for a held record the backlog pass leaves alone, and still does for an eligible one", async () => {
    const overdueCheck = (actionId: string) => db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      freshContinuationCheck: { kind: "backoff", checkedAt: Date.now() - 7_200_000, nextCheckAt: Date.now() - 3_600_000 } })}::jsonb` })
      .where(eq(issueRecoveryActions.id, actionId));
    const old = await heldBacklog("native_restart_recovery_blocked", 3 * 24 * 60 * 60_000);
    await overdueCheck(old.actionId!);
    expect(await nextFreshContinuationCheckAt(db)).toBeNull();
    expect(await executionControlSchedule(db).disposition()).toBeNull();
    const recent = await heldBacklog("native_restart_recovery_blocked", 60 * 60_000);
    await overdueCheck(recent.actionId!);
    expect(await nextFreshContinuationCheckAt(db)).not.toBeNull();
  }, 60_000);

  it("tells the agent the previous attempt was cut off and which actions are unverified", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_session_interrupted" });
    await db.insert(toolInvocations).values({ companyId, agentId, issueId: f.issueId, runId: f.runId, toolName: "github.create_pull_request",
      riskLevel: "write", status: "executing", startedAt: new Date() } as typeof toolInvocations.$inferInsert);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const decision = hold!.evidence.executionReconciliation as Record<string, string>;
    expect(decision.outcomeEvidence).toContain(`run ${f.runId}) was cut off`);
    expect(decision.outcomeEvidence).toContain("github.create_pull_request");
    expect(decision.outcomeEvidence).not.toMatch(adminText);
  }, 60_000);

  it("names the subtasks, comments and documents the cut-off run already created, so the fresh run does not repeat them", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
    for (const title of ["SM sub 1 b3d70e77s1", "SM sub 2 b3d70e77s2"])
      await db.insert(issues).values({ companyId, title, status: "todo", assigneeAgentId: agentId, parentId: f.issueId,
        originRunId: f.runId } as typeof issues.$inferInsert);
    await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorAgentId: agentId, createdByRunId: f.runId,
      body: "DONE-0d981334" } as typeof issueComments.$inferInsert);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const decision = hold!.evidence.executionReconciliation as Record<string, string>;
    expect(decision.outcomeEvidence).toContain('"SM sub 1 b3d70e77s1"');
    expect(decision.outcomeEvidence).toContain('"SM sub 2 b3d70e77s2"');
    expect(decision.outcomeEvidence).toContain('"DONE-0d981334"');
    expect(decision.outcomeEvidence).toContain("Do not create or post them again");
    expect(hold!.evidence.freshContinuation).toMatchObject({ createdObjects: { subtasks: expect.arrayContaining([expect.stringContaining("SM sub 1")]) } });
  }, 60_000);

  it("names the follow-up the cut-off run had read and its own final comment, so the agent answers once (t003)", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
    const [followUp] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "board-user", body: "Additional requirement: include the line FOLLOWUP-0d981334" } as typeof issueComments.$inferInsert).returning();
    await db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId, seq: 1, eventType: "task_history.read",
      stream: "system", level: "info", payload: { comments: { [followUp!.id]: followUp!.updatedAt.toISOString() } },
    } as typeof heartbeatRunEvents.$inferInsert);
    await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorAgentId: agentId, createdByRunId: f.runId,
      body: "DONE-0d981334" } as typeof issueComments.$inferInsert);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const note = (hold!.evidence.executionReconciliation as Record<string, string>).outcomeEvidence;
    expect(note).toContain("had already read these messages");
    expect(note).toContain("FOLLOWUP-0d981334");
    expect(note).toContain('posted comments "DONE-0d981334"');
    expect(note.indexOf("had already read")).toBeLessThan(note.indexOf("DONE-0d981334"));
  }, 60_000);

  it("does not list a follow-up edited after the cut-off run read it as already read; it is marked as changed", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
    const [followUp] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "board-user", body: "Additional requirement: include the line FOLLOWUP-OLD" } as typeof issueComments.$inferInsert).returning();
    await db.insert(heartbeatRunEvents).values({ companyId, runId: f.runId, agentId, seq: 1, eventType: "task_history.read",
      stream: "system", level: "info", payload: { comments: { [followUp!.id]: followUp!.updatedAt.toISOString() } },
    } as typeof heartbeatRunEvents.$inferInsert);
    await db.update(issueComments).set({ body: "Additional requirement: include the line FOLLOWUP-NEW",
      updatedAt: new Date(followUp!.updatedAt.getTime() + 60_000) }).where(eq(issueComments.id, followUp!.id));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const note = (hold!.evidence.executionReconciliation as Record<string, string>).outcomeEvidence;
    expect(note).not.toContain("had already read");
    expect(note).toContain("edited these messages after that run read them");
    expect(note).toContain("FOLLOWUP-NEW");
  }, 60_000);

  it.each([true, false])("relies on saved input only while it still holds an undelivered message (already taken by the cut-off run: %s)", async taken => {
    // R2 cell t003: the cut-off run had taken the follow-up into its turn; the fallback chose saved_input,
    // promotion settled the message as delivered, and no run followed.
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Additional requirement: include FOLLOWUP-1" } as typeof issueComments.$inferInsert).returning();
    if (taken) await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, wakeCommentIds: [comment!.id] } })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id] } },
    } as typeof agentWakeupRequests.$inferInsert);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: taken ? "recorded" : "saved_input" });
  }, 60_000);

  it.each(["native", "legacy"] as const)("starts a run for the person's message once the task continues from saved work (%s)", async runtime => {
    const f = await unfinishedRun({ runtime, errorCode: runtime === "native" ? "native_provider_terminal_failed" : "process_lost" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "try again" } as typeof issueComments.$inferInsert).returning();
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" },
      requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment!.id, wakeCommentId: comment!.id,
        source: "issue.comment", wakeReason: "issue_commented" } });
    const wakes = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`);
    expect((await wakes()).map(w => w.status)).toEqual(["deferred_issue_execution"]);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    await occupySlot();
    await deliver();
    await heartbeat.resumeQueuedRuns();
    const runs = await db.select().from(heartbeatRuns).where(and(
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`));
    const saved = await wakes();
    expect(runs, JSON.stringify({ issue: await issue(f.issueId),
      wakes: saved.map(w => ({ status: w.status, error: w.error, runId: w.runId, payload: w.payload })) })).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toContain(comment!.id);
    expect(saved).toHaveLength(1);
    expect(saved[0]!.runId).toBe(runs[0]!.id);
  }, 60_000);

  it.each([
    { title: "a pending approval", setup: "approval" as const, errorCode: "native_continuation_requires_reconciliation" },
    { title: "a credential the person has not shared", setup: "none" as const, errorCode: "configuration_incomplete" },
    { title: "a budget stop", setup: "none" as const, errorCode: "budget_blocked" },
  ])("leaves a task waiting on $title for the person", async ({ setup, errorCode }) => {
    expect(PERSON_OWNED_FAILURE_CODES).toContain("configuration_incomplete");
    const f = await unfinishedRun({ runtime: "native", errorCode });
    if (setup === "approval") {
      const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending",
        payload: {} } as typeof approvals.$inferInsert).returning();
      await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
    }
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "person_owned" });
    await settleUnrecoverableExecutions(db);
    expect(await issue(f.issueId)).toMatchObject({ status: "blocked" });
    await deliver();
    expect(await successors(f.runId)).toHaveLength(0);
  }, 60_000);

  it("bounds continuations with the server-restart lane's hourly cap", () => {
    expect(FRESH_CONTINUATIONS_PER_HOUR).toBe(SERVER_RESTART_RETRY_MAX_ATTEMPTS);
    expect(FRESH_CONTINUATION_WINDOW_MS).toBe(SERVER_RESTART_RETRY_WINDOW_MS);
  });

  // Governance gates are never retired or bypassed by the fallback.
  it.each(["question_pending", "user_owned_hold", "operator_continuation_recorded", "owner_gone_attestation"] as const)(
    "leaves a task behind a real governance gate (%s) for the person", async gate => {
      const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation" });
      if (gate === "question_pending") await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId,
        kind: "ask_user_questions", status: "pending", payload: { questions: [] } } as unknown as typeof issueThreadInteractions.$inferInsert);
      if (gate === "user_owned_hold") await db.update(issueRecoveryActions).set({ ownerType: "user", ownerUserId: userId })
        .where(eq(issueRecoveryActions.id, f.actionId!));
      if (gate === "operator_continuation_recorded" || gate === "owner_gone_attestation") {
        const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
        await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
          ...(gate === "owner_gone_attestation" ? { ownerGoneAttestation: { actorId: userId } } : { explicitUserContinuation: { actorId: userId } }) } })
          .where(eq(issueRecoveryActions.id, f.actionId!));
      }
      const before = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!)))[0]!;
      expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
        .toMatchObject({ kind: "person_owned" });
      const after = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!)))[0]!;
      expect(after.evidence).toEqual(before.evidence);
      expect(after.status).toBe(before.status);
      await deliver();
      expect(await successors(f.runId)).toHaveLength(0);
    }, 60_000);

  it.each([false, true])("respects deferred question authority in fresh continuation (governed=%s)", async governed => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", dismissedAt: new Date(), payload: { version: 1, questions: [],
        ...(governed ? { toolAction: {} } : {}) } } as never);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject(governed ? { kind: "person_owned", reason: "question_pending" } : { kind: "continued" });
  }, 60_000);

  // Interruption with an unknown outcome is not a governance gate: the task
  // continues, but as a fresh run, never a replay, and with an audit trail.
  it("continues an interrupted governed action as a fresh run, never a replay, and keeps the audit trail", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation",
      error: "runner_remote_process_identity_unavailable", hold: "settled_blocked" });
    const [inFlight] = await db.insert(toolInvocations).values({ companyId, agentId, issueId: f.issueId, runId: f.runId,
      toolName: "github.merge_pull_request", riskLevel: "write", status: "executing", startedAt: new Date() } as typeof toolInvocations.$inferInsert)
      .returning();
    const original = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!)))[0]!.evidence.automaticRecovery;
    await settleUnrecoverableExecutions(db);
    const next = await expectOneFreshSuccessor(f);
    // A fresh session: the interrupted turn is not re-sent.
    expect(next.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(next.sessionIdBefore).toBeNull();
    // The cut-off tool call is not re-executed: it stays as recorded and no new invocation exists.
    const invocations = await db.select().from(toolInvocations).where(eq(toolInvocations.issueId, f.issueId));
    expect(invocations).toEqual([expect.objectContaining({ id: inFlight!.id, runId: f.runId, status: "executing" })]);
    // The earlier no-replay decision stays as history beside the attributed fallback decision.
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(hold!.evidence.automaticRecoveryHistory).toEqual(original);
    expect(hold!.evidence.freshContinuationSettlement).toMatchObject({ actorType: "system", actorId: "fresh-continuation",
      decision: "continue_in_fresh_run", replay: "none", reason: "exact_resumption_unavailable",
      unverifiedActions: ["github.merge_pull_request"], recordedAt: expect.any(String) });
    expect((hold!.evidence.executionReconciliation as Record<string, string>).outcomeEvidence).toContain("github.merge_pull_request");
    expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId),
      eq(activityLog.action, "issue.continued_from_saved_work")))).toHaveLength(1);
  }, 60_000);

  // The isolation decision is a property of the task's next run, whatever path starts it.
  it("moves the task off the old writer's workspace and runs the isolated continuation before saved input", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost", error: "Legacy controller lease lost" });
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: f.issueId, mode: "isolated",
      strategyType: "git_worktree", name: "Task workspace", cwd: "/tmp/old-writer" }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id, workspaceBindingRevision: 2 }).where(eq(issues.id, f.issueId));
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000),
      contextSnapshot: { issueId: f.issueId, executionWorkspaceId: workspace!.id } }).where(eq(heartbeatRuns.id, f.runId));
    // A person's saved message is waiting. It carries no isolation marker, so it cannot prepare the
    // new workspace (a projectless task would be refused at admission once the binding is cleared):
    // the isolated continuation runs first and the saved message follows it.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: f.issueId } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    // No delivery path can reach the old directory: the task is no longer bound to it.
    expect(await issue(f.issueId)).toMatchObject({ executionWorkspaceId: null, workspaceBindingRevision: 3 });
    const [kept] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace!.id));
    expect(kept!.cwd).toBe("/tmp/old-writer");
  }, 60_000);

  it("records its own isolated continuation when saved input could not avoid a shared directory", async () => {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "controller_lease_lost" });
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server", processStartedAt: new Date(Date.now() - 600_000) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: f.issueId } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
  }, 60_000);

  it("backs off instead of blocking once a task used its hourly continuations", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "process_lost" });
    for (let index = 0; index < FRESH_CONTINUATIONS_PER_HOUR; index++) {
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "resolved",
        outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`,
        nextAction: "continued", evidence: { runId: randomUUID(), continuationDelivery: "delivered",
          freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(),
            recordedAt: new Date(Date.now() - (index + 1) * 60_000).toISOString() } } });
    }
    await settleUnrecoverableExecutions(db);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    // Not blocked for a person: the hold stays with the system and is checked again when the window frees a slot.
    expect(hold).toMatchObject({ status: "active" });
    expect(hold!.evidence.freshContinuationCheck).toMatchObject({ kind: "backoff", nextCheckAt: expect.any(Number) });
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    // With no other event, the disposition worker is scheduled for exactly the
    // moment the window has room again.
    const retryAt = (hold!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt;
    expect(retryAt).toBeGreaterThan(Date.now());
    expect(await nextFreshContinuationCheckAt(db)).toBe(retryAt);
    expect(await executionControlSchedule(db).disposition()).toBe(retryAt);
    // The hour passes (the window's records age out and the check falls due);
    // the scheduled pass alone continues the task.
    await db.execute(sql`update issue_recovery_actions set evidence = jsonb_set(evidence, '{freshContinuation,recordedAt}',
      to_jsonb((now() - interval '2 hours')::text)) where evidence ? 'freshContinuation'`);
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{freshContinuationCheck,nextCheckAt}', to_jsonb(${Date.now() - 1_000}::bigint))` }).where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await executionControlSchedule(db).disposition()).toBeLessThanOrEqual(Date.now() + 60_000);
    await settleUnrecoverableExecutions(db);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "already_continued" });
    expect(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)).toHaveLength(0);
  }, 60_000);

  async function heldByOlderRun(options: { endedAgoMs?: number; recovery?: "exhausted" | "running"; humanGate?: boolean } = {}) {
    const f = await unfinishedRun({ runtime: "legacy", errorCode: "process_lost" });
    const endedAt = new Date(Date.now() - (options.endedAgoMs ?? 60_000));
    await db.update(heartbeatRuns).set({ finishedAt: endedAt, startedAt: new Date(endedAt.getTime() - 600_000),
      createdAt: new Date(endedAt.getTime() - 660_000), processPid: 4242, processHostHash: "replaced-server",
      processStartedAt: new Date(endedAt.getTime() - 600_000) }).where(eq(heartbeatRuns.id, f.runId));
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: f.issueId, mode: "isolated",
      strategyType: "git_worktree", name: "Task workspace", providerType: "local_fs", cwd: "/workspaces/old-task-dir" }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, f.issueId));
    const recovery = { ...createSystemRecovery(f.runId), state: options.recovery ?? "exhausted", attempts: 3,
      failure: { code: "export_interrupted", retryClass: "retry_transient", evidenceFingerprint: "export" } };
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    await db.update(issueRecoveryActions).set({ ownerUserId: options.humanGate ? userId : null,
      createdAt: endedAt, updatedAt: endedAt,
      evidence: { ...hold!.evidence, workspaceRestoreFailure: "restore_unsafe_archive", systemRecovery: recovery } })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    return { ...f, workspaceId: workspace!.id, endedAt };
  }

  async function refusedAtDispatch(f: { issueId: string }, options: { createdAt?: Date; wakeReason?: string } = {}) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId,
      runtimeMode: "legacy", status: "queued", createdAt: options.createdAt ?? new Date(),
      contextSnapshot: { issueId: f.issueId, wakeReason: options.wakeReason ?? "issue_continuation_needed" } }).returning();
    const outcome = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: run!.id,
      expectedStatus: "queued", now: options.createdAt ?? new Date() });
    return { run: run!, outcome };
  }

  const holdRow = async (id: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!;
  const makeDue = (id: string) => db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{freshContinuationCheck,nextCheckAt}', to_jsonb(${Date.now() - 1_000}::bigint))` }).where(eq(issueRecoveryActions.id, id));

  it("continues a task held by an older run's saved-work hold in a new isolated workspace, after it refused a run at dispatch", async () => {
    const f = await heldByOlderRun();
    const refused = await refusedAtDispatch(f);
    expect(refused.outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await holdRow(f.actionId!)).evidence.freshContinuationCheck)
      .toMatchObject({ kind: "exact_recovery_pending", firstPendingAt: expect.any(Number) });
    expect(await heldExecutionsAwaitingFreshContinuation(db, new Date(Date.now() + 10 * 60_000), 10))
      .toEqual([expect.objectContaining({ id: f.actionId, runId: f.runId })]);
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000);
    await makeDue(f.actionId!);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
    const settled = await holdRow(f.actionId!);
    expect(settled).toMatchObject({ status: "resolved", ownerType: "system" });
    expect(settled.evidence).toMatchObject({ workspaceRestoreFailure: "restore_unsafe_archive",
      systemRecovery: { state: "exhausted" },
      freshContinuation: { sourceRunId: f.runId, isolation: "fresh_isolated_workspace" },
      freshContinuationSettlement: { actorType: "system", actorId: "fresh-continuation", heldFiles: "kept_not_applied",
        refusedAtDispatchRunId: refused.run.id, requestedBy: "system" } });
    expect((await issue(f.issueId)).executionWorkspaceId).toBeNull();
    const [old] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(old).toMatchObject({ status: "active", cwd: "/workspaces/old-task-dir" });
    const [oldRun] = await loadAgentRunAuthentication(db, { runId: f.runId, companyId, agentId });
    expect(agentRunWritesRevoked(oldRun)).toBe(true);
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    expect(next!.contextSnapshot).toMatchObject({ freshContinuationIsolation: f.actionId });
    expect(await readFreshWorkspaceReadiness(db, next!)).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: f.runId });
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: next!.id,
      expectedStatus: "queued", now: new Date() })).not.toMatchObject({ errorCode: "execution_reconciliation_required" });
  }, 60_000);

  it("keeps the wait of a saved-work recovery that is still advancing, even behind a run it refused", async () => {
    const f = await heldByOlderRun({ recovery: "running" });
    await refusedAtDispatch(f);
    await waitedFor(f.actionId!, FRESH_CONTINUATION_PROGRESS_BOUND_MS + 1_000);
    await db.update(issueRecoveryActions).set({ updatedAt: new Date(Date.now() + 1_000),
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,attempts}', '4'::jsonb)` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
    expect((await issue(f.issueId)).executionWorkspaceId).toBe(f.workspaceId);
    await refusedAtDispatch(f, { wakeReason: "task_retry" });
    await db.update(issueRecoveryActions).set({ updatedAt: new Date(Date.now() + 2_000),
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,attempts}', '5'::jsonb)` })
      .where(eq(issueRecoveryActions.id, f.actionId!));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "exact_recovery_pending" });
  }, 60_000);

  it("keeps a hold a person owns blocking, behind any number of refused runs", async () => {
    const f = await heldByOlderRun({ humanGate: true });
    await refusedAtDispatch(f, { wakeReason: "task_retry" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "person_owned" });
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toMatchObject({ recoveryActionId: f.actionId });
    expect((await holdRow(f.actionId!)).status).toBe("active");
  }, 60_000);

  it("leaves an old hold for a person's Retry, and that Retry runs isolated (refused run)", async () => {
    const f = await heldByOlderRun({ endedAgoMs: 3 * 86_400_000 });
    await refusedAtDispatch(f, { createdAt: new Date(Date.now() - 30 * 3_600_000) });
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "continuation_wake" }))
      .toEqual({ kind: "person_owned", reason: "retry_needed" });
    expect((await holdRow(f.actionId!)).status).toBe("active");
    const retry = await refusedAtDispatch(f, { wakeReason: "task_retry" });
    expect(retry.outcome).toMatchObject({ outcome: "cancelled" });
    expect((await holdRow(f.actionId!)).evidence).toMatchObject({
      freshContinuation: { isolation: "fresh_isolated_workspace" },
      freshContinuationSettlement: { requestedBy: "person_retry", heldFiles: "kept_not_applied" } });
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    expect(await readFreshWorkspaceReadiness(db, next!)).toMatchObject({ mode: "fresh_isolated_workspace" });
  }, 60_000);

  it("leaves an old hold for a person's Retry, and that Retry runs isolated (waiting Retry)", async () => {
    const f = await heldByOlderRun({ endedAgoMs: 3 * 86_400_000 });
    const old = await refusedAtDispatch(f, { createdAt: new Date(Date.now() - 30 * 3_600_000) });
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    const receipt = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId,
      idempotencyKey: randomUUID(), observedRunId: old.run.id });
    expect(receipt).toMatchObject({ accepted: true });
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
    expect((await holdRow(f.actionId!)).evidence).toMatchObject({ freshContinuation: { isolation: "fresh_isolated_workspace" },
      freshContinuationSettlement: { requestedBy: "person_retry" } });
    await occupySlot();
    await deliver();
    expect(await successors(f.runId)).toHaveLength(1);
    const [retryWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(retryWake!.status).toBe("coalesced");
  }, 60_000);

  async function preparedRemoteRunStoppedBeforeDispatch(options: { endedAgoMs?: number } = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    const endedAt = new Date(Date.now() - (options.endedAgoMs ?? 60_000));
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "in_progress", assigneeAgentId: agentId });
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId, mode: "isolated",
      strategyType: "git_worktree", name: "Task workspace", cwd: "/work/remote-task" }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "running", startedAt: new Date(endedAt.getTime() - 120_000),
      createdAt: new Date(endedAt.getTime() - 180_000), responsibleUserId: userId,
      contextSnapshot: { issueId, executionWorkspaceId: workspace!.id, wakeReason: "issue_assigned" } }).returning();
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, executionWorkspaceId: workspace!.id,
      heartbeatRunId: runId, environmentId: environment!.id, status: "active", leasePolicy: "ephemeral", provider: "daytona",
      providerLeaseId: `sandbox-${runId}`, metadata: { remoteCwd: "/work/remote-task", driver: "sandbox",
        workspaceRealization: { authoritativeRoot: "/work/remote-task" } } }).returning();
    await terminalizeLegacyExecution({ db, run: run!, status: "interrupted", patch: { errorCode: "server_shutdown_interrupted",
      error: "Interrupted by graceful server shutdown (SIGTERM)", finishedAt: endedAt,
      resultJson: { workspaceRestoreFailure: "restore_failed" } } });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { issueId, runId, actionId: hold!.id, leaseId: lease!.id, workspaceId: workspace!.id };
  }

  it("continues a recent restart-stopped run whose prepared remote workspace could not be restored, in a new isolated workspace", async () => {
    const f = await preparedRemoteRunStoppedBeforeDispatch();
    const held = await holdRow(f.actionId);
    await settleUnrecoverableExecutions(db);
    await waitedFor(f.actionId, FRESH_CONTINUATION_PENDING_BOUND_MS + 1_000).catch(() => undefined);
    if ((await holdRow(f.actionId)).evidence.freshContinuationCheck) await makeDue(f.actionId);
    await settleUnrecoverableExecutions(db);
    const settled = await holdRow(f.actionId);
    expect(settled.evidence).toMatchObject({ freshContinuation: { sourceRunId: f.runId, isolation: "fresh_isolated_workspace" },
      workspaceRestoreRecovery: { leaseIds: [f.leaseId] }, freshContinuationSettlement: { heldFiles: "kept_not_applied" } });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
    expect(lease!.leasePolicy).toBe("retain_on_failure");
    expect((await issue(f.issueId)).executionWorkspaceId).toBeNull();
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    expect(await readFreshWorkspaceReadiness(db, next!)).toMatchObject({ mode: "fresh_isolated_workspace", sourceRunId: f.runId });
    expect(held.nextAction).not.toMatch(/stop receipt|recover the missing files|workspaceRepairEvidence|allocation|repair|inspect|_/i);
    expect(held.nextAction).toContain("Retry");
  }, 60_000);

  it("leaves an older restart-stopped remote restore failure for a person's Retry, which then runs isolated", async () => {
    const f = await preparedRemoteRunStoppedBeforeDispatch({ endedAgoMs: 30 * 3_600_000 });
    await settleUnrecoverableExecutions(db);
    await settleUnrecoverableExecutions(db);
    const kept = await holdRow(f.actionId);
    expect(kept.evidence.freshContinuation).toBeUndefined();
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toMatchObject({ recoveryActionId: f.actionId });
    await refusedAtDispatch(f, { wakeReason: "task_retry" });
    expect((await holdRow(f.actionId)).evidence).toMatchObject({ freshContinuation: { isolation: "fresh_isolated_workspace" },
      freshContinuationSettlement: { requestedBy: "person_retry" } });
    await occupySlot();
    await deliver();
    const [next] = await successors(f.runId);
    expect(await readFreshWorkspaceReadiness(db, next!)).toMatchObject({ mode: "fresh_isolated_workspace" });
  }, 60_000);

  async function followUpFailedBeforeProviderWork(options: { restoreFailed?: boolean } = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    const endedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Summarize the subtasks", status: "in_progress", assigneeAgentId: agentId });
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId, mode: "isolated",
      strategyType: "git_worktree", name: "Task workspace", cwd: "/work/remote-task" }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation", issueId,
      runtimeMode: "legacy", status: "running", startedAt: new Date(endedAt.getTime() - 10_000),
      createdAt: new Date(endedAt.getTime() - 60_000), responsibleUserId: userId,
      contextSnapshot: { issueId, executionWorkspaceId: workspace!.id, wakeReason: "issue_children_completed" } }).returning();
    const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
    await db.insert(environmentLeases).values({ companyId, issueId, executionWorkspaceId: workspace!.id,
      heartbeatRunId: runId, environmentId: environment!.id, status: "active", leasePolicy: "reuse_by_environment", provider: "daytona",
      providerLeaseId: `sandbox-${runId}`, metadata: { remoteCwd: "/work/remote-task", driver: "sandbox",
        workspaceRealization: { authoritativeRoot: "/work/remote-task" } } });
    await terminalizeLegacyExecution({ db, run: run!, status: "failed", patch: { errorCode: "adapter_failed",
      error: "native_instruction_materialization_handoff_unavailable", finishedAt: endedAt,
      resultJson: options.restoreFailed === false ? { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }
        : { workspaceRestoreFailure: "restore_failed" } } });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { issueId, runId, actionId: hold?.id ?? null };
  }

  async function savedWorkRecoveryState(actionId: string, runId: string, state: "running" | "complete") {
    await db.update(issueRecoveryActions).set({ updatedAt: new Date(),
      evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ systemRecovery: { ...createSystemRecovery(runId), state } })}::jsonb` })
      .where(eq(issueRecoveryActions.id, actionId));
  }

  async function systemRetryAtClaim(f: { issueId: string; runId: string }) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId,
      runtimeMode: "legacy", status: "queued", retryOfRunId: f.runId,
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_continuation_needed", retryReason: "issue_continuation_needed",
        retryOfRunId: f.runId } }).returning();
    const outcome = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: run!.id,
      expectedStatus: "queued", now: new Date() });
    return { run: run!, outcome };
  }

  async function deliveredContinuationIsClaimable(f: { issueId: string; runId: string; actionId: string | null }, refusedRunId: string) {
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId, issueId: f.issueId });
    expect((await issue(f.issueId)).status).not.toBe("blocked");
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    await occupySlot();
    await deliver();
    const next = (await successors(f.runId)).filter(run => run.id !== refusedRunId);
    expect(next).toHaveLength(1);
    expect(next[0]!.status).toBe("queued");
    expect(await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: next[0]!.id,
      expectedStatus: "queued", now: new Date() })).toEqual({ outcome: "not_stale" });
    return next[0]!;
  }

  it("continues a follow-up that failed before provider work with unrestored files, when the saved work was recovered before the system retry was refused at claim", async () => {
    const f = await followUpFailedBeforeProviderWork();
    expect(f.actionId).not.toBeNull();
    await savedWorkRecoveryState(f.actionId!, f.runId, "complete");
    const refused = await systemRetryAtClaim(f);
    expect(refused.outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await holdRow(f.actionId!)).evidence).toMatchObject({
      freshContinuation: { sourceRunId: f.runId }, continuationDelivery: "pending",
      freshContinuationSettlement: { refusedAtDispatchRunId: refused.run.id, requestedBy: "system" } });
    await deliveredContinuationIsClaimable(f, refused.run.id);
  }, 60_000);

  it("continues a follow-up that failed before provider work with unrestored files, when the saved work was recovered after the system retry was refused at claim", async () => {
    const f = await followUpFailedBeforeProviderWork();
    await savedWorkRecoveryState(f.actionId!, f.runId, "running");
    const refused = await systemRetryAtClaim(f);
    expect(refused.outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await holdRow(f.actionId!)).evidence.freshContinuationCheck)
      .toMatchObject({ kind: "exact_recovery_pending", reason: "saved_work_recovery_running" });
    await savedWorkRecoveryState(f.actionId!, f.runId, "complete");
    await makeDue(f.actionId!);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
    expect((await holdRow(f.actionId!)).evidence).toMatchObject({ freshContinuation: { sourceRunId: f.runId },
      freshContinuationSettlement: { refusedAtDispatchRunId: refused.run.id, requestedBy: "system" } });
    await deliveredContinuationIsClaimable(f, refused.run.id);
  }, 60_000);

  it("continues a follow-up that failed before provider work with its files in place, after its system retry was refused at claim", async () => {
    const f = await followUpFailedBeforeProviderWork({ restoreFailed: false });
    const refused = await systemRetryAtClaim(f);
    expect(refused.outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await holdRow(f.actionId!)).evidence).toMatchObject({ freshContinuation: { sourceRunId: f.runId },
      freshContinuationSettlement: { refusedAtDispatchRunId: refused.run.id, requestedBy: "system" } });
    await deliveredContinuationIsClaimable(f, refused.run.id);
  }, 60_000);

  it("counts only automatic retries that started, or still may, against the task's hourly budget", async () => {
    const f = await followUpFailedBeforeProviderWork();
    for (let index = 0; index < FRESH_CONTINUATIONS_PER_HOUR; index++) {
      await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId, runtimeMode: "legacy",
        status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: new Date(), retryOfRunId: f.runId,
        scheduledRetryReason: "transient_failure", contextSnapshot: { issueId: f.issueId, wakeReason: "transient_failure_retry" } });
    }
    expect(await sharedContinuationAttempts(db, companyId, f.issueId, new Date())).toHaveLength(0);
    expect((await taskAutomaticAttempts(db, companyId, f.issueId, new Date())).started).toHaveLength(0);
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId, runtimeMode: "legacy",
      status: "failed", errorCode: "adapter_failed", startedAt: new Date(), finishedAt: new Date(), retryOfRunId: f.runId,
      scheduledRetryReason: "transient_failure", contextSnapshot: { issueId: f.issueId, wakeReason: "transient_failure_retry" } });
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId, runtimeMode: "legacy",
      status: "scheduled_retry", retryOfRunId: f.runId,
      scheduledRetryReason: "transient_failure", contextSnapshot: { issueId: f.issueId, wakeReason: "transient_failure_retry" } });
    expect(await sharedContinuationAttempts(db, companyId, f.issueId, new Date())).toHaveLength(2);
    expect((await taskAutomaticAttempts(db, companyId, f.issueId, new Date())).started).toHaveLength(2);
  }, 60_000);

  it("still leaves a person's failed Retry of a follow-up for that person after its successor is refused at claim", async () => {
    const f = await followUpFailedBeforeProviderWork();
    await savedWorkRecoveryState(f.actionId!, f.runId, "complete");
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"wakeReason":"task_retry"}'::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    const refused = await systemRetryAtClaim(f);
    expect(refused.outcome).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await holdRow(f.actionId!)).evidence.freshContinuation).toBeUndefined();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "retry_needed" });
  }, 60_000);
});
