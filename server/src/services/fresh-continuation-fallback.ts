import { runOfTaskSql } from "./recovery/task-runs.fork.js";
import { HELD_RECOVERY_BOUND_MS } from "./held-recovery-stop-at.js";
import { freshAfterUnfinishedRun } from "./native-runtime/last-saved-turn-pin.fork.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { nativeCancelledTerminalCondition } from "./native-runtime/native-accepted-outcome.js";
import { cameAfter } from "./native-runtime/native-run-order.fork.js";
import { completedWorkspaceRecoveryCondition, hasVerifiedWorkspaceRepair } from "./workspace-recovery-receipt.js";
import { and, asc, desc, eq, exists, getTableColumns, gt, inArray, isNull, or, sql } from "drizzle-orm";
import {
  activityLog, agentTaskSessions, agentWakeupRequests, agents, approvals, chatConversations, companies, documentRevisions, documents, executionWorkspaces, heartbeatRuns, issueApprovals,
  issueComments, issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations, nativeRunResults, toolInvocations, type Db,
} from "@paperclipai/db";
import {
  EXECUTION_RECONCILIATION_CAUSES, isUuidLike, readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, type ExecutionReconciliation,
} from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { logActivity, logActivityAfterCommit } from "./activity-log.js";
import { taskHistoryReadsForRun, undeliveredLegacyUserCommentIds, undeliveredPersonCommentIds } from "./queued-comment-delivery.js";
import { queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, withQueuedCommentIdsInRunContext } from "../lib/queued-comment-context.js";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { hasRecordedUserStopRequest, isAcknowledgedNativeReassignmentStop, isAcknowledgedNativeStop } from "./acknowledged-native-stop.js";
import { finalizationEnded, stoppedExecutionProven } from "./superseded-review-stop.js";
import { personStopOutcome, personStoppedTurn } from "./person-stop-result.js";
import { isCompanyEmergencyStop, isOrdinaryCompanyPauseStop, isRunCutByPause } from "./governance-pause-stop.js";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { isInterruptedNativePreparationCandidate } from "./cancelled-native-startup.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { blockedStatusDetailsSql } from "./interruption-block-release.js";
import { INTERACTION_DELIVERY_DENIED } from "./agent-interaction-delivery.js";
import { NATIVE_STATUS_COMMITTER_ACTOR_ID } from "./issue-rewake-throttle.js";
import { issueService } from "./issues.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { GIT_STATE_RESTORED_KEY, GIT_STATE_RESTORED_TEXT } from "./git-state-restore.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { proveRunProcessGone } from "./run-process-owner.js";
import { NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, readFailedBeforeProviderTurnRecord } from "./native-runtime/failed-before-provider-turn.js";
import { hasPendingRunCleanup, noProviderTurnWork } from "./execution-blocker.js";
import { hasHumanGateEvidence } from "./recovery/human-gate-evidence.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { INITIAL_RECIPE, initialRecipe } from "./remote-workspace-initial-recipe.js";
import { isAbandonedPreparedRemoteWorkspace } from "./remote-workspace-abandoned-preparation.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { readRunCancellation } from "./run-cancellation.js";
import { activeIssueInteractionCondition, askedBeforeAnswer } from "./issue-question-context.js";
import { notStopHeldAnswer } from "../lib/person-stop-answer-hold.js";
import { gitStateSaveRest, readSystemRecovery, spentProviderSave, unrecoverableSavedFilesNotice } from "./system-recovery-state.js";
import { readWorkspaceProviderFailure } from "./workspace-provider-failure.js";
import { EXECUTION_RECONCILIATION_INTERVAL_MS } from "./execution-control-deadline.js";
import { legacyPreTurnWriter, preTurnFailure, preTurnRetrySession, preTurnSessionDecision, repeatedSignInMiss, samePreTurnWriter } from "./native-runtime/pre-turn-session.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { refuseCapRetry } from "./native-runtime/cap-start.fork.js";
import { failedWriterSaveIsSystems, failedWriterWorkspaceSave, pendingFailedWriterCapture, stoppedWriterOwesSave } from "./native-runtime/native-failed-workspace-recovery.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED } from "./native-runtime/native-tool-call-limit.js";
import { answersBlockedTask, crashDecisionCurrent, isSystemHeldProviderCrash, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemSignInWait } from "./native-runtime/native-terminal-hold.js";
import { transferRetryAt } from "./native-runtime/transfer-retry-at.fork.js";
import { retrySessionDecision, SESSION_CANNOT_CONTINUE_CODES } from "./native-runtime/retry-keeps-session.js";
import { currentRunFailureText } from "./native-runtime/native-exact-resume-failure.js";
import { readProviderAttemptOutcome } from "./native-runtime/provider-attempt-outcome.js";
import { NATIVE_WARM_OWNER_HANDOVER_TIMEOUT } from "./native-runtime/native-recovery-wait-codes.js";
import { failedAtRunnerStageUpload, pinKeptRestart } from "./native-runtime/kept-restart-source.fork.js";
import { RESTART_CLASS_FAILURE_CODES, continuationCauseIsSystemOwned, failedOnlyOnControllerLease, isLegacyLaunchUnpreparedFailure, isPersonOwnedFailureCode, isRecoveryRun }
  from "./continuation-cause.js";
import { isPersonOwnWakeSql } from "./person-own-wake.js";
import {
  FRESH_CONTINUATION_SCHEMA,
  consecutiveFreshContinuationCount,
  sharedContinuationAttempts,
} from "./recovery/continuation-ledger.js";
import { isPreDispatchResourceWait } from "./pre-dispatch-execution-evidence.js";
import { BACKLOG_CONTINUATION_MAX_AGE_MS, FRESH_CONTINUATION_CHECK_KEY, FRESH_CONTINUATION_LIMIT_REACHED_REASON, endedBeforeStartingWorkSql,
  dependencyOwnsBlock, failureOwnsBlock, freshContinuationCheckDue, heldExecutionWhere, heldRunIdSql, interruptionEligibility,
  matchesSavedAnswer, readSetupHoldInput,
  liveDispositionHoldSql, recentInterruptionSourceSql, sourceRunKey } from "./fresh-continuation-eligibility.js";
import { lockHeldReview, separateReviewComments, withHeldReviewHead, type HeldReviewObservation } from "./held-github-review.js";

export { BACKLOG_CONTINUATION_MAX_AGE_MS, BACKLOG_CONTINUATION_SOURCE_CODES, FRESH_CONTINUATION_CHECK_KEY,
  FRESH_CONTINUATION_LIMIT_REACHED_REASON, freshContinuationCheckDue, heldExecutionWhere,
  rearmLimitReachedFreshContinuationChecks, recentInterruptionSourceSql,
  runsAwaitingSystemContinuation } from "./fresh-continuation-eligibility.js";

export { AUTOMATIC_CONTINUATION_WAKE_REASONS, PERSON_OWNED_FAILURE_CODES, isPersonOwnedFailureCode, isRecoveryRun } from "./continuation-cause.js";

/**
 * Fresh-continuation fallback: exact resumption of an unfinished run is an
 * optimization, never a requirement.
 *
 * When a run ended without finishing its work and nothing exact follows it
 * (no resumed session, no replacement, no scheduled retry, no saved input),
 * `ensureFreshContinuation` starts the task again in a fresh session from its
 * last verified saved workspace and its conversation. It needs no person and
 * no proof that the old executor stopped:
 *
 * - The old run keeps its own fencing. Its remote workspace epoch is abandoned
 *   when it still owns it, so its writer can never publish again and the next
 *   run restores the last committed save into a new root on a new allocation.
 *   The unverified files stay in the abandoned root (recorded on the
 *   workspace), unapplied.
 * - The opening context of the continuation names the cut-off run and every
 *   action whose outcome is unknown, so the agent checks before repeating a
 *   side effect.
 *
 * Eligibility is by classification, not by an allowlist: every failure is
 * eligible except the causes a person must resolve (`PERSON_OWNED_FAILURE_CODES`
 * and the task-level waits in `personOwnedTaskWait`). A failure code added
 * later falls back without a change here.
 *
 * Idempotent per source run: the task row lock serializes callers on every
 * server, and the recorded `freshContinuation.sourceRunId` (or any newer run of
 * the task) makes later calls a no-op. Bounded per task, not per failure: at
 * most `FRESH_CONTINUATIONS_PER_HOUR` continuations in a rolling hour (then it
 * backs off and is checked again), and at most
 * `FRESH_CONTINUATION_MAX_CONSECUTIVE` consecutive non-progressing fresh
 * continuations across hours until a run succeeds or a person intervenes.
 */

export { FRESH_CONTINUATION_SCHEMA };
export const FRESH_CONTINUATION_ACTOR = "fresh-continuation" as const;
/** Cause of the record written when the run left no hold of its own. Not an execution blocker. */
export const FRESH_CONTINUATION_CAUSE = "fresh_continuation" as const;
/** The restart lane's bound, reused: continuations per task per rolling hour. */
// Literal values (an import would be undefined under the heartbeat module's
// import cycle); a test pins them to SERVER_RESTART_RETRY_MAX_ATTEMPTS/_WINDOW_MS.
export const FRESH_CONTINUATIONS_PER_HOUR = 6;
/** Hard cap on consecutive non-progressing fresh continuations across hours/cadences. */
export const FRESH_CONTINUATION_MAX_CONSECUTIVE = 8;
export const FRESH_CONTINUATION_WINDOW_MS = 60 * 60_000;
const PERSON_RECHECK_MS = 60 * 60_000;
/** Consecutive pending checks (about 12 minutes) before the fallback stops waiting. */
/** Worst case from the first pending check to the fresh continuation. */
export const FRESH_CONTINUATION_PENDING_BOUND_MS = 10 * 60_000;
/** Longer cap while the exact-recovery owner shows progress (a new event or a renewed lease). */
export const FRESH_CONTINUATION_PROGRESS_BOUND_MS = 15 * 60_000;
/** Saved-work recovery that is running and advancing keeps its own budget. */
export const FRESH_CONTINUATION_SAVED_WORK_BOUND_MS = HELD_RECOVERY_BOUND_MS;
export const NATIVE_INTERRUPTION_NO_PROGRESS_DEADLINE_MS = FRESH_CONTINUATION_PROGRESS_BOUND_MS;
const EXACT_RECOVERY_RECHECK_MS = 60_000;

const UNFINISHED_STATUSES = ["failed", "timed_out", "interrupted", "cancelled"];
const LIVE_RUN_STATUSES = ["queued", "running", "scheduled_retry"];
const EXACT_RECOVERY_STATES = ["scheduled", "running", "awaiting_evidence"];

/**
 * How the continuation is kept apart from the old executor:
 * - `remote_epoch`: the old run's remote workspace epoch is fenced (abandoned, or
 *   already taken from it), so it can never publish; the next preparation
 *   restores the last committed save into a new root.
 * - `writer_ended`: the old local writer is proven gone (no process, no
 *   unsettled allocation), so the task workspace is safe to reuse.
 * - `fresh_isolated_workspace`: the old local writer is not proven gone, so the
 *   continuation gets a new isolated workspace and never writes the old
 *   directory. Nothing waits for that proof.
 */
export type FreshContinuationIsolation = "remote_epoch" | "writer_ended" | "fresh_isolated_workspace";

export type FreshContinuationTrigger = "recovery_refused" | "held_recovery" | "continuation_wake" | "assigned_work";

/**
 * Why the fallback gives a Pi provider crash the system holds to the board (native-interruption-continuation.ts hands
 * it over) instead of continuing it: retryKeepsSession cannot prove the saved session is still the task's (a person's
 * Retry already kept it, an external chat). Never a fresh session. A person's message that waits is no such reason.
 */
export const PROVIDER_CRASH_BOARD_REASONS = ["provider_crash_session_not_kept"] as const;

export type FreshContinuationResult =
  | { kind: "continued"; recoveryActionId: string; delivery: "recorded" | "caller_owns" | "saved_input" | "restore_only"; isolation: FreshContinuationIsolation }
  | { kind: "already_continued"; recoveryActionId: string }
  | { kind: "successor_exists" }
  | { kind: "dependency_wait" }
  | { kind: "person_owned"; reason: string }
  | { kind: "backoff"; retryAt: Date }
  | { kind: "exact_recovery_pending"; reason: string; retryAt: Date; progressAt?: number; savedWorkSignature?: string }
  | { kind: "not_applicable"; reason: string };

type Input = {
  companyId: string;
  runId: string;
  trigger: FreshContinuationTrigger;
  now?: Date;
  /**
   * `record`: record one durable continuation that the execution-continuation
   * worker delivers. `caller_owns`: the caller is admitting a wake for this
   * task in the same transaction, and that wake is the continuation.
   */
  delivery?: "record" | "caller_owns";
  /**
   * Continue only when the person's saved wake itself carries the input, in the
   * task's own workspace. A continuation that would need isolation (the failed
   * turn's end cannot be proven from here) is left to the owning controller's
   * disposition pass, and nothing is recorded here.
   */
  savedInputOnly?: boolean;
  assignedWorkClaim?: true;
  // Fork: workspace recovery can hand back only its own cancelled result.
  recoveredCancellationActionId?: string;
  // Fork: only the held worker observes the live head, outside its transaction.
  heldReview?: HeldReviewObservation;
};

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export const SAVED_INPUT_CONTINUATION_KEY = "savedInputFreshContinuation" as const;

/** `freshContinuation.session` when the continuation resumes the task's own session (see `nativeSessionUntouchedByRun`). */
export const FRESH_CONTINUATION_SESSION_KEPT = "kept" as const;

export function runRefusedBackup(run: { errorCode: string | null; error: string | null; resultJson?: unknown }) {
  return (run.errorCode === "runner_harness_state_mismatch" || run.errorCode === "native_session_interrupted") &&
    /^(?:native_session_recovery_failed: (?:Error: )?)?runner_harness_state_mismatch: backup_without_reusable_lease$/.test(currentRunFailureText(run) ?? "");
}

const CONVERSATION_FILES_UNREAD = /runner_harness_state_mismatch: (?:provider_state_unreadable|resumed_unavailable(?<gone>: its_files_are_gone)?)$/;

/** Fork: the start found the conversation's own files gone from its sandbox, or could not read them. Gone is gone. What could not be read is tried
 * again, and only these failures count. The last retry that the hard limit permits then opens a new conversation that says why, for else nobody ever would. */
async function conversationFilesGivenUp(tx: Db, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  const unread = CONVERSATION_FILES_UNREAD.exec(currentRunFailureText(run) ?? "");
  if (!unread) return false;
  if (unread.groups?.gone !== undefined) return true;
  const last = await tx.execute<{ error: string | null }>(sql`select error from heartbeat_runs where company_id = ${run.companyId}::uuid
    and native_session_id = ${run.nativeSessionId}::uuid order by created_at desc limit ${FRESH_CONTINUATION_MAX_CONSECUTIVE}`);
  return last.length === FRESH_CONTINUATION_MAX_CONSECUTIVE && [...last].every(({ error }) => CONVERSATION_FILES_UNREAD.test(error ?? ""));
}

/** True when a recorded continuation resumes the task's session rather than starting a fresh one. */
export function freshContinuationKeepsSession(evidence: Record<string, unknown> | null | undefined): boolean {
  return object(object(evidence).freshContinuation).session === FRESH_CONTINUATION_SESSION_KEPT;
}

/** A missing keep is a refusal, never permission to start fresh. Only readKeptPiCrash proves the keep. */
export function requiresCrashResume(evidence: Record<string, unknown>): boolean {
  const fresh = object(evidence.freshContinuation);
  return evidence.crashSession !== undefined || (fresh.failureCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE && fresh.awaitedTasksDone !== true);
}

/** Fork: whether nobody has decided the task anew since this continuation was recorded. That is asked whether or not the run
 * must go on in the saved conversation. The record left the task open, so any other status was set after it: hours can pass
 * until the run starts, for example while the agent is paused. Whatever ended the run, a Blocked that says what else the
 * task waits for is such a decision. */
export function continuationDecisionCurrent(task: { status: string; statusVersion: number; lastStatusDecisionId: string | null; unblockDescriptor: unknown },
  evidence: Record<string, unknown>): boolean {
  if (requiresCrashResume(evidence)) return crashDecisionCurrent(task, evidence);
  const fresh = object(evidence.freshContinuation);
  if (fresh.awaitedTasksDone === true) return ["todo", "in_progress"].includes(task.status);
  // Restoring only the files leaves the task Blocked, and an operator's own record has no fresh continuation.
  return !(fresh.recordedAt && fresh.delivery !== "restore_only" && task.status === "blocked" && task.unblockDescriptor);
}

/** Fork: somebody blocked the task after its continuation was recorded and before any run began to work on it, and said what
 * else it waits for. The awaited tasks were done by then: their end is no reason to start it, not for that edit's own wake nor
 * for a sweep. The continuation's own run can still wait for a place, or have been dropped when its turn came. */
export async function blockedAfterContinuation(tx: Db, issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt" | "unblockDescriptor">): Promise<boolean> {
  if (issue.status !== "blocked" || !issue.unblockDescriptor || !issue.blockedTransitionAt) return false;
  const recordedAt = sql`(${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}')::timestamptz`;
  const [record] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.status, "resolved"),
    or(sql`${issueRecoveryActions.evidence}->>'continuationDelivery' in ('pending', 'delivered')`, sql`${issueRecoveryActions.evidence}->>'continuationInvalidatedReason' = 'task_changed'`),
    sql`${recordedAt} <= ${issue.blockedTransitionAt.toISOString()}::timestamptz`,
    sql`not exists (select 1 from heartbeat_runs later where later.company_id = ${issue.companyId}
      and (later.native_issue_id = ${issue.id} or later.issue_id = ${issue.id}) and later.created_at >= ${recordedAt} and later.started_at is not null)`)).limit(1);
  return record !== undefined;
}

export { failedAtRunnerStageUpload } from "./native-runtime/kept-restart-source.fork.js";

// Fork: these releases already have their own decision and receiver checks.
export function restartOwnsKeep(evidence: Record<string, unknown>) {
  const fresh = object(evidence.freshContinuation);
  return fresh.restartWithoutSavedInput === true || fresh.keptCheckpoint != null || fresh.restartStageUpload === true
    || (fresh.failureCode === NATIVE_WARM_OWNER_HANDOVER_TIMEOUT && !fresh.preTurnWriter);
}

/** A new execution environment need not replace a conversation the failed run never used. */
export async function nativeSessionUntouchedByRun(tx: Db,
  run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "id">): Promise<boolean> {
  if (await preTurnFailure(tx, { companyId: run.companyId, runId: run.id }, "publish")) return true;
  return nativeSessionUntouchedBySourceRun(tx, { companyId: run.companyId, runId: run.id });
}

/** Fork: preserve a real fresh request. A Retry lost before its session was selected can still
 * carry the older worker's default, but must prove itself again. */
async function lostRetryOnly(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "id" | "runtimeMode" | "errorCode" | "error" | "contextSnapshot" | "resultJson">) {
  return run.runtimeMode === "native" && run.contextSnapshot?.forceFreshSession === true && failedOnlyOnControllerLease(run)
    && await (await import("./native-runtime/person-retry-checkpoint.fork.js")).lostBeforeRetrySelection(db, run.companyId, run.id)
    && await readProviderAttemptOutcome(db, { companyId: run.companyId, runId: run.id, sinceSeq: 0 }) === "provider_not_started";
}

// Fork: only the failure writer's code or ledger is affirmative evidence.
// An empty event window alone is not proof that setup failed before a turn.
function failedBeforeTurn(run: { errorCode: string | null; runnerProfileJson?: unknown }) {
  return run.errorCode === NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE || !!readFailedBeforeProviderTurnRecord(run.runnerProfileJson);
}

// Fork: prove the resolved setup hold saw no provider work. This does
// not by itself authorize reusing the failed run's conversation.
async function setupBeforeTurn(tx: Db, run: typeof heartbeatRuns.$inferSelect) {
  if (await readProviderAttemptOutcome(tx, { companyId: run.companyId, runId: run.id, sinceSeq: 0 }) !== "provider_not_started") return false;
  // An explicit setup failure must also agree with the Stop path's event and result checks.
  const [proof] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
    noProviderTurnWork(sql`${heartbeatRuns.companyId}`, sql`${heartbeatRuns.id}`)));
  return !!proof;
}

/** `nativeSessionUntouchedByRun` for a run named by id: its automatic continuation resumes the task's session. */
export async function nativeSessionUntouchedBySourceRun(db: Pick<Db, "select">, input: { companyId: string; runId: string }) {
  if (await preTurnFailure(db, input)) return true;
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, runtimeMode: heartbeatRuns.runtimeMode,
    errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, contextSnapshot: heartbeatRuns.contextSnapshot,
    resultJson: heartbeatRuns.resultJson, status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  // Every read below is a select; a caller inside a transaction passes that transaction.
  return Boolean(run && UNFINISHED_STATUSES.includes(run.status) && await lostRetryOnly(db as Db, run));
}

// Fork: withdraw only a restart's own fresh-session request. A new workspace
// does not invalidate the conversation. The usual identity, credential, config,
// workspace and provider checks still decide whether this checkpoint opens.
async function restartCanKeepSession(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  const issueId = run.nativeIssueId ?? run.issueId;
  if (!issueId || run.runtimeMode !== "native" || !UNFINISHED_STATUSES.includes(run.status)
    || !RESTART_CLASS_FAILURE_CODES.some(code => code === run.errorCode)
    || SESSION_CANNOT_CONTINUE_CODES.has(run.errorCode ?? "") || run.resultJson?.nativeExactResumeRefusal !== undefined
    || currentRunFailureText(run)?.trim() === "native_controller_recovery_missing_evidence:retained_sandbox_binding") return false;

  // An empty queue doesn't imply an empty opening: a system wake can owe
  // the interrupted turn's messages. Leave their entire policy to stock.
  const context = object(run.contextSnapshot);
  const sealed = object(context.firstTurnQueuedInput).commentIds;
  const carried = object(run.resultJson?.continuedSessionInput).commentIds;
  if (context.forceFreshSession === true || context.commentId || context.wakeCommentId || queuedCommentIdsFromRunContext(context).length
    || (Array.isArray(sealed) && sealed.length) || (Array.isArray(carried) && carried.length)
    || Object.keys(object(run.resultJson?.queuedSteeringAcknowledgements)).length) return false;

  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).innerJoin(agents, and(eq(agents.companyId, agentTaskSessions.companyId),
      eq(agents.id, agentTaskSessions.agentId), eq(agents.adapterType, agentTaskSessions.adapterType))).where(and(
      eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId),
      sql`not exists (select 1 from ${chatConversations} c where c.company_id = ${run.companyId} and c.issue_id = ${issueId})`)).limit(1);
  const sessionId = saved?.params?.sessionId;
  if (!saved?.lastRunId || typeof sessionId !== "string" || !sessionId.trim()
    || (run.nativeSessionId && run.nativeSessionId !== sessionId)) return false;
  // A failed setup can have no checkpoint of its own. Only the exact pointer
  // writer may supply it, never an arbitrary earlier run in this conversation.
  let checkpoint = object(run.runnerProfileJson?.sessionCheckpoint);
  if (!Object.keys(checkpoint).length && saved.lastRunId !== run.id) {
    const [prior] = await tx.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.id, saved.lastRunId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, sessionId), inArray(heartbeatRuns.status, ["succeeded", ...UNFINISHED_STATUSES]))).limit(1);
    checkpoint = object(prior?.profile?.sessionCheckpoint);
  }
  const identity = object(checkpoint.identity);
  return typeof checkpoint.sessionId === "string" && !!checkpoint.sessionId.trim() && identity.sessionId === sessionId
    && identity.runId === saved.lastRunId && identity.companyId === run.companyId
    && identity.agentId === run.agentId && identity.issueId === issueId;
}

export async function nativeSessionKeepForSourceRun(db: Pick<Db, "select">, input: { companyId: string; runId: string }) {
  const [run] = await db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  return Boolean(run && await restartCanKeepSession(db, run));
}

// Fork: a Send may itself deliver a recorded restart, or join it before
// claim. Check every message in the claimed opening, not the wake actor or
// the recovery's inherited identity. A resolved card has its own wake.
export async function restartInputChangesPerson(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string; responsibleUserId: string | null;
  context: Record<string, unknown>; verifiedRetrySourceId?: string;
}): Promise<boolean> {
  const { companyId, issueId, agentId, runId, context } = input;
  let firstLossId = input.verifiedRetrySourceId;
  // A recovery can use either a settled pin or a stage pin. Consecutive
  // failed uploads in a stage pin need not have automatic retry links. Start
  // the author check at the oldest upload in either proof (newest first).
  // The selector still revalidates the whole pin before using the checkpoint.
  if (!firstLossId && typeof context.recoveryActionId === "string" && isUuidLike(context.recoveryActionId)) {
    const [held] = await db.select({
      first: sql<string | null>`${issueRecoveryActions.evidence}#>>'{freshContinuation,keptCheckpoint,uploads,-1}'`,
    }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.returnOwnerAgentId, agentId),
      eq(issueRecoveryActions.id, context.recoveryActionId), sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${runId}`,
      or(sql`${issueRecoveryActions.evidence}#>'{freshContinuation,keptCheckpoint,held}' = 'true'::jsonb`,
        sql`${issueRecoveryActions.evidence}#>'{freshContinuation,keptCheckpoint,stage}' = 'true'::jsonb
          and ${issueRecoveryActions.evidence}#>'{freshContinuation,keptCheckpoint,uploads,1}' is not null`)));
    if (held) {
      if (!held.first || !isUuidLike(held.first)) return true;
      firstLossId = held.first;
    }
  }
  const comments = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId]
    .filter((id): id is string => typeof id === "string" && id.length > 0))];
  const card = context.interactionId;
  // The opening also reads task history. A later message or answer can be
  // visible there before its wake has joined (or even been delivered). Use
  // the interrupted run's exact database timestamp, not the prior writer's.
  // Start at the earliest proven loss, never a source named only by the
  // wake. Follow any earlier automatic deliveries too.
  const origin = sql`(with recursive chain(id, depth) as (
    select ${firstLossId ?? runId}::uuid, ${firstLossId ? 1 : 0}::int
    union all
    select source.id, chain.depth + 1 from chain
    join ${heartbeatRuns} child on child.id = chain.id and child.company_id = ${companyId}
      and child.agent_id = ${agentId} and coalesce(child.native_issue_id, child.issue_id) = ${issueId}
    left join ${agentWakeupRequests} retry on retry.company_id = child.company_id and retry.agent_id = child.agent_id
      and retry.id = ${canonicalExecutionUuid(sql`child.context_snapshot->>'taskRetryRequestId'`)}
      and retry.run_id = child.id and retry.reason = 'task_retry' and retry.payload->>'issueId' = ${issueId}
      and retry.payload#>>'{taskRetry,initiatedBy}' = 'restart_recovery'
    left join ${issueRecoveryActions} action on action.company_id = child.company_id and action.return_owner_agent_id = child.agent_id
      and action.source_issue_id = ${issueId} and action.id = ${canonicalExecutionUuid(sql`child.context_snapshot->>'recoveryActionId'`)}
      and action.evidence#>>'{freshContinuation,delivery}' = 'recorded'
      and action.evidence#>>'{freshContinuation,session}' = 'kept'
    join ${heartbeatRuns} source on source.company_id = child.company_id and source.agent_id = child.agent_id
      and coalesce(source.native_issue_id, source.issue_id) = ${issueId}
      and source.id = coalesce(
        case when child.scheduled_retry_reason in ('transient_failure', 'server_restart', 'interrupted_preparation')
          then child.retry_of_run_id end,
        ${canonicalExecutionUuid(sql`retry.payload#>>'{taskRetry,sourceRunId}'`)},
        ${canonicalExecutionUuid(sql`action.evidence#>>'{freshContinuation,sourceRunId}'`)})
      and (source.error_code in (${sql.join(RESTART_CLASS_FAILURE_CODES.map(code => sql`${code}`), sql`, `)})
        or (source.error_code = 'native_provider_terminal_failed'
          and action.evidence#>'{freshContinuation,keptCheckpoint,acceptedTransport}' = 'true'::jsonb))
    where chain.depth < 32
  ) select id, depth from chain where depth > 0 order by depth desc limit 1) restart_origin`;
  const [decision] = await db.select({
    // A corrupt cycle or an unproven longer chain cannot authorize a keep.
    person: sql<string | null>`case when restart_origin.depth < 32 then ${heartbeatRuns.responsibleUserId} end`,
    otherInput: sql<boolean>`exists (
      select 1 from ${issueComments}
      where ${issueComments.companyId} = ${companyId} and ${issueComments.issueId} = ${issueId}
        and ${issueComments.createdAt} >= ${heartbeatRuns}.created_at and ${issueComments.deletedAt} is null
        and ${issueComments.authorType} = 'user' and (${issueComments.authorUserId} is null
          or ${issueComments.authorUserId} is distinct from ${heartbeatRuns}.responsible_user_id)
    ) or exists (
      select 1 from ${issueThreadInteractions}
      where ${issueThreadInteractions.companyId} = ${companyId} and ${issueThreadInteractions.issueId} = ${issueId}
        and ${issueThreadInteractions.resolvedAt} >= ${heartbeatRuns}.created_at
        and ${issueThreadInteractions.resolvedByUserId} is not null
        and ${issueThreadInteractions.resolvedByUserId} is distinct from ${heartbeatRuns}.responsible_user_id
    )`,
  }).from(heartbeatRuns).innerJoin(origin, sql`restart_origin.id = ${heartbeatRuns.id}`)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      sql`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}) = ${issueId}`)).limit(1);
  if (!decision) return !!firstLossId;
  if (!decision.person || decision.person !== input.responsibleUserId || decision.otherInput || !comments.every(isUuidLike)) return true;
  if (card) {
    if (typeof card !== "string" || !isUuidLike(card)) return true;
    const [answer] = await db.select({ person: issueThreadInteractions.resolvedByUserId, agent: issueThreadInteractions.resolvedByAgentId })
      .from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, companyId),
        eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.id, card)));
    if (!answer || (answer.person ? answer.person !== decision.person : !answer.agent)) return true;
  }
  if (!comments.length) return false;
  const authors = await db.select({ type: issueComments.authorType, agent: issueComments.authorAgentId, person: issueComments.authorUserId })
    .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      inArray(issueComments.id, comments), isNull(issueComments.deletedAt)));
  // Only peers are neutral. A system comment may carry an outside sender's
  // words; a missing, deleted or unattributed message cannot authorize a resume.
  return authors.length !== comments.length || authors.some(({ type, agent, person }) => {
    if (type === "agent" || (type === null && agent)) return false;
    return !person || person !== decision.person;
  });
}

// Fork: the no-waiting-input decision and its delivery must see the same receipts.
export function waitingPersonReceipt(companyId: string, issueId: string) {
  return and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`);
}

async function markSavedInputContinuation(tx: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string;
  sessionKept: boolean; reviewWakeId?: string; answerWakeId?: string; refusedBackup?: boolean;
  messages?: Awaited<ReturnType<typeof readSetupHoldInput>>["messages"] }) {
  // Wake-queue loads recovery adapters that import this module during startup.
  const { wakeDispatchOrder } = await import("../modules/wake-queue/index.js");
  const saved = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload, author: agentWakeupRequests.requestedByActorId })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      input.reviewWakeId ? eq(agentWakeupRequests.id, input.reviewWakeId) : undefined,
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
    )).orderBy(...wakeDispatchOrder).for("update");
  const undelivered = new Set(await undeliveredLegacyUserCommentIds(tx, input.companyId, input.issueId, input.agentId,
    saved.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))));
  // Fork: a verified card reply may carry no comment ids. It still needs
  // the failed source and its writer pin when the old box is resumed.
  const agent = input.messages?.find(m => m.actor === "agent");
  const head = saved.find(wake => wake.id === input.answerWakeId ||
    queuedCommentIdsFromWakePayload(wake.payload).some(id => undelivered.has(id)))
    ?? (agent && { id: agent.wakeId, payload: agent.payload, author: null });
  if (!head) return;
  let payload = object(head.payload);
  // Fork: one ordinary saved carrier per person. The agent drain must not take
  // the task first, and a second person's messages must stay on their receipt.
  const others = input.messages?.filter(m => m.wakeId !== head.id &&
    (m.actor === "agent" || (m.author === head.author && undelivered.has(m.id))));
  if (others?.length) {
    const ids = [...queuedCommentIdsFromWakePayload(payload), ...others.flatMap(message => {
      const held = queuedCommentIdsFromWakePayload(message.payload);
      return message.actor === "agent" ? held : held.filter(id => undelivered.has(id));
    })];
    const { inSavedOrder } = await import("./conversation-owed-input.js");
    payload = withQueuedCommentIdsInWakePayload(payload,
      await inSavedOrder(tx, input.companyId, input.issueId, ids), { preserveSource: true });
    await tx.update(agentWakeupRequests).set({ status: "coalesced", finishedAt: new Date(), updatedAt: new Date(),
      payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify({ coalescedIntoFreshContinuationOf: input.sourceRunId })}::jsonb` })
      .where(and(eq(agentWakeupRequests.companyId, input.companyId), inArray(agentWakeupRequests.id, others.map(m => m.wakeId)),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)));
  }
  const wakeContext = object(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  const context = { ...wakeContext, ...(input.sessionKept ? {} : freshAfterUnfinishedRun(wakeContext)), // Fork: nobody asked for it.
    previousRunId: input.sourceRunId,
    ...(input.refusedBackup ? { refusedBackupSourceRunId: input.sourceRunId } : {}),
    [SAVED_INPUT_CONTINUATION_KEY]: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: input.sourceRunId } };
  await tx.update(agentWakeupRequests).set({ payload: { ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: context } })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, head.id)));
  if (head.author) return { id: head.id, author: head.author, ids: queuedCommentIdsFromWakePayload(payload) };
}

/** Called at comment creation under the task lock, after comparing the author
 * with the task's responsible person. Only pending saved messages qualify. */
export async function recordSavedInputReply(tx: Db, comment: typeof issueComments.$inferSelect) {
  // Fork: the newest reply can be discarded independently. Keep its predecessor
  // on this hand-back only, including the single id saved by an older writer.
  const evidence = issueRecoveryActions.evidence;
  await tx.update(issueRecoveryActions).set({ evidence: sql`${evidence}
    || jsonb_build_object('savedSessionReplyCommentId', ${comment.id}::text)
    || case when jsonb_typeof(${evidence}->'savedSessionReplyCommentId') = 'string'
      then jsonb_build_object('savedSessionPriorReplyCommentIds',
        coalesce(${evidence}->'savedSessionPriorReplyCommentIds', '[]'::jsonb) || (${evidence}->'savedSessionReplyCommentId'))
      else '{}'::jsonb end` }).where(and(
    eq(issueRecoveryActions.companyId, comment.companyId), eq(issueRecoveryActions.sourceIssueId, comment.issueId),
    // Fork: check responsibility on the locked task in this comment's company.
    sql`exists (select 1 from ${issues} task where task.company_id = ${comment.companyId} and task.id = ${comment.issueId}
      and task.responsible_user_id = ${comment.authorUserId} and task.status in ('blocked', 'todo', 'in_progress'))`,
    eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
    sql`${issueRecoveryActions.updatedAt} < ${comment.createdAt.toISOString()}::timestamptz`,
    sql`${issueRecoveryActions.evidence}->>'continuationInvalidatedReason' = 'saved_session_unverified'`,
    sql`exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${comment.companyId} and w.run_id is null
      and w.status = 'deferred_issue_execution' and w.payload->>'issueId' = ${comment.issueId}
      and w.agent_id = ${issueRecoveryActions.returnOwnerAgentId}
      and w.payload#>>'{_paperclipWakeContext,savedInputFreshContinuation,sourceRunId}' =
        ${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}')`));
}

function isHandedBackSession(evidence: Record<string, unknown>) {
  return evidence.continuationDelivery === "exhausted" && evidence.continuationInvalidatedReason === "saved_session_unverified"
    && object(evidence.freshContinuation).delivery === "saved_input" && freshContinuationKeepsSession(evidence);
}

export async function savedCommentHandedBack(tx: Db, companyId: string, issueId: string,
  payload: Record<string, unknown> | null, recoveryActionId?: unknown) {
  const context = object(payload?.[DEFERRED_WAKE_CONTEXT_KEY]);
  const decision = await savedInputContinuationDecision(tx, { companyId, issueId, context });
  return Boolean(decision && (recoveryActionId === undefined || recoveryActionId === decision.id) && isHandedBackSession(decision.evidence));
}

/** A pre-upgrade keep may belong to a saved message, not the delivery worker.
 * Under the task lock, pin its original writer or keep the message waiting and
 * tell the person why. Never manufacture a receiver-only pin. */
export async function savedInputSessionDecision(tx: Db, task: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "assigneeAgentId" | "conversationAgentId" | "conversationUserId" | "responsibleUserId" | "executionRunId" | "checkoutRunId"
  | "projectId" | "parentId" | "assigneeUserId" | "originKind" | "originId">,
  agentId: string, payload: Record<string, unknown> | null, path: "release" | "admission" | "retry", wakeId: string):
  Promise<"proceed" | "wait" | "fresh" | NonNullable<Awaited<ReturnType<typeof preTurnRetrySession>>>> {
  const context = object(payload?.[DEFERRED_WAKE_CONTEXT_KEY]);
  if (context.forceFreshSession === true || !context[SAVED_INPUT_CONTINUATION_KEY]) return "proceed";
  const { companyId, id: issueId } = task;
  const decision = await savedInputContinuationDecision(tx, { companyId, issueId, context });
  if (!decision || !freshContinuationKeepsSession(decision.evidence) || restartOwnsKeep(decision.evidence)) return "proceed";
  if (task.assigneeAgentId !== agentId || decision.returnOwnerAgentId !== agentId || !isUuidLike(decision.sourceRunId)) return "wait";
  if (decision.evidence.continuationDelivery !== "not_requested") {
    // The later message and its committed, unclaimed receipt are the release
    // signal, not an argument to a post-commit callback. Reread both under
    // the task lock, including when a restart made the sweep the first reader.
    const owner = task.conversationAgentId ? task.conversationUserId : task.responsibleUserId;
    const prior = decision.evidence.savedSessionPriorReplyCommentIds;
    const replies = [decision.evidence.savedSessionReplyCommentId, ...(Array.isArray(prior) ? prior : [])]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id));
    if (path === "retry" || !isHandedBackSession(decision.evidence) || !owner ||
        (!task.conversationAgentId && !replies.length)) return "wait";
    const { currentConversationCommentCondition } = await import("./agent-conversations.js");
    const [sent] = await tx.select({ at: issueComments.createdAt }).from(agentWakeupRequests)
      .innerJoin(issueComments, and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
        sql`${issueComments.id}::text = ${agentWakeupRequests.payload}->>'commentId'`))
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
        eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, owner),
        personOwnWake(), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.id} <> ${wakeId}`,
        or(and(eq(agentWakeupRequests.reason, "issue_commented"),
          sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,source}' = 'issue.comment'`),
          task.conversationAgentId ? undefined : and(eq(agentWakeupRequests.reason, "issue_reopened_via_comment"),
            sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,source}' = 'issue.comment.reopen'`,
            // Fork: the same owner's reply can reopen a task completed after the hand-back.
            sql`${agentWakeupRequests.payload}->>'reopenedFrom' in ('blocked', 'done')`)),
        sql`${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? ${issueComments.id}::text`,
        task.conversationAgentId ? undefined : inArray(issueComments.id, replies),
        eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, owner), isNull(issueComments.authorAgentId),
        isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId), isNull(issueComments.conversationSessionGeneration),
        gt(issueComments.createdAt, decision.updatedAt), sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition()))
      .orderBy(desc(issueComments.createdAt)).limit(1).for("share");
    // Fork: the owner's reply, not the handed-back receipt, sets the Stop boundary.
    const { savedReplyStillWanted } = await import("./saved-receipt-authority.js");
    if (!sent || !await savedReplyStillWanted(tx, task, agentId, decision.sourceRunId, sent.at)) return "wait";
    // Fork: assignment alone does not prove the person can still comment
    // when a pause lifts. Reuse the board's current authorization decision.
    if (!task.conversationAgentId) {
      const { authorizationService } = await import("./authorization.js");
      const scope = { issueId, projectId: task.projectId, parentIssueId: task.parentId,
        assigneeAgentId: agentId, assigneeUserId: task.assigneeUserId };
      const permission = await authorizationService(tx).decide({ actor: { type: "board", userId: owner, source: "session" },
        action: "issue:comment", scope, resource: { type: "issue", companyId, ...scope, originKind: task.originKind,
          originId: task.originId, responsibleUserId: owner, status: task.status } });
      if (!permission.allowed) return "wait";
    }
    return "fresh";
  }
  const fresh = object(decision.evidence.freshContinuation);
  const pinned = Object.hasOwn(fresh, "preTurnWriter");
  // Release copies the recorded restriction directly onto its receiver. A
  // resolved wait instead goes through wakeup(), which reads the writer anew.
  if (pinned && path === "release") return "proceed";
  const source = { companyId, agentId, issueId, runId: decision.sourceRunId };
  const writer = pinned ? await preTurnRetrySession(tx, source, true) : await legacyPreTurnWriter(tx, source);
  if (writer && pinned && samePreTurnWriter(fresh.preTurnWriter, writer)) return writer;
  const current = and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, decision.id),
    eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
    sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'not_requested'`,
    sql`${issueRecoveryActions.evidence}->'freshContinuation' = ${JSON.stringify(decision.evidence.freshContinuation)}::jsonb`);
  if (writer && !pinned) {
    const [bound] = await tx.update(issueRecoveryActions).set({ updatedAt: new Date(),
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{freshContinuation,preTurnWriter}', ${JSON.stringify(writer)}::jsonb)`,
    }).where(current).returning({ id: issueRecoveryActions.id });
    return bound ? writer : "wait";
  }
  if (!["todo", "in_progress", "blocked"].includes(task.status) ||
      (task.executionRunId && task.executionRunId !== decision.sourceRunId) ||
      (task.checkoutRunId && task.checkoutRunId !== decision.sourceRunId)) return "wait";
  const note = task.conversationAgentId
    ? "Your message is saved, but the conversation could not be verified after the update. Send a new message to continue."
    : "The person responsible for this task must send a new message to continue.";
  const [stopped] = await tx.update(issueRecoveryActions).set({ updatedAt: new Date(), outcome: "blocked", nextAction: note,
    resolutionNote: note, evidence: sql`${issueRecoveryActions.evidence} || '{"continuationDelivery":"exhausted","continuationInvalidatedReason":"saved_session_unverified"}'::jsonb`,
  }).where(current).returning({ id: issueRecoveryActions.id });
  if (stopped) {
    const svc = issueService(tx);
    if (task.status !== "blocked") {
      await svc.updateForCompany(issueId, companyId, { status: "blocked" }, tx);
      await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: FRESH_CONTINUATION_ACTOR,
        action: "issue.updated", entityType: "issue", entityId: issueId, runId: decision.sourceRunId,
        details: { status: "blocked", previousStatus: task.status, reason: "saved_session_unverified" } });
    }
    await svc.addComment(issueId, note, {}, { authorType: "system",
      presentation: systemNoticePresentation({ tone: "warning", title: "Couldn't answer your message" }) });
  }
  return "wait";
}

export async function bindSavedInputContinuation(tx: Db, input: { companyId: string; issueId: string; agentId: string; wakeId: string;
  receivingRunId: string; context: Record<string, unknown> }) {
  delete input.context.preTurnRetrySession;
  const decision = await savedInputContinuationDecision(tx, input);
  if (!decision) return;
  const { sourceRunId, evidence } = decision;
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload, actorType: agentWakeupRequests.requestedByActorType,
    actorId: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.wakeId)));
  if (!wake || wake.actorType !== "user" || !wake.actorId) return;
  // Release promotes a new comment, not a Retry. Pin it to the decision's
  // writer, never to the current pointer or a field copied from the wake.
  if (freshContinuationKeepsSession(evidence) && !restartOwnsKeep(evidence) && input.context.forceFreshSession !== true) {
    input.context.preTurnRetrySession = { ...object(object(evidence.freshContinuation).preTurnWriter), receivingRunId: input.receivingRunId };
  }
  const { personRetryOwedQuestionIds } = await import("./fresh-continuation-retry-fold.js");
  const owed = await personRetryOwedQuestionIds(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId,
    sourceRunId, userId: wake.actorId, unstopped: true }) ?? [];
  if (!owed.length) return;
  const { inSavedOrder } = await import("./conversation-owed-input.js");
  const ids = await inSavedOrder(tx, input.companyId, input.issueId, [...owed, ...queuedCommentIdsFromRunContext(input.context)]);
  Object.assign(input.context, withQueuedCommentIdsInRunContext(input.context, ids), { carriedQuestionCommentIds: owed });
  if (!queuedCommentIdsFromWakePayload(wake.payload).length) return;
  await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, ids), updatedAt: new Date() })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.wakeId)));
}

export async function savedInputContinuationSource(db: Db, input: { companyId: string; issueId: string; context: Record<string, unknown> })
  : Promise<string | null> {
  return (await savedInputContinuationDecision(db, input))?.sourceRunId ?? null;
}

async function savedInputContinuationDecision(db: Db, input: { companyId: string; issueId: string; context: Record<string, unknown> }) {
  const sourceRunId = object(input.context[SAVED_INPUT_CONTINUATION_KEY]).sourceRunId;
  if (typeof sourceRunId !== "string" || input.context.previousRunId !== sourceRunId) return null;
  const [record] = await db.select({ id: issueRecoveryActions.id, returnOwnerAgentId: issueRecoveryActions.returnOwnerAgentId,
    updatedAt: issueRecoveryActions.updatedAt, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${sourceRunId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,delivery}' = 'saved_input'`)).limit(1);
  return record ? { sourceRunId, ...record } : null;
}

function holdRunId(evidence: Record<string, unknown>): string | null {
  const value = evidence.runId ?? evidence.sourceRunId;
  return typeof value === "string" ? value : null;
}

/** Task-level waits that belong to a person. Read under the task lock. */
export async function personOwnedTaskWait(tx: Db, input: { companyId: string; issue: typeof issues.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect }): Promise<string | null> {
  const { companyId, issue, run } = input;
  const [approval] = await tx.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, and(
    eq(approvals.id, issueApprovals.approvalId), eq(approvals.companyId, companyId),
  )).where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issue.id),
    inArray(approvals.status, ["pending", "revision_requested"]))).limit(1);
  if (approval) return "approval_pending";
  // Fork: an answer that waits here for its run gets past the questions that it gets past at its own start. Only one that this continuation
  // hands on counts. Another request would lift the wait, and the agent would get a turn without the answer: one for another agent, one that
  // is kept for the person's next message, one that starts no run by itself, and the one that shows a new card to the agent.
  const owedAnswer = exists(tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(waitingPersonReceipt(companyId, issue.id),
    eq(agentWakeupRequests.agentId, run.agentId), isNull(agentWakeupRequests.runId), notStopHeldAnswer,
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
    sql`${agentWakeupRequests.payload}->>'interactionId' = answer.id::text and ${agentWakeupRequests.payload}->>'interactionStatus' = answer.status
      and ${agentWakeupRequests.requestedByActorId} = answer.resolved_by_user_id`)));
  const [question] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issue.id),
    eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition(),
    sql`${askedBeforeAnswer(owedAnswer)} is not true`)).limit(1);
  if (question) return "question_pending";
  const [agent] = await tx.select({ status: agents.status, lifecycleState: agents.lifecycleState }).from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, run.agentId)));
  if (!agent || ["paused", "terminated", "pending_approval"].includes(agent.status) || agent.lifecycleState !== "ready")
    return "agent_not_available";
  const [company] = await tx.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId));
  if (company && company.status !== "active") return "company_paused";
  return null;
}

/** Actions of the source run that ended with an unknown outcome. */
async function unverifiedActions(tx: Db, run: typeof heartbeatRuns.$inferSelect): Promise<string[]> {
  const names = new Set<string>();
  for (const receipt of Object.values(object(object(run.resultJson).apiToolReceipts)).map(object)) {
    if (receipt.state !== "completed" || object(receipt.result).outcome === "unknown")
      names.add(typeof receipt.toolName === "string" ? receipt.toolName : "a Paperclip API call");
  }
  const rows = await tx.select({ toolName: toolInvocations.toolName }).from(toolInvocations).where(and(
    eq(toolInvocations.companyId, run.companyId), eq(toolInvocations.runId, run.id),
    sql`${toolInvocations.riskLevel} is distinct from 'read'`,
    inArray(toolInvocations.status, ["executing", "failed", "timed_out"]))).limit(20);
  for (const row of rows) names.add(row.toolName);
  return [...names].slice(0, 20);
}

export type FreshContinuationCreatedObjects = { subtasks: string[]; comments: string[]; documents: string[]; readFollowUps?: string[];
  editedFollowUps?: string[] };

async function taskHistoryReadsOfRun(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">) {
  const reads = await taskHistoryReadsForRun(tx, { companyId: run.companyId, runId: run.id });
  return new Map(reads.map(read => [read.commentId, read]));
}

const quoted = (value: string, max = 80) => `"${value.replace(/\s+/g, " ").trim().slice(0, max)}${value.length > max ? "..." : ""}"`;

async function createdObjects(tx: Db, run: typeof heartbeatRuns.$inferSelect): Promise<FreshContinuationCreatedObjects> {
  const [children, comments, revisions] = await Promise.all([
    tx.select({ identifier: issues.identifier, title: issues.title }).from(issues).where(and(
      eq(issues.companyId, run.companyId), eq(issues.originRunId, run.id), isNull(issues.hiddenAt)))
      .orderBy(asc(issues.createdAt)).limit(20),
    tx.select({ body: issueComments.body }).from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.createdByRunId, run.id), isNull(issueComments.deletedAt)))
      .orderBy(asc(issueComments.createdAt)).limit(10),
    tx.selectDistinct({ title: documents.title }).from(documentRevisions)
      .innerJoin(documents, eq(documents.id, documentRevisions.documentId))
      .where(and(eq(documentRevisions.companyId, run.companyId), eq(documentRevisions.createdByRunId, run.id))).limit(10),
  ]);
  const reads = await taskHistoryReadsOfRun(tx, run);
  const readComments = reads.size ? await tx.select({ id: issueComments.id, body: issueComments.body, updatedAt: issueComments.updatedAt })
    .from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), inArray(issueComments.id, [...reads.keys()]),
      eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt))).limit(10) : [];
  const unchanged = (comment: (typeof readComments)[number]) => comment.updatedAt.getTime() <= reads.get(comment.id)!.revision.getTime();
  const edited = readComments.filter(comment => !unchanged(comment));
  return {
    readFollowUps: readComments.filter(unchanged)
      .map(comment => `${quoted(comment.body)} (read at ${reads.get(comment.id)!.readAt.toISOString().slice(11, 16)} UTC)`),
    ...(edited.length ? { editedFollowUps: edited.map(comment => quoted(comment.body)) } : {}),
    subtasks: children.map(child => `${child.identifier ?? "subtask"} ${quoted(child.title)}`),
    comments: comments.map(comment => quoted(comment.body)),
    documents: revisions.map(revision => quoted(revision.title ?? "untitled document")),
  };
}

/** The opening context of the continuation. It names no person who must act. */
export function freshContinuationNote(input: { runId: string; unverified: string[]; workspace: "restored_last_save" | "kept" | "initial_recipe";
  created?: FreshContinuationCreatedObjects }) {
  const actions = input.unverified.length
    ? `These actions of that run have unverified outcomes: ${input.unverified.join(", ")}. For each one, first check whether it took effect.`
    : "No action of that run is recorded with an unknown outcome; check the task's recent history before repeating any side effect.";
  const files = input.workspace === "initial_recipe"
    ? "The first workspace save was not verified. The workspace is reconstructed at the original repository commits, without any unsaved edits."
    : input.workspace === "restored_last_save"
    ? "Its unsaved file changes could not be verified, so this run starts from the last saved version of the workspace; those changes were not applied."
    : "This run starts from the task's saved workspace.";
  // How to proceed. Nobody has to restore the previous attempt: the agent
  // checks, redoes what is missing, and asks only through the normal approval.
  const guidance = "Completed actions with recorded results are still not repeated; this applies only to the actions above, whose outcome is unknown. "
    + "If an action did not take effect, or repeating it is safe, do it again and continue the task. "
    + "If repeating it would be a governed or irreversible action, request it through the normal approval step. "
    + "Nothing about the previous attempt needs to be restored before you continue.";
  const created = input.created;
  const read = created?.readFollowUps?.length
    ? ` That run had already read these messages from a person: ${created.readFollowUps.join(", ")}. Answer each once; what it did after reading is below.`
    : "";
  const edited = created?.editedFollowUps?.length
    ? ` A person edited these messages after that run read them, so it never saw their current text; treat them as new: ${created.editedFollowUps.join(", ")}.`
    : "";
  const existing = created &&(created.subtasks.length || created.comments.length || created.documents.length)
    ? ` That run already did these, and they exist now: ${[
      created.subtasks.length ? `created subtasks ${created.subtasks.join(", ")}` : null,
      created.comments.length ? `posted comments ${created.comments.join(", ")}` : null,
      created.documents.length ? `saved documents ${created.documents.join(", ")}` : null,
    ].filter(Boolean).join("; ")}. Do not create or post them again; read them and continue from where they leave off.`
    : "";
  return `The previous attempt (run ${input.runId}) was cut off before it finished. ${files}${read}${edited}${existing} ${actions} ${guidance}`;
}

const USER_TEXT = "The previous run was cut off. Paperclip continues the task in a fresh run from its last saved work.";


// The replacement can lose contact during checkout, before it publishes a location
// or run reference. Fence just that empty reservation under the task and run locks.
// The original receipt (and any retained disk) stays attached to the task.
async function fenceUnpublishedReplacement(tx: Db, run: typeof heartbeatRuns.$inferSelect,
  issue: Pick<typeof issues.$inferSelect, "id" | "executionWorkspaceId">) {
  if (!issue.executionWorkspaceId || run.runnerProfileJson?.remoteWorkspace != null) return null;
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, run.companyId), eq(executionWorkspaces.id, issue.executionWorkspaceId),
    eq(executionWorkspaces.sourceIssueId, issue.id), sql`${executionWorkspaces.metadata} ? ${INITIAL_RECIPE}`)).for("update");
  if (!workspace) return null;
  const authority = readRemoteWorkspaceAuthority(workspace.metadata);
  if (!authority || authority.writerRunId !== run.id || authority.snapshotId || authority.location || authority.dirty) return null;
  const recipe = initialRecipe(workspace);
  if (!recipe?.sealedAt || recipe.publication || recipe.issueId !== issue.id || recipe.epoch >= authority.epoch) return null;
  const epoch = authority.epoch + 1;
  await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata,
    remoteWorkspace: { ...authority, epoch, writerRunId: null } }, updatedAt: new Date() }).where(and(
    eq(executionWorkspaces.companyId, run.companyId), eq(executionWorkspaces.id, workspace.id)));
  return { workspaceId: workspace.id, abandonedEpoch: authority.epoch, epoch, snapshotId: null, fromRecipe: true };
}

/** Abandons the source run's remote workspace epoch when it still owns it. */
async function fenceSourceWorkspace(tx: Db, run: typeof heartbeatRuns.$inferSelect) {
  const parsed = remoteWorkspaceRunReferenceSchema.safeParse(object(run.runnerProfileJson).remoteWorkspace);
  if (!parsed.success || parsed.data.state !== "prepared") return null;
  const reference = parsed.data;
  const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, run.companyId), eq(executionWorkspaces.id, reference.workspaceId)));
  let authority;
  try { authority = readRemoteWorkspaceAuthority(workspace?.metadata); } catch { return null; }
  if (!authority?.location || authority.writerRunId !== run.id || authority.epoch !== reference.epoch) return null;
  try {
    const abandoned = await tx.transaction(savepoint => abandonUnverifiedRemoteWorkspaceEpoch(savepoint, {
      companyId: run.companyId, workspaceId: reference.workspaceId, runId: run.id, epoch: authority.epoch,
      snapshotId: authority.snapshotId, location: authority.location! }));
    return { workspaceId: reference.workspaceId, abandonedEpoch: authority.epoch, epoch: abandoned.authority.epoch,
      ...(abandoned.fromRecipe ? { fromRecipe: true } : {}),
      snapshotId: authority.snapshotId,
      quarantine: { state: "retained_unapplied" as const, remoteCwd: authority.location.remoteCwd,
        providerLeaseId: authority.location.providerLeaseId } };
  } catch (error) {
    if (error instanceof Error && error.message === "remote_workspace_authority_changed") return null;
    throw error;
  }
}

/** Why a continuation waits for a failed native writer's files (`failedWriterFilesWait`). */
export const FAILED_WRITER_SAVE_PENDING = "failed_writer_save_pending" as const;
/** The same for a stopped one, until the rescue of its files is written down. */
export const STOPPED_WRITER_SAVE_PENDING = "stopped_writer_save_pending" as const;

/**
 * Ours (fork). A failed native writer that still holds its task's dirty epoch has files on that workspace only.
 * Abandoning the epoch would hand the workspace on at its last save without them, so the continuation never does
 * that before their save. It writes nothing itself: with no save recorded it tells the durable preservation work
 * and waits, and past this fallback's bound a save still not recorded goes to a person, with the files held. A
 * recorded save is waited for until its capture settles (complete, or exhausted by its own window), whatever this
 * fallback's bound. `null`: nothing of the run's files is pending here, or they are another owner's.
 */
async function failedWriterFilesWait(tx: Db, input: { run: typeof heartbeatRuns.$inferSelect; now: Date; recheck: Date; step: number; waitBounded: boolean;
  progressAt: number; savedWorkSignature: string }): Promise<FreshContinuationResult | null> {
  const { run, now, recheck, progressAt, savedWorkSignature } = input;
  const waiting = (reason: string, retryAt: Date): FreshContinuationResult => ({ kind: "exact_recovery_pending", reason,
    progressAt, savedWorkSignature, retryAt: new Date(Math.max(now.getTime() + 1_000, Math.min(retryAt.getTime(), now.getTime() + input.step))) });
  const save = await failedWriterWorkspaceSave(tx, run);
  if (save === "none") {
    // A stopped run's rescue is written down a moment after its Stop. From then on it is waited for like any other; this only covers
    // that moment, and no longer than this fallback waits for anything.
    if (input.waitBounded || !await stoppedWriterOwesSave(tx, run)) return null;
    await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
    return waiting(STOPPED_WRITER_SAVE_PENDING, recheck);
  }
  if (save === "owed") {
    // A result's files stay with their finalizer, and a run that may have done provider work with its own recovery.
    if (!await failedWriterSaveIsSystems(tx, run)) return null;
    await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
    return input.waitBounded ? { kind: "person_owned", reason: FAILED_WRITER_SAVE_PENDING } : waiting(FAILED_WRITER_SAVE_PENDING, recheck);
  }
  const capture = await pendingFailedWriterCapture(tx, run);
  return capture ? waiting("saved_work_recovery_running", new Date(Math.max(recheck.getTime(), capture.nextAttemptAt ?? 0))) : null;
}

/**
 * The one distinction this module turns on: a real human gate versus system
 * uncertainty.
 *
 * A human gate is a decision a person actually made or still owes: a pending
 * approval or question (`personOwnedTaskWait`), a hold a user owns, or an
 * operator decision recorded on the hold (an owner-gone attestation, an
 * explicit continuation, a reconciliation). The fallback never retires or
 * bypasses one. Fork: an ordinary question is no longer such a gate once the
 * person has answered another one after it and that answer waits for its run
 * (`askedBeforeAnswer`).
 *
 * Everything else is system uncertainty, however it is labelled: a
 * no-replay record (`automaticRecovery.replay: blocked`, "outcome unknown after
 * an interruption"), a hold whose owner type is `board` because nobody else was
 * assigned, or a controller whose process space cannot be verified. Owner type
 * alone never proves that a person must act. For these the fallback starts a
 * fresh run, never a replay: the interrupted turn is not re-sent, no tool call
 * or write is re-executed, and any governed action goes through its approval
 * gate again.
 */
export function isHumanGate(hold: Pick<typeof issueRecoveryActions.$inferSelect, "ownerUserId" | "evidence">): boolean {
  return Boolean(hold.ownerUserId) || hasHumanGateEvidence(hold.evidence);
}

const isRestoreHold = (hold: typeof issueRecoveryActions.$inferSelect) =>
  hold.evidence.workspaceRestoreFailure !== undefined || hold.evidence.workspaceRestoreRecovery !== undefined;
const blocksExecution = (hold: typeof issueRecoveryActions.$inferSelect) =>
  ["active", "escalated"].includes(hold.status) || object(hold.evidence.automaticRecovery).replay === "blocked";

/** A reconciliation hold that blocks the task and that this decision settles. */
function isOwnedReconciliationHold(hold: typeof issueRecoveryActions.$inferSelect, run: { error?: string | null }) {
  if (hold.kind === "stranded_assigned_issue") return false;
  const interruption = hold.kind === "active_run_watchdog" && ((RESTART_CLASS_FAILURE_CODES as readonly string[]).includes(hold.cause)
    || isSystemHeldProviderCrash(hold) || systemSignInWait(hold)
    // An older release held this controller launch gap as a pack incompatibility.
    || isLegacyLaunchUnpreparedFailure(hold.cause, run));
  if ((!(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause) && !interruption) || !blocksExecution(hold)) return false;
  if (isHumanGate(hold)) return false;
  // A restore hold is owned only once its saved-work recovery completed.
  return !isRestoreHold(hold) || readSystemRecovery(hold.evidence)?.state === "complete";
}

/**
 * The old local writer's state. `alive`: its process is running on this host,
 * so it is still executing and is settled by its own owner (stop, reaper)
 * first. `ended`: no process this host can see and no allocation or workspace
 * finalization left unsettled. `unproven`: anything else (another host, an
 * unsettled allocation); the continuation is isolated from it, never waits.
 */
async function localWriterState(tx: Db, run: typeof heartbeatRuns.$inferSelect): Promise<"alive" | "ended" | "unproven"> {
  // The shared owner proof compares the recorded process identity (host, PID
  // space, start time), so a recycled PID is never mistaken for the old writer.
  const proof = await proveRunProcessGone(run, "fresh_continuation");
  if (proof?.verdict === "alive") return "alive";
  if (proof?.verdict === "unprovable" || await hasPendingRunCleanup(tx, run.companyId, run.id)) return "unproven";
  return "ended";
}

/** The workspace selection a delivered continuation carries (read only when its context names it). */
export async function readFreshContinuationReadiness(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "contextSnapshot">, issueId: string) {
  const recordId = object(run.contextSnapshot).freshContinuationIsolation;
  if (typeof recordId !== "string" || !/^[0-9a-f-]{36}$/i.test(recordId)) return null;
  const [record] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    sql`${issueRecoveryActions.id}::text = ${recordId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}' = 'fresh_isolated_workspace'`)).limit(1);
  const sourceRunId = object(record?.evidence.freshContinuation).sourceRunId;
  if (typeof sourceRunId !== "string") return null;
  return { mode: "fresh_isolated_workspace" as const, retryIntentId: recordId, sourceRunId, retainedSourceIds: [] as string[] };
}

/**
 * True when a wake continues a cut-off run in a new isolated workspace. The
 * fallback cleared the task's workspace binding on purpose, and the run
 * prepares a new workspace itself, so admission must not refuse the wake for
 * lacking that binding (it would refuse it forever).
 */
export async function isFreshIsolatedContinuationWake(db: Db, input: { companyId: string; issueId: string;
  contextSnapshot: Record<string, unknown> | null | undefined }) {
  if (typeof object(input.contextSnapshot).freshContinuationIsolation !== "string") return false;
  return (await readFreshContinuationReadiness(db, { id: "", companyId: input.companyId,
    contextSnapshot: input.contextSnapshot ?? {} }, input.issueId)) !== null;
}

/**
 * True when the fallback replaced this run and its continuation reuses none of
 * the run's workspace: a new isolated workspace or an abandoned remote epoch.
 * Holds that only protect the old executor's resources then no longer stand
 * between the task and its next turn.
 */
export async function freshContinuationIsolatesRun(db: Db, input: { companyId: string; runId: string }): Promise<false | {
  /** The isolated continuation is recorded but not yet delivered as a run. */
  continuationPending: boolean;
}> {
  const [record] = await db.select({ isolation: sql<string>`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}'`,
    delivery: sql<string | null>`${issueRecoveryActions.evidence}->>'continuationDelivery'` }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${input.runId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}' in ('fresh_isolated_workspace', 'remote_epoch')`)).limit(1);
  if (!record) return false;
  // Only the recorded continuation carries the isolation marker that prepares
  // the new workspace, so while it is pending it must be the task's next run.
  return { continuationPending: record.isolation === "fresh_isolated_workspace" && record.delivery === "pending" };
}

/** Fork: a Stop first writes who pressed and that a stop is asked for, and its cancellation a moment later. The run can fall in between. */
function stopAskedFor(result: Record<string, unknown>): boolean {
  return ["user", "board", "agent"].includes(String(result.cancelledByActorType))
    && (["requested", "acknowledged"].includes(String(object(result.executionCancellation).state))
      || typeof object(result.startupCancellation).requestedAt === "string");
}

/**
 * Returns the person-owned or stop reason when an unfinished source run must
 * not be automatically continued, or `null` when automatic continuation is permitted.
 */
export function sourceRunPersonOwnedReason(run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "status" | "errorCode" | "error" | "runnerProfileJson" | "resultJson">,
  options: { skipFailureCode?: boolean } = {}): string | null {
  // Fork: the company's Emergency STOP only puts the work off, unless a person had stopped it herself just before. The server that
  // carries it out can close the run as "cancelled", which is a person's own stop everywhere else. Such a run goes on after the
  // Resume, as one does that the press itself closed.
  const byCompanyStop = isCompanyEmergencyStop(run);
  if (byCompanyStop && !isRunCutByPause(run)) return "stopped_on_request";
  const errorCode = byCompanyStop && run.errorCode === "cancelled" ? "company_emergency_stop" : run.errorCode;
  if (!options.skipFailureCode && (isPersonOwnedFailureCode(errorCode) || (errorCode && !continuationCauseIsSystemOwned({ ...run, errorCode }))))
    return errorCode!;
  // A Stop a person (or an agent acting on the task) asked for is never undone.
  const cancellation = readRunCancellation(run.resultJson);
  if ((cancellation && ["user", "agent"].includes(cancellation.initiator.type))
    || stopAskedFor(object(run.resultJson))
    || object(run.resultJson).operatorInterrupted === true
    // Fork: a Stop that ended the turn only, and the run fell after it.
    || personStoppedTurn(run.resultJson)
    || (run.status === "cancelled" && (isAcknowledgedNativeStop(run) || isAcknowledgedNativeReassignmentStop(run)
    // A cancellation that recorded neither its cause nor a system initiator may
    // be a person's Stop saved by an older release; it is never undone.
    || (!cancellation && !run.errorCode))))
    return "stopped_on_request";
  return null;
}

export async function ensureFreshContinuation(db: Db, input: Input): Promise<FreshContinuationResult> {
  return withHeldReviewHead(db, input.companyId, heldReview =>
    db.transaction(tx => continueFreshInTransaction(tx as unknown as Db, { ...input, heldReview })));
}

/**
 * The fallback inside the caller's transaction. Locks in the shared order
 * (task, coordinator, run, recovery actions, workspace); rows the caller
 * already locked are locked again harmlessly.
 */
/** R53: an authorized person's Retry of this run whose own save was refused by the workspace's Git
 * state: its recovery generation (intentId), or a generation whose last attempt was active after the
 * Retry was asked for (a Retry pressed before the generation existed), failed that way with at least
 * one attempt. Only then does a Git-state rest continue from the last saved files. */
async function gitStateRetryReceipt(tx: Db, input: { companyId: string; issueId: string; runId: string;
  holds: Array<typeof issueRecoveryActions.$inferSelect> }) {
  const rests = input.holds.flatMap(hold => {
    const state = readSystemRecovery(hold.evidence);
    const activeAt = hold.evidence.systemRecoveryActiveAt;
    return state && gitStateSaveRest(state) && state.sourceRunId === input.runId && state.attempts >= 1
      ? [{ state, activeAt: typeof activeAt === "number" ? activeAt : null }] : [];
  });
  if (!rests.length) return false;
  const retries = await tx.select({ id: agentWakeupRequests.id, requestedAt: agentWakeupRequests.requestedAt })
    .from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.reason, "task_retry"),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.requestedByActorType, "user"),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${input.runId}`)).limit(5);
  return retries.some(retry => rests.some(({ state, activeAt }) => state.intentId === retry.id
    || (state.intentId === null && activeAt !== null && activeAt > retry.requestedAt.getTime())));
}

export async function continueFreshInTransaction(tx: Db, input: Input): Promise<FreshContinuationResult> {
  const now = input.now && Number.isFinite(input.now.getTime()) ? input.now : new Date();
  const { companyId } = input;
  const [peek] = await tx.select({ issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId,
    contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, input.runId)));
  if (!peek) return { kind: "not_applicable", reason: "run_missing" };
  const contextIssueId = object(peek.contextSnapshot).issueId;
  const issueId = peek.nativeIssueId ?? peek.issueId ?? (typeof contextIssueId === "string" ? contextIssueId : null);
  if (!issueId) return { kind: "not_applicable", reason: "run_has_no_task" };
  const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, input.runId))).for("update");
  const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, input.runId))).for("update");
  if (!issue || !run) return { kind: "not_applicable", reason: "run_missing" };
  if (!UNFINISHED_STATUSES.includes(run.status) || !run.finishedAt) return { kind: "not_applicable", reason: "run_not_unfinished" };
  if (!issue.assigneeAgentId || issue.assigneeAgentId !== run.agentId || issue.assigneeUserId
    || ["done", "cancelled"].includes(issue.status)) return { kind: "not_applicable", reason: "task_changed" };

  const holds = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
    eq(issueRecoveryActions.sourceIssueId, issue.id),
    or(sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`, sql`${issueRecoveryActions.evidence}->>'sourceRunId' = ${run.id}`)))
    .orderBy(asc(issueRecoveryActions.createdAt), asc(issueRecoveryActions.id)).for("update");
  // Fork: a failed run writes down which Blocked it set on whatever record of the task is open then (`existing` in the wake queue's release),
  // and that can still be the record of the run before it, when a person's message began this one. Its own records then say nothing of
  // the Blocked, it looked like somebody else's decision, and nobody went on. The proof names the run and the version of the status.
  const ownRecord = holds.at(-1);
  if (issue.status === "blocked" && ownRecord && !holds.some(hold => object(hold.evidence.nativeFailureBlock).runId === run.id)) {
    const [other] = await tx.select({ block: sql<unknown>`${issueRecoveryActions.evidence}->'nativeFailureBlock'` }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
        sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,runId}' = ${run.id}`,
        sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,statusVersion}' = ${String(issue.statusVersion)}`)).limit(1);
    if (other) ownRecord.evidence = { ...ownRecord.evidence, nativeFailureBlock: other.block };
  }
  // Fork: workspace recovery may hand back its own files hold only when
  // the terminal failure left a cancelled result, not an applicable answer.
  const returnedHold = holds.find(h => h.id === input.recoveredCancellationActionId);
  if (input.recoveredCancellationActionId) {
    const refused = { kind: "not_applicable", reason: "no_saved_cancellation" } as const;
    if (input.trigger !== "held_recovery" || !returnedHold || returnedHold.status !== "active"
      || returnedHold.ownerType !== "system" || isHumanGate(returnedHold) || returnedHold.cause !== run.errorCode
      || run.errorCode !== "native_workspace_sync_out_retry_exhausted" || hasRecordedUserStopRequest(run) || personStopOutcome(run.resultJson)
      || coordinator?.phase !== "terminal_failure" || !coordinator.resultId || coordinator.leaseOwner
      || coordinator.failureDetail?.successorRunId || coordinator.failureCode !== run.errorCode) return refused;
    const [cancelled] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
        eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId), eq(nativeRunResults.schemaStatus, "accepted"),
        nativeCancelledTerminalCondition(nativeRunResults.resultJson)))
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, returnedHold.id),
        completedWorkspaceRecoveryCondition(run.id, { copybackOnly: true })));
    if (!cancelled || !await hasVerifiedWorkspaceRepair(tx, run)) return refused;
  }
  // Both the interruption worker and the held-work sweep authorize their
  // next turn here. Retire only this attempt's automatic replay permission;
  // a save still in progress or an independent human gate keeps its owner.
  if (await refuseCapRetry(tx, run)) {
    for (const hold of holds) {
      if (hold.kind !== "active_run_watchdog" || hold.ownerType !== "system" || hold.evidence.runId !== run.id ||
          !isOwnedReconciliationHold(hold, run) || (hold.evidence.systemRecovery && readSystemRecovery(hold.evidence)?.state !== "complete")) continue;
      await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId, sourceIssueId: issueId, actionId: hold.id,
        status: "cancelled", outcome: "cancelled", resolutionNote: CAP_START_MESSAGE });
    }
    return { kind: "person_owned", reason: CAP_START_REFUSED };
  }
  // A sibling can settle the files, not override the board's decision about the session.
  const crash = holds.find(hold => hold.kind === "active_run_watchdog" && hold.cause === NATIVE_PROVIDER_CRASH_HOLD_CAUSE
    && hold.evidence.runId === run.id && blocksExecution(hold));
  if (crash && !isSystemHeldProviderCrash(crash)) return { kind: "person_owned", reason: crash.cause };
  const prior = holds.find(hold => object(hold.evidence.freshContinuation).sourceRunId === run.id);
  if (prior) {
    await settleLateHolds(tx, { companyId, issue, run, prior, holds: holds.filter(hold => isOwnedReconciliationHold(hold, run)), now });
    return { kind: "already_continued", recoveryActionId: prior.id };
  }
  // The holds this decision owns: reconciliation holds that still block the
  // task. Workspace restore/repair holds stay with workspace recovery, and
  // resolved history is never rewritten.
  const ownedHolds = holds.filter(hold => hold === returnedHold || isOwnedReconciliationHold(hold, run));
  // Fork: only the spent save of an answered turn still holds the task. Nothing is left to wait for, and only a person's own
  // undelivered message or Retry may set its files aside (checked below, under the lock).
  const spentHold = input.trigger === "held_recovery" && !returnedHold && !coordinator?.leaseOwner && holds.filter(blocksExecution)
    .every(hold => hold.cause === "native_workspace_sync_out_retry_exhausted" && spentProviderSave(readSystemRecovery(hold.evidence)))
    ? holds.find(blocksExecution) : undefined;

  // This watchdog already owns one exact resume. A dispatch the gate cancelled before it
  // started neither needs a new Retry nor displaced the writer. Real successors still win below.
  const [refused] = crash ? [] : await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} <> ${run.id}`, runOfTaskSql(companyId, issue.id),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${run.createdAt.toISOString()}::timestamptz, ${run.id}::uuid)`,
    eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.startedAt), eq(heartbeatRuns.errorCode, "execution_reconciliation_required")))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  let personAsked = false;
  // A person's authorized Retry whose own save of a Git-state rest was refused
  // again (R53): the person asked, and the extra save already happened. It
  // ends the bounded wait like an elapsed bound, at any age of the source.
  const gitStateRetry = await gitStateRetryReceipt(tx, { companyId, issueId: issue.id, runId: run.id, holds });
  // A Git-state rest is never fenced without that receipt: the person's Retry
  // must have saved once more and been refused, whatever bound has elapsed.
  // Every hold shape counts, including resolved no-replay obligations that copy the rest.
  if (!gitStateRetry && holds.some(hold => gitStateSaveRest(readSystemRecovery(hold.evidence))))
    return { kind: "person_owned", reason: "retry_needed" };
  const supersededReview = input.trigger === "held_recovery" && run.status === "cancelled"
    && run.errorCode === "github_review_superseded" && !isRecoveryRun(run);
  if (refused || supersededReview) {
    if (!holds.length) return { kind: "successor_exists" };
    const rule = interruptionEligibility({ now, companyId: sql`${companyId}`, issueId: sql`${issue.id}`,
      sourceRunId: sql`${run.id}`, heldReview: supersededReview });
    const [decision] = await tx.execute<{ recent: boolean; person: boolean }>(sql`select ${rule.recent} as recent, ${rule.personAsked} as person`);
    personAsked = decision?.person === true;
    if (!personAsked && !gitStateRetry && !spentHold && decision?.recent !== true) return { kind: "person_owned", reason: "retry_needed" };
  }

  // Every wait is bounded in time: about 10 minutes from the first pending
  // check, or 15 while the exact-recovery owner shows progress (a new run
  // event, output or lease renewal since the last check). Then the fallback
  // stops waiting and continues in isolation (writes revoked, new root).
  const pendingMarker = holds.map(hold => object(hold.evidence[FRESH_CONTINUATION_CHECK_KEY]))
    .filter(check => check.kind === "exact_recovery_pending" && typeof check.firstPendingAt === "number")
    .sort((a, b) => Number(a.firstPendingAt) - Number(b.firstPendingAt))[0];
  // Saved-work recovery shows progress when its generation advances (revision
  // or attempt) or its hold is updated; the run and coordinator when they
  // emit output, renew a lease or update.
  const savedWork = holds.map(hold => readSystemRecovery(hold.evidence)).filter(recovery => recovery !== null);
  const progressAt = Math.max(run.updatedAt?.getTime() ?? 0, run.lastOutputAt?.getTime() ?? 0,
    coordinator?.updatedAt?.getTime() ?? 0, coordinator?.leaseExpiresAt?.getTime() ?? 0,
    ...holds.filter(hold => readSystemRecovery(hold.evidence)).map(hold => hold.updatedAt.getTime()));
  const savedWorkSignature = savedWork.map(recovery => `${recovery!.generationId}:${recovery!.revision}:${recovery!.attempts}:${recovery!.state}`)
    .sort().join("|");
  const sourceAgeMs = now.getTime() - run.finishedAt.getTime();
  const waitedMs = pendingMarker ? now.getTime() - Number(pendingMarker.firstPendingAt)
    : sourceAgeMs <= BACKLOG_CONTINUATION_MAX_AGE_MS ? sourceAgeMs : 0;
  const progressing = Boolean(pendingMarker && ((typeof pendingMarker.progressAt === "number" && progressAt > pendingMarker.progressAt)
    || (typeof pendingMarker.savedWorkSignature === "string" && savedWorkSignature !== pendingMarker.savedWorkSignature)));
  // Saved-work recovery that is running and advancing keeps its own 30-minute
  // budget: it may still rescue unsaved files. Anything idle gets the normal bound.
  const savedWorkAdvancing = progressing && savedWork.some(recovery => recovery!.state === "running");
  const boundedAfter = (waited: number) => savedWorkAdvancing ? waited >= FRESH_CONTINUATION_SAVED_WORK_BOUND_MS
    : waited >= FRESH_CONTINUATION_PROGRESS_BOUND_MS || (waited >= FRESH_CONTINUATION_PENDING_BOUND_MS && !progressing)
      || ((personAsked || gitStateRetry || spentHold !== undefined) && !savedWork.some(recovery => EXACT_RECOVERY_STATES.includes(recovery!.state)));
  const waitBounded = boundedAfter(waitedMs);
  const markerBounded = boundedAfter(pendingMarker ? waitedMs : 0);
  // Rechecks back off 1, 2, 3, 4 minutes, so the bound is reached on time.
  const step = Math.min(4, (typeof pendingMarker?.checks === "number" ? pendingMarker.checks : 0) + 1) * EXACT_RECOVERY_RECHECK_MS;
  let waitSkipped = false;
  // A Git-state Retry receipt counts as an elapsed bound: every covered sibling hold is settled with the fence.
  const pastBound = () => markerBounded || waitSkipped || gitStateRetry;
  const pending = (reason: string, retryAt: Date): FreshContinuationResult | null => waitBounded ? (waitSkipped = true, null)
    : !pendingMarker && sourceAgeMs > BACKLOG_CONTINUATION_MAX_AGE_MS ? { kind: "person_owned", reason: "retry_needed" }
    : { kind: "exact_recovery_pending", reason, progressAt, savedWorkSignature,
      retryAt: new Date(Math.min(retryAt.getTime(), now.getTime() + step)) };

  // (a) Something already follows this run: a newer run of the task, a linked
  // replacement, or an operator's continuation.
  const [newer] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} <> ${run.id}`, runOfTaskSql(companyId, issue.id),
    sql`not ${endedBeforeStartingWorkSql("heartbeat_runs")}`,
    // Fork: a run made later can have worked before this one, while this one waited.
    or(inArray(heartbeatRuns.status, LIVE_RUN_STATUSES), cameAfter(companyId, run.id)))).limit(1);
  // A successor the run recorded (e.g. a refused resume's fresh session) only
  // follows it while that successor can still run: one the execution gate
  // cancelled before it started never continued the task.
  const recordedSuccessorId = object(coordinator?.failureDetail).successorRunId;
  const [recordedSuccessor] = typeof recordedSuccessorId === "string" && isUuidLike(recordedSuccessorId)
    ? await tx.select({
      status: heartbeatRuns.status,
      startedAt: heartbeatRuns.startedAt,
      errorCode: heartbeatRuns.errorCode,
      runtimeMode: heartbeatRuns.runtimeMode,
      resultJson: heartbeatRuns.resultJson,
    }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, recordedSuccessorId))).limit(1)
    : [];
  const recordedSuccessorFollows = typeof recordedSuccessorId === "string" && !(recordedSuccessor
    && ((recordedSuccessor.status === "cancelled" && !recordedSuccessor.startedAt
      && recordedSuccessor.errorCode === "execution_reconciliation_required")
      || isPreDispatchResourceWait(recordedSuccessor)));
  if (newer || recordedSuccessorFollows
    || holds.some(hold => hold.evidence.executionReconciliation && ["pending", "delivered", "delegated"]
      .includes(String(hold.evidence.continuationDelivery)))) return { kind: "successor_exists" };

  // Exact recovery that is still under way keeps its chance, for a bounded
  // number of checks; each owner below also bounds itself.
  const recheck = new Date(now.getTime() + EXACT_RECOVERY_RECHECK_MS);
  const filesWait = await failedWriterFilesWait(tx, { run, now, recheck, step, waitBounded, progressAt, savedWorkSignature });
  if (filesWait) return filesWait;
  const waits: Array<FreshContinuationResult | null> = [];
  if (adapterExecutionControls.has(run.id)) waits.push(pending("execution_settling", recheck));
  if (coordinator?.leaseOwner || (coordinator?.resultId && coordinator.phase !== "committed" && !returnedHold)
    || (coordinator?.nextAttemptAt && coordinator.nextAttemptAt > now))
    waits.push(pending("native_finalizer_active",
      coordinator?.nextAttemptAt && coordinator.nextAttemptAt > now ? coordinator.nextAttemptAt : recheck));
  if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > now)
    waits.push(pending("controller_lease_live", run.controllerLeaseExpiresAt));
  // A preparation that never started provider work has its own bounded retry
  // lane (the ownership pass). It gets the first chance; the fallback follows.
  if (isInterruptedNativePreparationCandidate(run) && !holds.some(hold => hold.evidence[FRESH_CONTINUATION_CHECK_KEY]))
    waits.push(pending("interrupted_preparation_lane", recheck));
  for (const hold of holds) {
    const recovery = readSystemRecovery(hold.evidence);
    if (recovery && EXACT_RECOVERY_STATES.includes(recovery.state))
      waits.push(pending("saved_work_recovery_running",
        new Date(Math.max(recheck.getTime(), recovery.nextAttemptAt ?? 0))));
    if (!isOwnedReconciliationHold(hold, run) && isRestoreHold(hold) && blocksExecution(hold) && recovery?.state !== "complete")
      waits.push(pending("workspace_recovery_owns_restore", recheck));
    const retainedCheck = object(hold.evidence.retainedSourceFallbackCheck);
    if (recovery?.state === "exhausted" && typeof retainedCheck.nextCheckAt === "number" && retainedCheck.nextCheckAt > now.getTime())
      waits.push(pending("retained_source_fallback_pending", new Date(retainedCheck.nextCheckAt)));
  }
  const firstWait = waits.find(wait => wait !== null);
  if (firstWait) return firstWait;
  // Past the bound, a hold that workspace recovery still owns is settled too:
  // the continuation never uses that workspace (isolation below).
  // A Git-state Retry receipt also settles the run's own export hold that rested on it.
  const owned = pastBound() ? holds.filter(hold => hold === returnedHold || isOwnedReconciliationHold(hold, run)
    || (isRestoreHold(hold) && blocksExecution(hold) && !isHumanGate(hold))
    || (gitStateRetry && blocksExecution(hold) && gitStateSaveRest(readSystemRecovery(hold.evidence)) !== null)) : ownedHolds;

  const stopped = object(run.resultJson);
  const companyPause = input.trigger === "assigned_work" && input.assignedWorkClaim === true && run.runtimeMode === "native"
    && isOrdinaryCompanyPauseStop(run)
    && !hasRecordedUserStopRequest(run) && personStopOutcome(run.resultJson) === null && stopped.reassignmentStopRequested !== true
    && !(["user", "agent", "board"] as unknown[]).includes(stopped.cancelledByActorType) && !holds.some(isHumanGate);
  const preservedAfterCompanyPause = companyPause && ownedHolds.length > 0
    && holds.filter(blocksExecution).every(hold => ownedHolds.includes(hold)
      && hold.cause === "native_continuation_requires_reconciliation" && hold.status === "resolved" && hold.outcome === "blocked"
      && hold.evidence.runId === run.id && hold.evidence.continuationDelivery === "invalidated"
      && object(hold.evidence.automaticRecovery).policy === "preserve_without_replay_v1"
      && object(hold.evidence.automaticRecovery).replay === "blocked" && object(hold.evidence.automaticRecovery).runId === run.id
      && readSystemRecovery(hold.evidence)?.state === "complete");
  if (companyPause && !preservedAfterCompanyPause)
    return { kind: "person_owned", reason: await personOwnedTaskWait(tx, { companyId, issue, run }) ?? "execution_reconciliation_required" };

  // (b) Causes that are the person's.
  // A company pause whose saved work is preserved continues despite its stop code; a person's Stop never does.
  // Fork: the end of the last task that this one waited for is new work. A failure that says something about that one run
  // only doesn't keep it from starting, and until then the task waits for those tasks, not for a person. A record that is
  // still open does, unless it only tells that this run stopped, or how the saving of its files ended.
  // Fork: the note of this run's own block can stand on another run's hold: one that was still open on the task when this run fell.
  const noted = issue.status === "blocked" ? (await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
    sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,runId}' = ${run.id}`))).filter(hold => holdOwnsBlockedStatus(hold, issue, run)) : [];
  const ownsBlock = issue.status === "blocked" && (failureOwnsBlock(holds, issue, run) || noted.length > 0);
  const awaited = issue.status === "blocked" && !ownsBlock ? await awaitedTasks(tx, issue, run) : null;
  const newWork = awaited !== null && (awaited === "open" || awaited.finishedAt > run.createdAt) && isFailureOfOneRun(run.errorCode)
    && !holds.some(hold => {
      if (!["active", "escalated"].includes(hold.status)) return false;
      const saving = readSystemRecovery(hold.evidence)?.state;
      return isHumanGate(hold) || (saving ? !["complete", "exhausted"].includes(saving)
        : hold.cause !== "native_continuation_requires_reconciliation" || hold.evidence.runId !== run.id);
    });
  const personOwnedReason = sourceRunPersonOwnedReason(run, { skipFailureCode: preservedAfterCompanyPause || newWork });
  if (personOwnedReason) return { kind: "person_owned", reason: personOwnedReason };
  // A task in review waits for its reviewer.
  if (issue.status === "in_review") return { kind: "person_owned", reason: "in_review" };
  // A recorded operator reconciliation that already delivered a continuation
  // was handled above (successor_exists); any other human gate stays.
  if (holds.some(hold => blocksExecution(hold) && isHumanGate(hold) && !hold.evidence.executionReconciliation)
    || holds.some(hold => hold.ownerUserId || hold.evidence.ownerGoneAttestation || hold.evidence.explicitUserContinuation))
    return { kind: "person_owned", reason: "operator_decision_recorded" };
  const taskWait = await personOwnedTaskWait(tx, { companyId, issue, run });
  // A person's refused Git-state Retry still restores the last saved files while
  // the agent's question or an approval waits: restoring starts no turn and
  // leaves that wait for the person (R53).
  const restoreBesideWait = gitStateRetry && (taskWait === "question_pending" || taskWait === "approval_pending");
  if (taskWait && !restoreBesideWait) return { kind: "person_owned", reason: taskWait };
  // Fork: the crashed start only answered a comment on a task that another one blocks. Its answer goes on, and the block stays.
  const answersBlocked = crash !== undefined && answersBlockedTask(crash.evidence) && crashDecisionCurrent(issue, crash.evidence);
  const setupHold = run.runtimeMode === "native" && failedBeforeTurn(run) && owned.find(hold =>
    hold.cause === "native_continuation_requires_reconciliation" && hold.status === "resolved" && hold.outcome === "blocked"
    && hold.evidence.runId === run.id && object(hold.evidence.automaticRecovery).replay === "blocked");
  let verifiedWait = false;
  if (issue.status === "blocked" && !answersBlocked) {
    const readiness = (await issueService(tx).listDependencyReadiness(companyId, [issue.id], tx)).get(issue.id);
    // Fork: a message starts a run also on a task that waits for other tasks. That wait is older than the failure, and it
    // is nobody's decision against going on: it ends when those tasks are done. A later bare Block wins, even if the failure
    // is close enough in time to look like its owner.
    const waits = ownsBlock ? null : setupHold ? await awaitedTasks(tx, issue, run, true) : awaited;
    const block = setupHold && readiness?.blockerIssueIds.length ? await blockedSinceRun(tx, issue, run, true) : null;
    verifiedWait = block === "wait";
    if (block === "veto" || (!ownsBlock && waits === null)) return { kind: "person_owned", reason: "blocked_by_another_decision" };
    if (readiness?.isDependencyReady === false) return { kind: "dependency_wait" };
  }

  // Fork: a resolved no-replay hold is not permission to replay a task.
  // Re-read its input after locking the task, source and holds, even on a
  // system wake that bypassed the bounded listing.
  if (setupHold && (!setupHold.resolvedAt || issue.status === "backlog" || !await setupBeforeTurn(tx, run)))
    return { kind: "person_owned", reason: "retry_needed" };
  const newInput = setupHold ? await readSetupHoldInput(tx, setupHold) : null;
  const dependencyBlock = verifiedWait && newInput?.blockerEnded;
  if (setupHold && issue.status === "blocked" && !answersBlocked && !dependencyBlock && !ownsBlock)
    return { kind: "person_owned", reason: "blocked_by_another_decision" };
  if (setupHold && issue.status !== "blocked") {
    const readiness = await issueService(tx).listDependencyReadiness(companyId, [issue.id], tx);
    if (readiness.get(issue.id)?.isDependencyReady === false) return { kind: "dependency_wait" };
  }

  // Saved user input (a message or a Retry the person pressed) continues the
  // task through normal admission once nothing blocks it; a second, automatic
  // continuation would run after it.
  // Fork: recheck and lock the independent head's receipt under the task lock.
  // Losing that receipt never grants a replay of the superseded review.
  const review = supersededReview ? await lockHeldReview(tx, input, input.heldReview) : null;
  if (supersededReview && !review && (!personAsked || input.heldReview !== undefined)) return { kind: "person_owned", reason: "retry_needed" };
  const savedWakes = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload,
    agentId: agentWakeupRequests.agentId, requestedAt: agentWakeupRequests.requestedAt,
    personOwn: sql<boolean>`${personOwnWake()}` }).from(agentWakeupRequests).where(and(
      waitingPersonReceipt(companyId, issue.id), review ? eq(agentWakeupRequests.id, review.id) : undefined))
    // Read past receipts whose input was already delivered: those are skipped below, not counted against a limit.
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id)).limit(50);
  // Saved input continues the task only while it still holds something the
  // agent has not received: a message the cut-off run already took into its
  // turn is settled as delivered when promoted, and then nothing would run.
  let savedInput: { id: string } | undefined;
  // A person's own message, answer or Retry, not a receipt the system saved for them.
  let personInput = false;
  // Only the failure's versioned receipt can excuse a Block after the message.
  // Legacy proximity to the failure also matches a person pressing Block.
  const failureBlock = ownsBlock && [...holds, ...noted].some(hold =>
    [hold.evidence.nativeFailureBlock, hold.evidence.nativeBootstrapFailureBlock].some(block =>
      object(block).runId === run.id && object(block).statusVersion === issue.statusVersion));
  let newPersonInput = false;
  for (const wake of savedWakes) {
    const commentIds = queuedCommentIdsFromWakePayload(wake.payload);
    if (refused && !commentIds.length && object(wake.payload).taskRetry) continue;
    // A Git-state Retry restores the last saved files and starts no turn by itself:
    // only a person's undelivered message is input for a new turn (R53).
    if (gitStateRetry && !commentIds.length) continue;
    const undelivered = commentIds.length ? await undeliveredLegacyUserCommentIds(tx, companyId, issue.id, run.agentId, commentIds) : [];
    if (!commentIds.length || undelivered.length) {
      savedInput ??= wake;
      // Fork: the oldest undelivered message owns the queue, but a later one
      // may be the first new request since setup started.
      if (newInput && wake.personOwn) {
        const afterBlock = (at: Date) => failureBlock || !issue.blockedTransitionAt || at > issue.blockedTransitionAt;
        newPersonInput ||= newInput.messages.some(message => message.wakeId === wake.id && message.actor === "user"
          && undelivered.includes(message.id) && afterBlock(message.createdAt))
          || newInput.answers.some(answer => answer.wakeId === wake.id && answer.at && afterBlock(answer.at));
      }
      personInput ||= newPersonInput || (wake.personOwn === true && (undelivered.length > 0 || Boolean(object(wake.payload).taskRetry)));
    }
  }
  if (spentHold && !personAsked && !savedWakes.some(wake => wake.personOwn === true && object(wake.payload).taskRetry)
    && !(await undeliveredPersonCommentIds(tx, companyId, issue.id, run.agentId,
      savedWakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))).length) return { kind: "person_owned", reason: "retry_needed" };

  // A Pi provider crash the system holds continues only in its own saved session: decided here, under the task lock and
  // before the delivery, so every carrier gets the same answer.
  const providerCrash = crash && owned.includes(crash);
  if (run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE && !providerCrash && !newWork)
    return { kind: "person_owned", reason: run.errorCode };
  if (crash && run.errorCode !== crash.cause) return { kind: "person_owned", reason: PROVIDER_CRASH_BOARD_REASONS[0] };
  // Fork: a person's message that waits is no reason to give the conversation up. It goes with the start that is recorded here.
  if (providerCrash) savedInput = undefined;
  // Fork: a person's Stop reached the run while it fell. It ended as failed, but the Stop is not undone.
  // While a press can still turn out to have missed, the start waits for that, and nothing is ended for good.
  if (providerCrash) {
    const { stoppedAt, stopUndecided } = await import("./native-runtime/crash-start-stop.fork.js");
    if (await stoppedAt(run) !== null) return stopUndecided(run.resultJson) && pending("person_stop_undecided", recheck)
      || { kind: "person_owned", reason: "stopped_on_request" };
  }
  if (providerCrash) {
    const keep = await retrySessionDecision(tx, { companyId, issueId: issue.id, agentId: run.agentId,
      adapterType: "paperclip_runner", sourceRunId: run.id });
    if (keep === "awaiting_publication") {
      const wait = pending("task_session_publication", recheck);
      if (wait) return wait;
    }
    if (keep !== true) return { kind: "person_owned", reason: PROVIDER_CRASH_BOARD_REASONS[0] };
  }

  if (setupHold && newInput) {
    const retry = savedWakes.some(wake => wake.personOwn && wake.agentId === run.agentId
      && wake.requestedAt > setupHold.resolvedAt! && object(wake.payload?.taskRetry).sourceRunId === run.id);
    // A legacy failure receipt can match by time alone. A later Block is
    // never released on that basis by a sweep, dependency edge or agent.
    if (issue.status === "blocked" && !dependencyBlock && !newPersonInput && !retry
        && (!issue.blockedTransitionAt || issue.blockedTransitionAt >= setupHold.resolvedAt!))
      return { kind: "person_owned", reason: "blocked_by_another_decision" };
    // With only agent messages, the settled-hold drain owns the first saved
    // wake. Do not race it with a second automatic recovery wake.
    const agent = newInput.messages.find(m => m.actor === "agent");
    if (agent) savedInput ??= { id: agent.wakeId };
    if (!newPersonInput && !retry && !newInput.blockerEnded && !agent)
      return { kind: "person_owned", reason: "retry_needed" };
  }

  // (c) Hard consecutive non-progressing cap across hours and cadences.
  const consecutive = await consecutiveFreshContinuationCount(tx, companyId, issue.id, FRESH_CONTINUATION_MAX_CONSECUTIVE, now);
  if (consecutive >= FRESH_CONTINUATION_MAX_CONSECUTIVE) {
    logger.warn(
      { runId: run.id, issueId: issue.id, consecutive, limit: FRESH_CONTINUATION_MAX_CONSECUTIVE },
      "Fresh continuation stopped: consecutive non-progressing continuation cap reached",
    );
    return { kind: "person_owned", reason: FRESH_CONTINUATION_LIMIT_REACHED_REASON };
  }

  // Only a person's saved wake can bypass the hourly cap, and only for this turn.
  // Count every continuation when deciding whether the next system run is due.
  let delivery: "recorded" | "caller_owns" | "saved_input" | "restore_only" = input.delivery === "caller_owns" ? "caller_owns"
    : restoreBesideWait ? "restore_only" : savedInput ? "saved_input" : gitStateRetry ? "restore_only" : "recorded";
  if (review && delivery !== "saved_input") return { kind: "not_applicable", reason: "review_already_delivered" };
  // Fork: no third start in the same run and no automatic replacement.
  // Revalidate the completed stop, undelivered attach and current writer
  // before changing the workspace epoch or recording the continuation.
  const signIn = run.errorCode === "runner_ingress_startup_failed" && coordinator?.failureDetail?.piSignInWait;
  const signInWriter = signIn && owned.some(systemSignInWait)
    ? await preTurnRetrySession(tx, { companyId, issueId: issue.id, agentId: run.agentId, runId: run.id }, true) : null;
  if (signIn && !signInWriter) return pending("sign_in_stop_pending", recheck)
    ?? { kind: "person_owned", reason: "execution_reconciliation_required" };
  // Fork: an earlier failed upload may now be a refused controller
  // recovery. Use the first attempt's timing, never as permission to retry.
  const transfer = coordinator?.failureDetail?.transferRetryAfterMs;
  const personDelivery = personInput && delivery === "saved_input";
  if (signIn || ((typeof transfer === "number" || failedAtRunnerStageUpload(run))
    && await readProviderAttemptOutcome(tx, { companyId, runId: run.id, sinceSeq: 0 }) === "provider_not_started")) {
    // Fork: a waiting person owes the provider's delay, not our spread.
    const requested = typeof transfer === "number" && Number.isInteger(transfer) && transfer >= 0 && transfer <= 600_000 ? transfer : 0;
    const retryAt = personDelivery ? new Date(run.finishedAt.getTime() + requested)
      : transferRetryAt({ failedAt: run.finishedAt, runId: run.id, attempt: consecutive + 1, retryAfterMs: requested });
    if (retryAt > now) return { kind: "backoff", retryAt };
  }
  const attempts = await sharedContinuationAttempts(tx, companyId, issue.id, now);
  const hourlyBackoff = attempts.length >= FRESH_CONTINUATIONS_PER_HOUR
    ? { kind: "backoff" as const, retryAt: new Date(attempts[0]!.getTime() + FRESH_CONTINUATION_WINDOW_MS) } : null;
  if (hourlyBackoff && !personDelivery) return hourlyBackoff;

  // (d) Continue: fence the old workspace epoch, settle every hold of the run,
  // release the Blocked status this failure owns, and record one continuation.
  const remoteReference = remoteWorkspaceRunReferenceSchema.safeParse(object(run.runnerProfileJson).remoteWorkspace);
  const remoteSource = remoteReference.success;
  const writer = remoteSource ? null : await localWriterState(tx, run);
  // A local process still running on this host is executing: its own owner
  // (the reaper or a Stop) settles it first, then the fallback continues.
  const aliveWait = writer === "alive" ? pending("previous_process_running", new Date(now.getTime() + step)) : null;
  if (aliveWait) return aliveWait;
  const unconfirmed = object(coordinator?.failureDetail).unconfirmedActions;
  const unverified = [...new Set([...await unverifiedActions(tx, run),
    ...(Array.isArray(unconfirmed) ? unconfirmed.filter((name): name is string => typeof name === "string") : [])])].slice(0, 20);
  if (preservedAfterCompanyPause && unverified.length) return { kind: "person_owned", reason: "execution_reconciliation_required" };
  // Fork: an accepted opening is not saved input. Only a verified, stopped
  // writer can keep it. Once the bounded wait ends use ordinary isolation,
  // not a fabricated stop or a replay of the interrupted turn.
  const lostTransport = run.errorCode === "native_provider_terminal_failed" && run.driverKind === "pi_rpc"
    && coordinator?.failureDetail?.originalFailureCode === "notification_transport_failed"
    && /\brunner_process_termination_unconfirmed\b/.test(run.error ?? "") && run.resultJson?.firstTurnDispatchCommitted === true;
  const acceptedPin = lostTransport && !unverified.length && delivery === "recorded" && !savedInput && !providerCrash &&
    await retrySessionDecision(tx, { companyId, issueId: issue.id, agentId: run.agentId,
      adapterType: "paperclip_runner", sourceRunId: run.id }) === true
    ? await pinKeptRestart(tx, run, run.runnerProfileJson?.sessionCheckpoint, false) : undefined;
  const releaseDeadline = run.finishedAt.getTime() + FRESH_CONTINUATION_PENDING_BOUND_MS;
  if (lostTransport && !acceptedPin) {
    if (now.getTime() < releaseDeadline) return { kind: "exact_recovery_pending", reason: "transport_release_pending",
      progressAt, savedWorkSignature, retryAt: new Date(Math.min(recheck.getTime(), releaseDeadline)) };
    waitSkipped = true;
  }
  // Decide before releasing or fencing the workspace: a pending stop must leave the whole decision open.
  const stage = failedAtRunnerStageUpload(run);
  const handover = run.errorCode === NATIVE_WARM_OWNER_HANDOVER_TIMEOUT;
  const lostRetry = !providerCrash && await lostRetryOnly(tx, run);
  // Fork: leave the stopped box retained after a second unanswered opening.
  const spent = signIn === "await_remote_stop" && signInWriter && await repeatedSignInMiss(tx,
    { companyId, issueId: issue.id, agentId: run.agentId, runId: run.id }, signInWriter);
  // A copy the new box is not authorized to restore cannot satisfy an exact resume.
  const refusedBackup = runRefusedBackup(run) || await conversationFilesGivenUp(tx, run);
  const candidate = providerCrash || stage || handover || lostRetry || spent ? null : signInWriter ?? await preTurnSessionDecision(tx,
    { companyId, issueId: issue.id, agentId: run.agentId, runId: run.id });
  const stopPending = candidate !== null && "stopPending" in candidate;
  if (stopPending && !refusedBackup) {
    // A file recovery can reopen a stopped box. Its in-flight cleanup runs on the physical clock,
    // not the sweep's scheduling horizon. Neither a new attempt nor a recheck extends the deadline.
    const checkedAt = candidate.cleanupInFlight ? Date.now() : now.getTime();
    if (checkedAt < releaseDeadline) return { kind: "exact_recovery_pending", reason: "pre_turn_release_pending",
      progressAt, savedWorkSignature, retryAt: new Date(Math.min(checkedAt + EXECUTION_RECONCILIATION_INTERVAL_MS, releaseDeadline)) };
    waitSkipped = true;
  }
  const opening = stopPending ? null : candidate;
  const freshOnly = refusedBackup || stopPending;
  const workspaceProviderFailure = readWorkspaceProviderFailure(run.resultJson);
  const workspaceBindingInvalidated = workspaceProviderFailure?.retryable === false
    && workspaceProviderFailure.reason === "binding_mismatch";
  if (input.savedInputOnly && (delivery !== "saved_input"
    || (!remoteSource && !(writer === "ended" && !pastBound() && !refused && !workspaceBindingInvalidated)))) {
    return { kind: "not_applicable", reason: "controller_continues" };
  }
  // Fork: an undelivered attach left the saved workspace untouched. Settle the
  // exact stopped lease under the writer lock before fencing an unverified epoch.
  const retired = !stopPending && !review && !workspaceBindingInvalidated && remoteReference.success && remoteReference.data.state === "prepared" &&
    (run.errorCode === "native_continuation_requires_reconciliation" || !!signInWriter ||
      (run.errorCode === "native_session_interrupted" && run.contextSnapshot?.preTurnRetrySession != null)) && !unverified.length &&
    await tx.transaction(async savepoint => (await import("./remote-workspace-unchanged-release.js")).releaseUnchangedRemoteWorkspaceWriterById(
      savepoint, { companyId, runId: run.id, workspaceId: remoteReference.data.workspaceId, retiredAttachmentOnly: true }));
  const canKeepWriter = retired || (writer === "ended" && !pastBound() && !refused && !workspaceBindingInvalidated);
  const fenced = retired ? null : remoteSource ? await fenceSourceWorkspace(tx, run)
    : canKeepWriter ? null : await fenceUnpublishedReplacement(tx, run, issue);
  if (review && !fenced) return { kind: "not_applicable", reason: "review_workspace_not_fenced" };
  // Never claim a stop that was not proven: record what isolates the successor.
  // Only a workspace binding mismatch forces a fresh isolated workspace; other
  // non-retryable operator/provider errors (e.g. credential_unavailable,
  // unsupported_operation) preserve the usable task workspace.
  const isolation: FreshContinuationIsolation = !retired && (fenced || remoteSource) ? "remote_epoch"
    : canKeepWriter ? "writer_ended" : "fresh_isolated_workspace";
  if (isolation === "fresh_isolated_workspace") {
    // Even a commentless Retry can pick up another person's message while
    // pending or queued. The isolated run inherits the previous run's identity.
    if (hourlyBackoff) return hourlyBackoff;
    if (delivery === "saved_input") delivery = "recorded";
  }
  // No turn to replay: even a continuation on a different machine can keep the task's session.
  // A crash proven above keeps its session too: freshContinuation.session 'kept' for every carrier.
  // Fork: the upload and no-input restart policies have their own checkpoint pins.
  const untouched = lostRetry || (!providerCrash && (stage || handover) && run.runtimeMode === "native" && run.contextSnapshot?.forceFreshSession !== true
    && await readProviderAttemptOutcome(tx, { companyId, runId: run.id, sinceSeq: 0 }) === "provider_not_started");
  const preTurnWriter = freshOnly ? null : opening;
  const restart = !freshOnly && !providerCrash && !untouched && !preTurnWriter && delivery === "recorded" && !savedWakes.length && await restartCanKeepSession(tx, run);
  const keepAtSettlement = !freshOnly && (providerCrash || untouched || preTurnWriter !== null || restart || !!acceptedPin);
  const created = await createdObjects(tx, run);
  const note = freshContinuationNote({ runId: run.id, unverified, created,
    workspace: fenced?.fromRecipe ? "initial_recipe" : isolation === "writer_ended" ? "kept" : "restored_last_save" });
  const decision: ExecutionReconciliation & { providerStopProof: "writer_ended" | "isolated" } = { runId: run.id, providerStopped: true,
    // Only a proven end is a stop. `isolated` means exactly: the old run's agent
    // token is refused for writes, and the continuation runs in a new workspace
    // root (a fenced remote epoch or a new local workspace). Nothing more.
    providerStopProof: isolation === "writer_ended" ? "writer_ended" : "isolated",
    actionOutcome: "mixed", outcomeEvidence: note,
    workspaceRepairEvidence: fenced
      ? `Paperclip abandoned unverified workspace epoch ${fenced.abandonedEpoch} of run ${run.id}; the continuation restores `
        + `${fenced.snapshotId ? `committed snapshot ${fenced.snapshotId}` : fenced.fromRecipe ? "the pinned initial commits" : "the workspace source"} into a new root.`
      : isolation === "fresh_isolated_workspace"
        ? workspaceBindingInvalidated
          ? `The previous workspace of run ${run.id} could not be reused (${workspaceProviderFailure.reason}), so the continuation starts in a new isolated workspace.`
          : `The previous writer of run ${run.id} is not proven stopped, so the continuation starts in a new isolated workspace; no unverified files are applied.`
        : `The continuation of run ${run.id} starts from the task's last saved workspace; no unverified files are applied.` };
  // Fork: release wakes the entire task. Retire only the other locked automatic
  // review receipts from this pull request; never fold their input into the chosen review.
  if (review) await separateReviewComments(tx, { companyId, issueId: issue.id, agentId: run.agentId }, review, now);
  if (review && review.siblings.length > 1) {
    await tx.update(agentWakeupRequests).set({ status: "skipped", error: "github_review_superseded", finishedAt: now, updatedAt: now })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
        inArray(agentWakeupRequests.id, review.siblings.filter(id => id !== review.id)),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)));
  }
  // Fork: keep the supersession fence. Record the exact writer and session
  // on the decision that can let its own successor read the checkpoint.
  // Fork: verify the exact answer or confirmation against its durable
  // deferred receipt. Only the original person can keep this thread.
  // Without a proved writer (its box is still stopping) the thread is new, but the answer still resumes work in progress.
  const [answer] = delivery === "saved_input" && savedInput
    ? await tx.select({ id: agentWakeupRequests.id, person: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests)
      .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.companyId, companyId),
        eq(issueThreadInteractions.issueId, issue.id), inArray(issueThreadInteractions.status, ["answered", "accepted", "rejected"]),
        matchesSavedAnswer()))
      .where(and(waitingPersonReceipt(companyId, issue.id), eq(agentWakeupRequests.id, savedInput.id),
        eq(agentWakeupRequests.agentId, run.agentId), isNull(agentWakeupRequests.runId))) : [];
  const otherAnswer = answer && answer.person !== run.responsibleUserId;
  const savedWake = delivery === "saved_input" ? await markSavedInputContinuation(tx, { companyId, issueId: issue.id,
    agentId: run.agentId, sourceRunId: run.id, sessionKept: keepAtSettlement && !otherAnswer, reviewWakeId: review?.id,
    answerWakeId: answer?.id, refusedBackup, messages: newInput?.messages }) : undefined;
  const originalPin = acceptedPin ?? (restart || (stage && untouched && (delivery === "recorded" || savedWake))
    ? await pinKeptRestart(tx, run, run.runnerProfileJson?.sessionCheckpoint, stage && untouched, savedWake) : undefined);
  // Fork: this task settled before the new worker. No older keep decision
  // exists for an intervening loss, so require the same proof as a Retry.
  const held = !freshOnly && !spent && !originalPin && !preTurnWriter && input.trigger === "held_recovery" && delivery === "recorded" && !providerCrash &&
    !savedWakes.length && holds.some(hold => hold.status === "resolved" && hold.outcome === "blocked" &&
      hold.evidence.runId === run.id && readSystemRecovery(hold.evidence)?.state === "complete")
    ? await (await import("./native-runtime/person-retry-checkpoint.fork.js")).untouchedWriter(tx, {
      companyId, agentId: run.agentId, issueId: issue.id, sourceId: run.id, held: true,
    }) : undefined;
  const keptCheckpoint = held ? { ...held, stage: true, held: true } : originalPin;
  const sessionKept = (keepAtSettlement || Boolean(held)) && !otherAnswer;
  // Fork: a verified answer resumes work in progress; dispatch would cancel it
  // on todo. Record the actual release under the lock, including the version
  // written by the trigger. A later board decision can still stop delivery.
  const released = delivery !== "restore_only" && issue.status === "blocked" && !answersBlocked
    ? (await tx.update(issues).set({ status: answer ? "in_progress" : "todo", unblockDescriptor: null, blockedTransitionAt: null,
        blockedOwnerNotifiedAt: null, updatedAt: now }).where(and(eq(issues.companyId, companyId), eq(issues.id, issue.id)))
        .returning({ status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId }))[0]!
    : issue;
  const freshContinuation = { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: run.id, trigger: input.trigger,
    ...(refusedBackup ? { refusedBackup: true } : {}),
    ...(delivery === "recorded" && !providerCrash ? { releasedDecision: {
      status: released.status, statusVersion: released.statusVersion, lastStatusDecisionId: released.lastStatusDecisionId,
    } } : {}),
    ...(keptCheckpoint ? { keptCheckpoint } : {}),
    // No pin is also a decision: only the restart rules may select a writer.
    ...(stage && untouched && !keptCheckpoint ? { restartStageUpload: true } : {}),
    // Fork: interrupted setup can keep the prior writer without a checkpoint
    // of its own. Distinguish that decision from the existing lease-only keep.
    ...(restart ? { restartWithoutSavedInput: true } : {}),
    ...(newWork ? { awaitedTasksDone: true } : {}),
    failureCode: run.errorCode ?? null, delivery, ...(delivery === "saved_input" && personInput ? { personInput: true } : {}),
    ...(sessionKept ? { session: FRESH_CONTINUATION_SESSION_KEPT } : {}),
    ...(preTurnWriter && !otherAnswer ? { preTurnWriter } : {}),
    ...(answer ? { resumesAnswer: true } : {}),
    recordedAt: now.toISOString(), isolation,
    stopProof: isolation === "writer_ended" ? "writer_ended" : fenced ? "unproven_epoch_abandoned" : "unproven_isolated",
    unverifiedActions: unverified, createdObjects: created, ...(fenced ? { workspace: fenced } : {}) };
  const reconciliation = { ...decision, actorId: FRESH_CONTINUATION_ACTOR, recordedAt: now.toISOString() };
  // Who, what, why and when. A fresh run is not a replay: the interrupted turn
  // is not re-sent, no tool call or write is re-executed, and any governed
  // action the new run wants goes through its approval gate again.
  const settlement = { schema: FRESH_CONTINUATION_SCHEMA, actorType: "system", actorId: FRESH_CONTINUATION_ACTOR,
    decision: "continue_in_fresh_run", replay: "none", sourceRunId: run.id, failureCode: run.errorCode ?? null,
    reason: "exact_resumption_unavailable", isolation, unverifiedActions: unverified, recordedAt: now.toISOString(),
    ...(owned.some(isRestoreHold) ? { heldFiles: "kept_not_applied" } : {}),
    ...(refused ? { refusedAtDispatchRunId: refused.id, requestedBy: personAsked ? "person_retry" : "system" } : {}) };
  if ((refused && delivery === "recorded") || delivery === "restore_only") {
    await tx.update(agentWakeupRequests).set({ status: "coalesced", finishedAt: now, updatedAt: now,
      payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify({ coalescedIntoFreshContinuationOf: run.id })}::jsonb` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user"), isNull(agentWakeupRequests.runId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`));
  }
  const ownerHold = crash ?? owned.find(hold => issue.status === "blocked" && holdOwnsBlockedStatus(hold, issue, run)) ?? owned.at(-1);

  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionReplacement);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
  await notifyStatusCardIssueChange(tx, companyId);
  await notifyRoutineExecutionStatus(tx, issue.id, companyId);
  if (delivery === "saved_input") {
    // The recovery hold these saved wakes waited on is settled here. The wait
    // stays as it was; it is marked due now, so the person's input resumes at
    // once instead of after the saved-wake spacing (one pass: a later refusal
    // updates the wake and the spacing applies again).
    await tx.update(agentWakeupRequests).set({ updatedAt: now, payload: sql`jsonb_set(${agentWakeupRequests.payload},
      '{executionWait,expediteAt}', to_jsonb(${now.getTime()}::bigint))` })
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        personOwnWake(), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
        sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`));
    await notifyDeferredWakesForIssue(tx, { companyId, issueId: issue.id });
  }

  let primaryId: string;
  const continuationDelivery = delivery === "recorded" ? "pending" : "not_requested";
  if (ownerHold) {
    primaryId = ownerHold.id;
    // After a restore without a turn, one hold stays active as the person's wait:
    // no Retry, sweep or backlog starts a turn until the person's message (R53).
    const personWait = delivery === "restore_only"
      ? owned.find(hold => gitStateSaveRest(readSystemRecovery(hold.evidence)) !== null) ?? ownerHold : null;
    for (const hold of owned) {
      const primary = hold.id === ownerHold.id;
      if (hold.id === personWait?.id) {
        const { automaticRecovery, [FRESH_CONTINUATION_CHECK_KEY]: _check, ...evidence } = hold.evidence;
        await tx.update(issueRecoveryActions).set({ status: "active", outcome: null, resolvedAt: null, updatedAt: now,
          ownerType: "board", ownerAgentId: null, ownerUserId: null, wakePolicy: null, monitorPolicy: null,
          returnOwnerAgentId: run.agentId, nextAction: GIT_STATE_RESTORED_TEXT, resolutionNote: null,
          evidence: { ...evidence, executionReconciliation: reconciliation, freshContinuationSettlement: settlement,
            ...(automaticRecovery !== undefined ? { automaticRecoveryHistory: automaticRecovery } : {}),
            [GIT_STATE_RESTORED_KEY]: { sourceRunId: run.id, restoredAt: now.toISOString() },
            ...(primary ? { freshContinuation, continuationDelivery }
              : { continuationDelivery: "coalesced", coalescedIntoRecoveryActionId: ownerHold.id }) },
        }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
        continue;
      }
      // The earlier no-replay decision stays on the hold as history, and the
      // fallback is recorded beside it as its own attributed system decision.
      const { automaticRecovery, [FRESH_CONTINUATION_CHECK_KEY]: _check, ...evidence } = hold.evidence;
      await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: hold.resolvedAt ?? now,
        updatedAt: now, ownerType: "system", ownerAgentId: null, ownerUserId: null, wakePolicy: null, monitorPolicy: null,
        returnOwnerAgentId: primary ? run.agentId : hold.returnOwnerAgentId,
        nextAction: delivery === "restore_only" ? GIT_STATE_RESTORED_TEXT : USER_TEXT,
        resolutionNote: "continued_fresh_from_last_saved",
        evidence: { ...evidence, executionReconciliation: reconciliation, freshContinuationSettlement: settlement,
          ...(automaticRecovery !== undefined ? { automaticRecoveryHistory: automaticRecovery } : {}),
          ...(primary ? { freshContinuation, continuationDelivery }
            : { continuationDelivery: "coalesced", coalescedIntoRecoveryActionId: ownerHold.id }) },
      }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
    }
  } else {
    const [created] = await tx.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issue.id,
      kind: "active_run_watchdog", status: "resolved", outcome: "restored", ownerType: "system",
      returnOwnerAgentId: run.agentId, cause: FRESH_CONTINUATION_CAUSE, fingerprint: `fresh-continuation:${run.id}`,
      nextAction: USER_TEXT, resolutionNote: "continued_fresh_from_last_saved", resolvedAt: now, attemptCount: 1,
      evidence: { runId: run.id, originalFailureCode: run.errorCode ?? null, executionReconciliation: reconciliation,
        freshContinuationSettlement: settlement, freshContinuation, continuationDelivery } }).returning({ id: issueRecoveryActions.id });
    primaryId = created!.id;
  }
  // Fork: only the successfully released, unchanged writer can return its
  // stopped box. Do not promote a fenced, replaced or unrecovered source.
  if (!spent && !otherAnswer && signInWriter && retired && retired.authority.location && retired.authority.snapshotId) {
    const { settleRecoveredWorkspaceRestoreHolds } = await import("./workspace-restore-hold-settlement.js");
    await settleRecoveredWorkspaceRestoreHolds(tx, { companyId, issueId: issue.id, runId: run.id, actionId: primaryId },
      { ...retired.authority.location, snapshotId: retired.authority.snapshotId });
  }
  // Fork: the last stop can have been confirmed a moment ago, by a recovery that this decision ends before it completes.
  const { settleRestoreHoldsAfterLateStop } = await import("./workspace-restore-hold-settlement.js");
  await settleRestoreHoldsAfterLateStop(tx, { companyId, runId: run.id });
  const settleCoordinator = Boolean(
    coordinator && !coordinator.resultId && !["committed", "terminal_failure"].includes(coordinator.phase),
  );
  // The replaced run loses its write authority: its agent may still be alive
  // in an unreachable sandbox, and only the continuation may act on the task.
  await tx.update(heartbeatRuns).set({
    // Fork: pin both release paths to the same receipt checked under the lock.
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ [FRESH_CONTINUATION_SUPERSEDED_KEY]: now.toISOString(),
      ...(review ? { supersedingReviewWakeId: review.id } : {}) })}::jsonb`,
    ...(settleCoordinator ? { nativePhase: "terminal_failure", nativePhaseUpdatedAt: now, executionControlDeadlineAt: null } : {}),
  }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));
  // The source is never replayed or replaced exactly after this decision.
  // Close any non-terminal resultless coordinator so monitors/sweeps never block on it.
  if (coordinator) {
    await tx.update(nativeRunFinalizations).set({
      ...(settleCoordinator ? { phase: "terminal_failure", recoveryState: "blocked", leaseOwner: null, leaseExpiresAt: null,
        nextAttemptAt: null, controlDeadlineAt: null, failureCode: coordinator.failureCode ?? run.errorCode ?? FRESH_CONTINUATION_CAUSE } : {}),
      failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ replacementDenied: "fresh_continuation" })}::jsonb`,
      updatedAt: now,
    }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, run.id)));
  }
  // The isolation is a property of the task's next run, whatever path starts
  // it (a system continuation, saved input, a person's Retry, a sweep wake):
  // the task no longer points at the directory the old writer may still use,
  // so every next run prepares a new workspace. The old one is left in place.
  if (isolation === "fresh_isolated_workspace" && issue.executionWorkspaceId) {
    await tx.update(issues).set({ executionWorkspaceId: null, workspaceBindingRevision: sql`${issues.workspaceBindingRevision} + 1`,
      updatedAt: now }).where(and(eq(issues.companyId, companyId), eq(issues.id, issue.id)));
  }
  if (delivery === "restore_only") {
    // The task waits for the person's next message in the restored workspace; it stays
    // Blocked so no sweep starts a turn that would repeat the refused run's actions.
    await issueService(tx).addComment(issue.id, GIT_STATE_RESTORED_TEXT, {}, { authorType: "system",
      presentation: systemNoticePresentation({ tone: "info", title: "Last saved files restored" }) });
  } else if (issue.status === "blocked" && !answersBlocked) {
    await logActivity(tx, { companyId, actorType: "system", actorId: FRESH_CONTINUATION_ACTOR, action: "issue.updated",
      entityType: "issue", entityId: issue.id, agentId: run.agentId, runId: run.id,
      details: { status: released.status, previousStatus: "blocked", reason: "fresh_continuation", recoveryActionId: primaryId,
        _previous: { status: "blocked" } } });
  }
  if (stopPending && !refusedBackup) await issueService(tx).addComment(issue.id,
    "We couldn't confirm that the previous computer stopped, so the task will continue in a new conversation. Earlier messages are still available.",
    {}, { authorType: "system", presentation: systemNoticePresentation({ tone: "info", title: "New conversation" }) });
  // Fork: the person reads what the agent's opening says: the answer's files are not here.
  const missing = spentHold && fenced ? readSystemRecovery(spentHold.evidence)?.failure : null;
  if (missing) await issueService(tx).addComment(issue.id, unrecoverableSavedFilesNotice(missing), {}, { authorType: "system",
    presentation: { ...systemNoticePresentation({ tone: "warning", title: "Some files were not recovered" }), detailsDefaultOpen: true } });
  await logActivity(tx, { companyId, actorType: "system", actorId: FRESH_CONTINUATION_ACTOR,
    action: "issue.continued_from_saved_work", entityType: "issue", entityId: issue.id, agentId: run.agentId, runId: run.id,
    details: { recoveryActionId: primaryId, sourceRunId: run.id, failureCode: run.errorCode ?? null, trigger: input.trigger,
      delivery, workspaceEpochAbandoned: Boolean(fenced), unverifiedActionCount: unverified.length } });
  logger.info({ runId: run.id, issueId: issue.id, failureCode: run.errorCode, trigger: input.trigger, delivery },
    "Unfinished run continues in a fresh run from saved work");
  return { kind: "continued", recoveryActionId: primaryId, delivery, isolation };
}

/** Fork: the files hold of a stopped run is written already closed as `blocked`, and its receipt still refuses every later
 * run. Its own write sets the receipt and the close at one time; a hold that anybody ended later has another time. */
function isFilesHoldClosedByTheSystem(hold: typeof issueRecoveryActions.$inferSelect, runId: string): boolean {
  const kept = object(hold.evidence.automaticRecovery);
  return hold.status === "resolved" && hold.outcome === "blocked" && hold.fingerprint === `native-workspace:${runId}`
    && kept.policy === "preserve_without_replay_v1" && kept.replay === "blocked" && kept.runId === runId
    && typeof kept.recordedAt === "string" && hold.resolvedAt?.getTime() === Date.parse(kept.recordedAt);
}

/** Fork: a stop can be proven long after the save of the run's files was given up. The cleanup that proves it looks at that
 * hold once more. Every condition is checked again under the task's lock. */
export async function settleStoppedFilesHold(db: Db, scope: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
    eq(issueRecoveryActions.fingerprint, `native-workspace:${scope.runId}`), eq(issueRecoveryActions.status, "resolved"),
    eq(issueRecoveryActions.outcome, "blocked"),
    // Asked first: most stopped runs have no save that was given up, and need no lock on their task here.
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'`)).limit(1);
  return hold ? settleHoldIntoAbandonedEpochContinuation(db, { ...scope, actionId: hold.id }) : false;
}

export async function settleHoldIntoAbandonedEpochContinuation(db: Db, input: {
  companyId: string; issueId: string; runId: string; actionId: string; now?: Date;
}): Promise<boolean> {
  const now = input.now ?? new Date();
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.id, input.runId)));
    if (!issue || !run) return false;
    const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.id, input.actionId))).for("update");
    const closed = Boolean(hold && isFilesHoldClosedByTheSystem(hold, run.id));
    if (!hold || !(closed || ["active", "escalated"].includes(hold.status)) || isHumanGate(hold) || hold.evidence.runId !== run.id
      || hold.evidence.workspaceRestoreFailure === "restore_unsafe_archive"
      || readSystemRecovery(hold.evidence)?.state !== "exhausted") return false;
    // Fork: nothing may start beside a Runner that can still write. Without the stop's proof this hold stays as it is.
    if (closed && !(await finalizationEnded(tx, run) && await stoppedExecutionProven(tx, run))) return false;
    const [prior] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, issue.id), sql`${issueRecoveryActions.id} <> ${hold.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${run.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}' = 'remote_epoch'`,
      inArray(sql<string>`${issueRecoveryActions.evidence}->>'continuationDelivery'`, ["pending", "delivered", "delegated", "not_requested"])))
      .orderBy(desc(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`)).limit(1).for("update");
    if (!prior || !await isAbandonedPreparedRemoteWorkspace(tx, run)) return false;
    await settleLateHolds(tx, { companyId: input.companyId, issue, run, prior, holds: [hold], now });
    logger.info({ runId: run.id, issueId: issue.id, recoveryActionId: hold.id, continuationId: prior.id },
      "Workspace recovery hold settled into the continuation that already moved the task to a new workspace epoch");
    return true;
  });
}

/** Only for a newly inserted system reconciliation watchdog, with its task locked
 * before insertion. A different hold on the same failed run is not its twin. */
export async function settleLateWatchdogTwin(tx: Db, issue: typeof issues.$inferSelect, hold: typeof issueRecoveryActions.$inferSelect) {
  const { companyId } = issue;
  const runId = hold.evidence.runId;
  if (hold.companyId !== companyId || hold.sourceIssueId !== issue.id || hold.ownerType !== "system"
      || typeof runId !== "string" || !hold.returnOwnerAgentId || hold.returnOwnerAgentId !== issue.assigneeAgentId
      || issue.assigneeUserId || ["done", "cancelled"].includes(issue.status) || hold.ownerAgentId || hold.recoveryIssueId
      || isRestoreHold(hold) || hold.evidence.systemRecovery || hold.evidence.automaticRecovery) return null;

  // Lock the primary too: delivery must either be visible here or update the
  // coalesced row after this transaction commits.
  const [match] = await tx.select({ prior: issueRecoveryActions, run: {
    id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, finishedAt: heartbeatRuns.finishedAt, error: heartbeatRuns.error,
  } }).from(issueRecoveryActions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeIssueId, issue.id),
    eq(heartbeatRuns.agentId, hold.returnOwnerAgentId),
    sql`jsonb_typeof(${heartbeatRuns.resultJson}->${FRESH_CONTINUATION_SUPERSEDED_KEY}) = 'string'`,
  )).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
    eq(issueRecoveryActions.kind, hold.kind), eq(issueRecoveryActions.cause, hold.cause),
    eq(issueRecoveryActions.fingerprint, hold.fingerprint), eq(issueRecoveryActions.ownerType, "system"),
    eq(issueRecoveryActions.returnOwnerAgentId, hold.returnOwnerAgentId), eq(issueRecoveryActions.status, "resolved"),
    eq(issueRecoveryActions.resolutionNote, "continued_fresh_from_last_saved"),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${runId}`,
  )).orderBy(desc(issueRecoveryActions.resolvedAt)).limit(1).for("update", { of: issueRecoveryActions });
  if (!match || !isOwnedReconciliationHold(hold, match.run)) return null;
  await settleLateHolds(tx, { companyId, issue, ...match, holds: [hold], newlyInserted: true, now: new Date() });
  const [settled] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
  return settled;
}

async function settleLateHolds(tx: Db, input: { companyId: string; issue: typeof issues.$inferSelect;
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "finishedAt">;
  prior: typeof issueRecoveryActions.$inferSelect; holds: Array<typeof issueRecoveryActions.$inferSelect>; newlyInserted?: boolean; now: Date }) {
  const { companyId, issue, run, prior, holds, now } = input;
  if (!holds.length) return;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
  await notifyStatusCardIssueChange(tx, companyId);
  await notifyRoutineExecutionStatus(tx, issue.id, companyId);
  // A brand-new watchdog cannot predate block receipts. Without one, don't
  // infer ownership of a recent, independent block from its timestamp.
  const ownsBlock = issue.status === "blocked" && holds.some(hold =>
    (!input.newlyInserted || hold.evidence.nativeFailureBlock !== undefined) && holdOwnsBlockedStatus(hold, issue, run));
  const delivery = String(prior.evidence.continuationDelivery);
  const followed = ["delivered", "invalidated"].includes(delivery) ? delivery : "coalesced";
  for (const hold of holds) {
    const { automaticRecovery, [FRESH_CONTINUATION_CHECK_KEY]: _check, ...evidence } = hold.evidence;
    await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
      ownerType: "system", ownerAgentId: null, ownerUserId: null, wakePolicy: null, monitorPolicy: null, nextAction: USER_TEXT,
      resolutionNote: "continued_fresh_from_last_saved",
      evidence: { ...evidence, ...(automaticRecovery !== undefined ? { automaticRecoveryHistory: automaticRecovery } : {}),
        continuationDelivery: followed, coalescedIntoRecoveryActionId: prior.id,
        ...(typeof prior.evidence.continuationRunId === "string" ? { continuationRunId: prior.evidence.continuationRunId } : {}) },
    }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
  }
  if (ownsBlock) {
    // Fork: the block can be recorded after the continuation. An answered card still resumes work in progress.
    const status = object(prior.evidence.freshContinuation).resumesAnswer === true ? "in_progress" : "todo";
    await tx.update(issues).set({ status, unblockDescriptor: null, blockedTransitionAt: null,
      blockedOwnerNotifiedAt: null, updatedAt: now }).where(and(eq(issues.companyId, companyId), eq(issues.id, issue.id)));
    await logActivity(tx, { companyId, actorType: "system", actorId: FRESH_CONTINUATION_ACTOR, action: "issue.updated",
      entityType: "issue", entityId: issue.id, agentId: run.agentId, runId: run.id,
      details: { status, previousStatus: "blocked", reason: "fresh_continuation", recoveryActionId: prior.id,
        _previous: { status: "blocked" } } });
  }
}

/** Records why a hold was not continued yet, and when to look again. */
export async function recordFreshContinuationCheck(db: Db, input: { companyId: string; actionId: string },
  result: FreshContinuationResult, now = new Date()) {
  if (result.kind === "continued" || result.kind === "already_continued") return;
  const nextCheckAt = result.kind === "backoff" || result.kind === "exact_recovery_pending" ? result.retryAt.getTime()
    : result.kind === "person_owned" && result.reason === FRESH_CONTINUATION_LIMIT_REACHED_REASON ? null
    : result.kind === "person_owned" || result.kind === "dependency_wait" ? now.getTime() + PERSON_RECHECK_MS : null;
  const [row] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId)));
  const prior = object(row?.evidence[FRESH_CONTINUATION_CHECK_KEY]);
  const same = prior.kind === result.kind;
  const checks = same && typeof prior.checks === "number" ? prior.checks + 1 : 1;
  const firstPendingAt = result.kind === "exact_recovery_pending"
    ? (same && typeof prior.firstPendingAt === "number" ? prior.firstPendingAt : now.getTime()) : null;
  // Fork: when the task stopped waiting for another one. The system's time for the hold begins then.
  const waitedUntil = result.kind === "dependency_wait" ? undefined : prior.kind === "dependency_wait" ? now.getTime()
    : typeof prior.waitedUntil === "number" ? prior.waitedUntil : undefined;
  const marker = { kind: result.kind, reason: "reason" in result ? result.reason : null, checks, checkedAt: now.getTime(), nextCheckAt,
    ...(waitedUntil !== undefined ? { waitedUntil } : {}),
    ...(firstPendingAt !== null ? { firstPendingAt,
      progressAt: result.kind === "exact_recovery_pending" ? result.progressAt ?? null : null,
      savedWorkSignature: result.kind === "exact_recovery_pending" ? result.savedWorkSignature ?? null : null } : {}) };
  await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
    || jsonb_build_object(${FRESH_CONTINUATION_CHECK_KEY}::text, ${JSON.stringify(marker)}::jsonb)` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId),
    result.kind === "person_owned" && result.reason === CAP_START_REFUSED
      ? inArray(issueRecoveryActions.status, ["active", "escalated"]) : undefined));
}

export async function expediteFreshContinuationChecks(tx: Db, input: { companyId: string; issueId: string; runId: string },
  now = new Date()) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
  await tx.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{freshContinuationCheck,nextCheckAt}', to_jsonb(${now.getTime()}::bigint))` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    or(sql`${issueRecoveryActions.evidence}->>'runId' = ${input.runId}`, sql`${issueRecoveryActions.evidence}->>'sourceRunId' = ${input.runId}`),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'exact_recovery_pending'`,
    sql`(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint > ${now.getTime()}`));
}

/** Fork: a failure of these kinds ends its own run. It leaves nothing that a person must put right before other work starts. */
const isFailureOfOneRun = (code: string | null) => code === NATIVE_PROVIDER_CRASH_HOLD_CAUSE || code === INTERACTION_DELIVERY_DENIED;

/** Fork: whether a Blocked task waits for other tasks: "open", or when the last of them was finished since it became Blocked.
 * Null: it is Blocked for another reason, or somebody decided so after this run was asked for. */
async function awaitedTasks(tx: Db, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect, setup = false): Promise<"open" | { finishedAt: Date } | null> {
  const readiness = (await issueService(tx).listDependencyReadiness(issue.companyId, [issue.id], tx)).get(issue.id);
  if (!readiness?.blockerIssueIds.length) return null;
  const block = await blockedSinceRun(tx, issue, run, setup);
  if (block === "veto" || block === "unattributed") return null;
  if (!readiness.isDependencyReady) return "open";
  if (!issue.blockedTransitionAt) return null;
  const [finished] = await tx.select({ at: issues.completedAt }).from(issues).where(and(eq(issues.companyId, issue.companyId),
    inArray(issues.id, readiness.blockerIssueIds), gt(issues.completedAt, issue.blockedTransitionAt))).orderBy(desc(issues.completedAt)).limit(1);
  return finished?.at ? { finishedAt: finished.at } : null;
}

/** Fork: somebody set the task to Blocked after this run was asked for, and named no task to wait for, or has said, before
 * or after, what else it waits for and that still stands. The status and the time of the block can both be unchanged by that. */
async function blockedSinceRun(tx: Db, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  setup: boolean): Promise<"wait" | "veto" | "unattributed" | null> {
  // The committer names its decision, not the edges. This explains the timestamp;
  // only dependencyOwnsBlock can authorize that decision at the current version.
  const native = setup && issue.lastStatusDecisionId ? and(
    eq(activityLog.actorType, "system"), eq(activityLog.actorId, NATIVE_STATUS_COMMITTER_ACTOR_ID),
    sql`${activityLog.details}->>'source' = 'native_status_decision'
      and ${activityLog.details}->>'reasonCode' = 'durable_dependency_blocker_bound'
      and ${activityLog.details}->>'decisionId' = ${issue.lastStatusDecisionId}`) : undefined;
  const names = sql<boolean>`coalesce(jsonb_typeof(${activityLog.details}->'blockedByIssueIds') = 'array'
    and ${activityLog.details}->'blockedByIssueIds' <> '[]'::jsonb, false)`;
  const action = sql`jsonb_typeof(${activityLog.details}->'unblockDescriptor') in ('object', 'boolean')`;
  const sinceRun = and(eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"),
    eq(activityLog.entityId, issue.id), gt(activityLog.createdAt, run.createdAt));
  // The other tasks can't bring that action about, also when somebody names them again beside it.
  if (issue.unblockDescriptor) {
    const [entered] = await tx.select({ actorType: activityLog.actorType, agentId: activityLog.agentId }).from(activityLog).where(and(
      eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), action,
      inArray(activityLog.action, ["kept_task_blocked", "issue.updated"]), inArray(activityLog.actorType, ["user", "agent"])))
      .orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
    if (entered && (entered.actorType === "user" || entered.agentId !== issue.assigneeAgentId)) return "veto";
  }
  const blocks = await tx.select({ actorType: activityLog.actorType, agentId: activityLog.agentId, names,
    version: sql<string | null>`${activityLog.details}#>>'{changes,statusVersion,to}'` }).from(activityLog).where(and(
    sinceRun, or(and(eq(activityLog.action, "kept_task_blocked"), sql`(${action}) is not true`),
      and(eq(activityLog.action, "issue.updated"), blockedStatusDetailsSql(activityLog.details))),
    or(inArray(activityLog.actorType, ["user", "agent"]), names, native))).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(20);
  const decided = blocks.find(block => block.names || block.actorType === "user" ||
    (block.actorType === "agent" && block.agentId !== issue.assigneeAgentId));
  if (decided && !decided.names) return "veto";
  if (!blocks.length && issue.blockedTransitionAt && issue.blockedTransitionAt > run.createdAt) return "unattributed";
  if (!setup) return null;

  // Trace the wait back through consecutive action-only edits. Never cross a gap or a change of status, owner or edges.
  const edits = await tx.select({
    step: sql<{ from: number; to: number }>`${activityLog.details}#>'{changes,statusVersion}'`,
    descriptor: sql<{ from: typeof issue.unblockDescriptor }>`${activityLog.details}#>'{changes,unblockDescriptor}'`,
  }).from(activityLog).where(and(sinceRun, eq(activityLog.action, "issue.updated"), inArray(activityLog.actorType, ["user", "agent"]),
    sql`${activityLog.details} ? 'unblockDescriptor' and not (${activityLog.details} ?| array['status','blockedByIssueIds','assigneeAgentId','assigneeUserId'])`
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(20);
  let wait = issue;
  for (const { step, descriptor } of edits) {
    if (step?.to !== wait.statusVersion || step.from !== step.to - 1) continue;
    wait = { ...wait, statusVersion: step.from, unblockDescriptor: descriptor ? descriptor.from : wait.unblockDescriptor };
  }
  if (decided?.names && decided.version === String(wait.statusVersion)) return "wait";
  return await dependencyOwnsBlock(tx, wait) ? "wait" : null;
}

/** Fork: the last task that this one waited for is done. A failed run whose continuation waited for it goes on now, not at
 * the next hourly check. */
export async function continueAfterFinishedDependencies(tx: Db, input: { companyId: string; issueId: string }, now = new Date()): Promise<void> {
  const due = await tx.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{freshContinuationCheck,nextCheckAt}', to_jsonb(${now.getTime()}::bigint))` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'dependency_wait'`)).returning({ id: issueRecoveryActions.id });
  if (due.length) await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
}

/** A person's saved message is not paced by the hourly back-off. Bring the
 * task's backed-off checks forward to now, and continue the held run in this
 * transaction so the saved input starts without waiting for a worker pass.
 * Call after the person's wake is saved as deferred. */
export async function continueBackedOffTaskForPersonInput(tx: Db, input: { companyId: string; issueId: string },
  now = new Date()): Promise<void> {
  const [person] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, personOwnWake())).limit(1);
  if (!person) return;
  const expedited = await tx.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{freshContinuationCheck,nextCheckAt}', to_jsonb(${now.getTime()}::bigint))` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    inArray(issueRecoveryActions.status, ["active", "escalated", "resolved"]),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'backoff'`,
    sql`(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint > ${now.getTime()}`))
    .returning({ status: issueRecoveryActions.status,
      runId: sql<string | null>`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')` });
  if (!expedited.length) return;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
  // Settled or replay-blocked holds are continued by the disposition pass; the
  // person-input pass runs it on the owning controller once this commits.
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionPersonInput);
  for (const runId of new Set(expedited.filter(hold => hold.status !== "resolved" && hold.runId).map(hold => hold.runId!))) {
    const result = await continueFreshInTransaction(tx, { companyId: input.companyId, runId, trigger: "continuation_wake",
      delivery: "record", savedInputOnly: true, now });
    if (result.kind === "continued" || result.kind === "already_continued") return;
  }
}

/**
 * Holds that today keep a task waiting with no automatic continuation, including
 * every shape older releases saved: settled-but-blocked no-replay holds, and
 * saved-work recoveries that finished or gave up. Exact recovery still under
 * way is excluded (it is checked again by its owner and here afterwards).
 */
export function heldExecutionsAwaitingFreshContinuation(db: Db, now: Date, limit: number) {
  const savedWorkState = sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}'`;
  const sourceFinishedAt = sql`(select source.finished_at from ${heartbeatRuns} source where source.company_id = ${issueRecoveryActions.companyId}
      and source.id = ${sourceRunKey(heldRunIdSql())})`;
  // Check the task and its latest run before looking for later retries and person input.
  // OFFSET 0 keeps those probes outside the join, without cutting off any candidates.
  const held = db.select(getTableColumns(issueRecoveryActions))
    .from(issueRecoveryActions).innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId),
      eq(issues.companyId, issueRecoveryActions.companyId)))
    .where(sql`${and(heldExecutionWhere(), freshContinuationCheckDue(now))} offset 0`).as("issue_recovery_actions");
  return db.select({ id: held.id, companyId: held.companyId, runId: sql<string>`${heldRunIdSql()}` })
    // Fork: an explicit Retry behind a resolved hold is judged by its task as well (recentInterruptionSourceSql).
    .from(held).innerJoin(issues, and(eq(issues.id, held.sourceIssueId), eq(issues.companyId, held.companyId)))
    .where(recentInterruptionSourceSql(now))
    // Fork: finished saves first, the longest wait first, so that a burst cannot pass a task that is ready to go on.
    // Saves still under way come last: their check starts nothing.
    // Otherwise newest interruption first: the most recent work is the work someone is waiting for.
    .orderBy(sql`case when ${savedWorkState} = 'complete' then 0 when ${savedWorkState} in ('scheduled', 'running', 'awaiting_evidence') then 2 else 1 end`,
      sql`case when ${savedWorkState} = 'complete' then ${sourceFinishedAt} end`,
      desc(sourceFinishedAt),
      asc(issueRecoveryActions.id))
    .limit(limit);
}

/** At most this many backlog continuations per server per rolling minute, and per pass. */
export const BACKLOG_CONTINUATIONS_PER_MINUTE = 10;
const BACKLOG_CONTINUATIONS_PER_PASS = 5;

/** Held records the backlog pass leaves for a person (older, or not an interruption). */
async function countHeldExecutionsLeftAlone(db: Db, now: Date): Promise<number> {
  const [row] = await db.select({ count: sql<number>`count(*)::int` }).from(issueRecoveryActions)
    .innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId), eq(issues.companyId, issueRecoveryActions.companyId)))
    .where(and(heldExecutionWhere(), sql`not ${recentInterruptionSourceSql(now)}`));
  return Number(row?.count ?? 0);
}

/** Per database client: one per server process in production, one per test database in tests. */
const backlogContinuationTimes = new WeakMap<object, number[]>();
export function resetBacklogContinuationPacingForTests(db?: Db) {
  if (db) backlogContinuationTimes.delete(db);
  lastLeftAloneLogAt = 0;
}
let lastLeftAloneLogAt = 0;
const LEFT_ALONE_LOG_INTERVAL_MS = 10 * 60_000;

/** The earliest time a deferred check becomes due again, if any. */
export async function nextFreshContinuationCheckAt(db: Db, now = new Date()): Promise<number | null> {
  // The same records the held-run query and the disposition pass would select;
  // a deadline on a record nothing would act on never schedules a scan.
  // That includes active holds that backed off: the disposition pass rechecks
  // them when due, and nothing else would wake it then.
  const [held] = await db.select({ at: sql<string | null>`min((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint)` })
    .from(issueRecoveryActions).innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId),
      eq(issues.companyId, issueRecoveryActions.companyId)))
    .where(and(heldExecutionWhere({ includeActive: true }),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}' is not null`,
      // A record the backlog pass leaves alone schedules nothing; active holds
      // stay with the disposition pass, which rechecks them when due.
      or(liveDispositionHoldSql(), recentInterruptionSourceSql(now))));
  return held?.at ? Number(held.at) : null;
}

/**
 * Continues tasks held by recovery records, including records saved by older
 * releases, so tasks already waiting continue after deploy without a Retry.
 * Runs on the execution-disposition worker. Bounded per pass.
 */
export async function continueHeldExecutions(db: Db, now = new Date(), limit = BACKLOG_CONTINUATIONS_PER_PASS) {
  if (now.getTime() - lastLeftAloneLogAt >= LEFT_ALONE_LOG_INTERVAL_MS) {
    lastLeftAloneLogAt = now.getTime();
    const leftAlone = await countHeldExecutionsLeftAlone(db, now).catch(() => null);
    if (leftAlone) logger.info({ leftAlone, maxAgeHours: BACKLOG_CONTINUATION_MAX_AGE_MS / 3_600_000 },
      "Held tasks left for a person: older than the backlog window or not an interruption");
  }
  // Per-server pacing: a backlog saved by older releases must not start a herd of runs.
  let times = backlogContinuationTimes.get(db);
  if (!times) backlogContinuationTimes.set(db, times = []);
  while (times.length && times[0]! <= now.getTime() - 60_000) times.shift();
  const room = Math.min(limit, BACKLOG_CONTINUATIONS_PER_MINUTE - times.length);
  if (room <= 0) return { checked: 0, continued: 0 };
  const candidates = await heldExecutionsAwaitingFreshContinuation(db, now, room);
  let continued = 0;
  const seen = new Set<string>();
  for (const candidate of candidates) {
    if (!candidate.runId || seen.has(candidate.runId)) continue;
    seen.add(candidate.runId);
    times.push(now.getTime());
    try {
      // Fork: no network while holding the task lock. An unreadable head
      // leaves the hold in the existing bounded recheck path.
      const result = await withHeldReviewHead(db, candidate.companyId, heldReview => db.transaction(async tx => {
        const decided = await continueFreshInTransaction(tx as unknown as Db, { companyId: candidate.companyId, runId: candidate.runId,
          trigger: "held_recovery", now, heldReview });
        await recordFreshContinuationCheck(tx as unknown as Db, { companyId: candidate.companyId, actionId: candidate.id }, decided, now);
        return decided;
      }));
      if (result.kind === "continued") continued += 1;
      // Fork: a recovery still under way started no run, so its check gives its place in the minute back.
      else if (result.kind === "exact_recovery_pending" && times.includes(now.getTime())) times.splice(times.indexOf(now.getTime()), 1);
    } catch (error) {
      logger.warn({ err: error, recoveryActionId: candidate.id }, "Fresh continuation of a held task deferred");
      await recordFreshContinuationCheck(db, { companyId: candidate.companyId, actionId: candidate.id },
        { kind: "exact_recovery_pending", reason: "fallback_failed", retryAt: new Date(now.getTime() + EXACT_RECOVERY_RECHECK_MS) }, now)
        .catch(() => undefined);
    }
  }
  return { checked: seen.size, continued };
}

/** Holds settled together with a primary record follow its final delivery
 * state, so no coalesced hold outlives the record it points at. */
export async function settleCoalescedFreshContinuationHolds(db: Db, input: { companyId: string; primaryId: string;
  delivery: "delivered" | "invalidated"; continuationRunId?: string | null }) {
  await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
    continuationDelivery: input.delivery, ...(input.continuationRunId ? { continuationRunId: input.continuationRunId } : {}) })}::jsonb` })
    .where(and(eq(issueRecoveryActions.companyId, input.companyId),
      sql`${issueRecoveryActions.evidence}->>'coalescedIntoRecoveryActionId' = ${input.primaryId}`,
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'coalesced'`));
}

/** Under the task lock, an ordinary automatic wake owns neither an open crash watchdog
 * (including a board wait) nor a continuation that is already waiting for its own delivery. */
export async function recoveryOwnsAutomaticWake(db: Db, companyId: string, issueId: string, agentId: string, checkPending: boolean) {
  const [row] = await db.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    or(and(eq(issueRecoveryActions.kind, "active_run_watchdog"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE),
      eq(issueRecoveryActions.returnOwnerAgentId, agentId), inArray(issueRecoveryActions.status, ["active", "escalated"])),
      checkPending ? and(eq(issueRecoveryActions.status, "resolved"),
        sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`) : undefined))).limit(1);
  if (!row) return false;
  if (row.status === "resolved") await notifyDeliveryWork(db, DELIVERY_QUEUES.executionContinuation);
  return true;
}

/** Newest-first list of fresh continuations of one task (diagnostics and tests). */
export async function listFreshContinuations(db: Db, input: { companyId: string; issueId: string }) {
  return db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
    gt(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}'`, "")))
    .orderBy(desc(issueRecoveryActions.updatedAt));
}

/** The person's own wake (person-own-wake.ts provenance), on the agent wakeup requests table. */
function personOwnWake() {
  return isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
    requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, payload: sql`${agentWakeupRequests.payload}`,
    idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` });
}
