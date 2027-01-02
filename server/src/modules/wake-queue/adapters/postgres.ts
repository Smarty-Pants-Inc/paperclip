import { wakeOfNoUnknownAnswer } from "../../../services/answer-delivery-states.fork.js";
import { FINISHED_COORDINATOR_PHASES } from "../../../services/system-recovery-state.js";
import { lockCompanyForAdmission } from "../../../services/company-deletion-fence.js";
import { canRetryStoppedRun } from "../../../services/cancelled-native-startup.js";
import { authorizationService } from "../../../services/authorization.js";
import { projectGitAuthorizationService } from "../../../services/project-git-authorization.js";
import { notifyStrandedAgentStatus } from "../../../services/live-run-recovery-notifications.js";
import { retireStoppedNativeStatusRetry } from "../../../services/native-runtime/native-status-retry-supersession.js";
import { handedBackDecision } from "../../../services/native-runtime/refused-waiter-handback.js";
import { savedReceiptCurrent as handedBackReceiptCurrent } from "../../../services/native-runtime/handed-back-input-authority.js";
import { refuseCapRetry } from "../../../services/native-runtime/cap-start.fork.js";
import { ANSWERED_FROM_ALARM } from "../../../services/native-runtime/alarm-answer.fork.js";
import { CAP_START_REFUSED } from "../../../services/native-runtime/native-tool-call-limit.js"; // Fork: see its use.
import { isLastBlockerRemoval, settleRemovalReadiness } from "../../../services/last-blocker-removal.fork.js";
import { notifyDeferredExecutionWork, notifyDeferredWakesForIssue } from "../../../services/deferred-execution-notifications.js";
import { steeredReleaseHoldsChat } from "../../../services/pending-steered-wake-release.js";
import { upsertParkedAgentMessageNotice, writeDeferredExecutionWait } from "../../../services/deferred-execution-wait.js";
import { preserveWakeDispatchSlot, wakeDispatchOrder } from "../dispatch-order.js";
import { canonicalExecutionUuid } from "../../../services/execution-identity.js";
import { hasRunAfterStalledRun, heldAfterSecondStall, owesRunAfterStall, stalledTurnContinuationSource } from "../../../services/stalled-turn.fork.js";
import { returnedByPersonStop } from "../../../services/steered-wake-release.js";
import { boundRunIssueId, boundRunIssueIdSql } from "../../../services/run-task-binding.js";
import { recordExecutionWait } from "../../../services/execution-wait.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES, saveHoldSql, savedWorkUnderWayPredicate } from "../../../services/native-runtime/saved-work-under-way.fork.js";
import { awaitingWorkspaceAdoption } from "../../../services/workspace-recovery-source.js";
import { ISSUE_BLOCKERS_RESOLVED_WAKE_REASON } from "../../../services/issue-dependency-wakeups.js";
import { actDuringSave, isDecision, savedActSql, savedApprovalCurrent } from "../../../services/acts-during-save.fork.js";
import { explicitRetryAt, heldPersonDecision, savedDecision, savedReceiptCurrent, savedRunCurrent, waitedForCommittedResult, type SavedDecision } from "../../../services/saved-receipt-authority.js";
import { logActivityAfterCommit, type ActivityPublication } from "../../../services/activity-log.js";
import { notifyQueuedRunCommitted, notifyQueuedRunDispatch, notifyRunDispatch } from "../../../services/run-dispatch-notifications.js";
import { notifyStatusCardIssueChange } from "../../../services/status-card-notifications.js";
import { notifyExternalConversationSettlement } from "../../../services/external-conversation-settlement-notifications.js";
import { notifyNativeStatusReassessment } from "../../../services/native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "../../../services/unsafe-workspace-export-notifications.js";
import { notifyChatInboundWakeNotices } from "../../../services/chat-inbound-wake-notice-notifications.js";
import { notifyChatRunMilestones } from "../../../services/chat-run-milestone-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../../services/delivery-work-notifications.js";
import { isAcknowledgedNativeReassignmentStop, isAcknowledgedNativeStop } from "../../../services/acknowledged-native-stop.js";
import { isVerifiedPreDispatchTaskWaitRun } from "../../../services/heartbeat/run-failure-cause.js";
import { emptyStartupStop } from "../../../services/native-runtime/startup-stop-release.fork.js";
import { notifyEnvironmentCleanup } from "../../../services/environment-cleanup-notifications.js";
import { readRunCancellation } from "../../../services/run-cancellation.js";
import { micros } from "../../../services/person-stop-clock.js";
import { effectivePersonStopPresses } from "../../../services/native-runtime/native-person-stop-delivery.js";
import { lockQueuedStopWakes, returnQueuedStopInput } from "../../../services/person-stop-before-turn.js";
import { nativeRunHasStopRequest } from "../../../services/native-runtime/native-tool-receipt-limit.js";
import { withRunRedactionHistory } from "../../../services/run-secret-redaction.js";
import { CHAT_COMPLETION_WAKE_REASON, isCompletedOnboardingHandoffWake, settleReportedChatCompletions } from "../../../services/chat-completion-delivery.js";
import { earlierDeclinedOutcomeReply } from "../../../services/chat-interaction-outcome-report.js";
import { currentConversationCommentCondition, isConversation, isConversationReset } from "../../../services/agent-conversations.js";
import { getExecutionBlocker, getExecutionOwnershipBlocker, hasPendingRunCleanup } from "../../../services/execution-blocker.js";
import { preserveTaskRemoteWorkspaceWriter } from "../../../services/native-runtime/native-failed-workspace-recovery.js";
import { SAVED_CONVERSATION_UNREAD_ACTION, unreadSaveOf } from "../../../services/native-runtime/unread-saved-conversation.fork.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED, NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION } from "../../../services/native-runtime/native-checkpoint-resume-stop.js";
import { AWAITS_REVIEW_STOP_KEY, automaticTurnStillOwned, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemHeldProviderCrashCondition } from "../../../services/native-runtime/native-terminal-hold.js";
import { personStoppedRun, unstartedNativeStatusRetryWhere } from "../../../services/native-runtime/native-status-retry-supersession.js";
import type { WakeRecoveryAdmissionStore } from "../application/recovery-admission.js";
import { createWakeRecoveryDeferral } from "../application/recovery-deferral.js";
import { nativeManualAdmissionHoldsExecution } from "../../../services/native-runtime/native-runner-ownership.js";
import { hasActiveAcceptedNativeSuccessResult } from "../../../services/native-runtime/native-workspace-finalization-state.js";
import { hasObsoleteStallReceipt } from "../../../services/native-runtime/native-blocker-stall-resume.fork.js";
import { NATIVE_WARM_OWNER_HANDOVER_TIMEOUT } from "../../../services/native-runtime/native-recovery-wait-codes.js";
import { personStoppedBeforeRunner } from "../../../services/native-runtime/stopped-before-runner.fork.js";
import { nextTryStoppedByPerson } from "../../../services/person-stop-before-turn.js";
import { startFailedBeforeTurn, stoppedFailedStart } from "../../../services/person-stop-result.js";
import { hasRefusedWaiterEndReceipt } from "../../../services/native-runtime/refused-waiter-end-receipt.js";
import { closeAnsweredSetupHold } from "../../../services/recovery/answered-setup-hold.fork.js";
import { runOnlyCancellationCondition } from "../../../services/native-runtime/native-terminal-hold.js";
import { and, asc, eq, inArray, isNotNull, isNull, ne, notInArray, or, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import {
  carriesInput, QUOTA_INPUT_HELD, saveStoppedPreProviderInputForAuthor, STOPPED_PRE_PROVIDER_INPUT_KEY_PREFIX,
  undeliveredPreProviderInput, withoutWithdrawnSavedQuestion,
} from "../../../services/pre-provider-input-carry.js";
import { readReleaseRun, type ReleaseRun } from "./release-run-read.js";
import { isCompanyEmergencyStop, isGovernancePauseStop } from "../../../services/governance-pause-stop.js";
import { agentRunSupersededByFreshContinuation } from "../../../agent-run-cancellation.js";
import { freshContinuationIsolatesRun } from "../../../services/fresh-continuation-fallback.js";
import { carryPermissionToNextRun } from "../../../services/unstarted-run-permission.fork.js";
import { randomUUID } from "node:crypto";
import { bindSavedInputContinuation, savedInputSessionDecision } from "../../../services/fresh-continuation-fallback.js";
import { pendingHeldReview } from "../../../services/held-github-review.js";
import { isRefusedBeforeItStarted, isSupersededReviewStop, laterStatusHoldsReviewRequests, supersededReviewStopProven } from "../../../services/superseded-review-stop.js";
import { carrySavedStarts, holdsPersonsMessage, isPersonsStart, refusedTaskAwaitsPerson } from "../../../services/refused-task-hold.fork.js";
import type { Db } from "@paperclipai/db";
import { deliveredQueuedCommentIds, EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION, EXTERNAL_CHAT_MESSAGE_WAKE_REASON, undeliveredLegacyUserCommentIds } from "../../../services/queued-comment-delivery.js";
import { extractIssueReferenceIdentifiers, isUuidLike } from "@paperclipai/shared";
import {
  agentWakeupRequests,
  agents,
  chatActions,
  chatConversations,
  chatDeliveries,
  chatEndpoints,
  documentAnnotationCommentReactions,
  documentAnnotationComments,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issueRelations,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { hasConversationContinuationPolicy } from "../../../services/conversation-continuation.js";
import { hasConsumedInteractionResponse, readQueuedInteractionResponse } from "../../../services/queued-interaction-response.js";
import { holdFallenAnswers, returnFallenAnswers } from "../../../services/fallen-card-answer.fork.js";
import { heardBlockedQuestion, scopeWaitingAnswer } from "../../../services/waiting-answer-on-blocked-task.fork.js";
import { legacyExecutionNeedsReconciliationWithEvidence } from "../../../services/legacy-execution-recovery.js";
import {
  authorizeFailedChatRunRetryWake,
  FailedChatRunRetryAuthorizationError,
  withDurableChatAdmission,
  type DurableChatWakeupRequest,
} from "../../../services/durable-chat-wakeup.js";
import { isExternalChatWaitAuthorizationContention } from "../../../services/native-runtime/chat-attachment-reuse.js";
import { retryDeadlockVictim } from "../../../services/transient-lock-contention.js";
import { isRetiredExternalChatQuestionSource } from "../../../services/question-response-delivery.js";
import { HttpError } from "../../../errors.js";
import { evaluateAgentInvokabilityFromDb } from "../../../services/agent-invokability.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, issueTreeControlService, isVerifiedIssueTreeControlInteractionWake } from "../../../services/issue-tree-control.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../../../services/recovery/pause-hold-guard.js";
import { classifyContinuationFailure, hasPendingWakeInteraction } from "../../../services/recovery/service.js";
import { executionRetryAccounting } from "../../../services/execution-recovery-attempt.js";
import { NATIVE_PRE_DISPATCH_FAILURE_CODE } from "../../../services/heartbeat/run-failure-cause.js";
import { issueService, resolveChatOriginPublicationBindings } from "../../../services/issues.js";
import { issueRecoveryActionService } from "../../../services/issue-recovery-actions.js";
import { isFailedTurnContinuationRun } from "../../../services/native-runtime/native-failed-turn-continuation.js";
import { nativeStatusRetryIntents } from "../../../services/native-runtime/native-status-retry-supersession.js";
import { readContinuationAttempt } from "../../../services/recovery/run-liveness-continuations.js";
import { admitExplicitNativeContinuation } from "../../../services/explicit-native-continuation.js";
import { inSavedOrder } from "../../../services/conversation-owed-input.js";
import { personRetryOwedQuestionIds } from "../../../services/fresh-continuation-retry-fold.js";
import { taskRetryMutationAllowed, waitingPersonRetry } from "../../../services/task-retry.js";
import { withRecoveryContext } from "../../../services/recovery/status-only-context.js";
import { parseIssueExecutionState } from "../../../services/issue-execution-policy.js";
import {
  DEFERRED_WAKE_CONTEXT_KEY,
  HANDED_ON_FOR,
  queuedCommentIdsFromRunContext,
  withQueuedCommentIdsInRunContext,
  queuedCommentIdsFromWakePayload,
  withQueuedCommentIdsInWakePayload,
} from "../../../lib/queued-comment-context.js";
import { allowsIssueInteractionWake, CHAT_CONVERSATION_ID_KEY, PROVIDER_LIMIT_WAIT_RETRY_REASON, extractWakeCommentIds, readWakeChatConversationId } from "../../run-dispatch/index.js";
import { deferredWakeHoldsNoOtherConversation, otherConversationCommentIds, splitOtherConversationMessages } from "./chat-conversation-batch.js";
import { hasInteractionContinuationWakeContext } from "../domain/context.js";
import { decidePreDrain, QUEUED_MESSAGES_DELIVERED_REASON, type PreDrainFacts } from "../domain/policy.js";
import { remainingChatInput } from "./answered-chat-input.fork.js";
import { overruledAgentDirectionWake } from "../../../services/agent-direction.fork.js";
import { handedOnWordsAreDue, NOT_ON_THEIR_ACCESS, worksOnTheirAccess } from "./hand-over.fork.js";
import {
  EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
  isConfigurationIncompleteFailedRun,
  isWorkspaceValidationFailedRun,
  parseObject,
  readNonEmptyString,
} from "../domain/values.js";
import type {
  DeferredWakeCandidate,
  InvokableAgentSnapshot,
  IssueLockWriter,
  IssueSnapshot,
  LockedIssueExecution,
  ReleaseTransactionResult,
  RunSnapshot,
  WakeAdmissionReader,
  WakeAdmissionWriter,
  WakeQueueHost,
  WakeQueueTransaction,
} from "../application/ports.js";
import type { AnswerContinuation, FreshIssueRunStore } from "../application/fresh-issue-run.js";
import { answerCustody } from "../../../services/question-response-delivery.js";
import { readTaskRetryIntent } from "../../../services/task-retry.js";
import type { IssueWakeAdmissionOutcome } from "../application/issue-wake-admission.js";
import type { RunSummary } from "../application/types.js";

const DEFERRED_WAKE_STATUS = "deferred_issue_execution";
/** Wake outcome for a deferred chat wake whose news an earlier reply already gave. */
export const ALREADY_REPORTED_WAKE_REASON = "Already reported by an earlier reply in this conversation";
const EXECUTION_PATH_HEARTBEAT_RUN_STATUSES = ["queued", "running", "scheduled_retry"] as const;

type HeartbeatRunRow = typeof heartbeatRuns.$inferSelect;
type IssueRow = typeof issues.$inferSelect;
export type IssueAdmissionDbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type IssueAdmissionTarget = {
  companyId: string;
  issueId: string;
  durableChatRequest?: DurableChatWakeupRequest;
  deferWhilePaused?: (tx: IssueAdmissionDbTransaction, issue: IssueAdmissionRow) => Promise<boolean>;
};

function normalizeAgentNameKey(value: string | null | undefined): string | null {
  if (typeof value !== "string") return null;
  const normalized = value.trim().toLowerCase();
  return normalized.length > 0 ? normalized : null;
}

function toRequestedByActorType(value: string | null): "user" | "agent" | "system" | null {
  // The database column is free text; map any value outside the union to
  // null instead of widening the type back to string.
  return value === "user" || value === "agent" || value === "system" ? value : null;
}

function toRunSnapshot(row: ReleaseRun): RunSnapshot {
  const configurationIncompletePayload = parseObject(parseObject(row.resultJson).configurationIncomplete);
  return {
    id: row.id,
    companyId: row.companyId,
    agentId: row.agentId,
    status: row.status,
    runtimeMode: row.runtimeMode,
    conversationContinuation: row.runtimeMode === "legacy" && hasConversationContinuationPolicy(row.resultJson),
    errorCode: row.errorCode,
    responsibleUserId: row.responsibleUserId,
    contextSnapshot: parseObject(row.contextSnapshot),
    configurationIncompletePayload: Object.keys(configurationIncompletePayload).length > 0 ? configurationIncompletePayload : null,
    operatorStopped: isOperatorStoppedRunRow(row),
    retryableBeforeProviderWork: isRetryableBeforeProviderWorkRunRow(row),
    executionRetryAccounting: carriedRetryAccounting(row),
  };
}

function carriedRetryAccounting(row: ReleaseRun): Record<string, unknown> | null {
  const accounting = executionRetryAccounting(row);
  return accounting.failureRetries > 0 || accounting.maxTurnContinuations > 0 || (accounting.interruptedPreparations ?? 0) > 0
    || (accounting.storageWaits ?? 0) > 0 || (accounting.agentDirectoryWaits ?? 0) > 0 || (accounting.runtimeUpdateWaits ?? 0) > 0
    || (accounting.serverRestarts ?? 0) > 0 || (accounting.stallContinuations ?? 0) > 0 ? { ...accounting } : null;
}

export function isRetryableBeforeProviderWorkRunRow(row: ReleaseRun): boolean {
  const recovery = parseObject(parseObject(row.resultJson).executionRecovery);
  return ["failed", "timed_out", "interrupted"].includes(row.status)
    && recovery.kind === "bootstrap" && recovery.providerWorkStarted === false
    && classifyContinuationFailure(row).kind === "transient_infra";
}

const OPERATOR_STOP_ERROR_CODES = new Set(["operator_interrupted", "agent_paused"]);

/** Mirrors recovery's `isOperatorCancelledRun`, plus agent pause, for the release-time recovery tail. */
export function isOperatorStoppedRunRow(row: Pick<HeartbeatRunRow, "status" | "errorCode" | "resultJson">): boolean {
  if (row.status !== "cancelled") return false;
  const cancellation = readRunCancellation(row.resultJson);
  if (cancellation?.source === "queued_message") return false;
  if (cancellation?.source === "operator" && cancellation.expected) return true;
  // A pause's stop (budget, agent or lifecycle pause) is intentional too: the
  // release must not treat the paused agent's task as stranded work.
  // Direct cancellation by the STOP can leave only its error code, without a cancellation receipt.
  if (isGovernancePauseStop(row) || isCompanyEmergencyStop(row)) return true;
  if (row.errorCode && OPERATOR_STOP_ERROR_CODES.has(row.errorCode)) return true;
  const actorType = parseObject(row.resultJson).cancelledByActorType;
  return actorType === "user" || actorType === "board";
}

function toIssueSnapshot(row: IssueRow): IssueSnapshot {
  return {
    conversationAgentId: row.conversationAgentId,
    conversationUserId: row.conversationUserId,
    conversationState: row.conversationState,
    id: row.id,
    companyId: row.companyId,
    identifier: row.identifier ?? "",
    status: row.status,
    assigneeAgentId: row.assigneeAgentId,
    assigneeUserId: row.assigneeUserId,
    hiddenAt: row.hiddenAt,
    originKind: row.originKind,
    monitorNextCheckAt: row.monitorNextCheckAt,
    executionState: (row.executionState as Record<string, unknown> | null) ?? null,
    responsibleUserId: row.responsibleUserId,
    parentId: row.parentId,
    originId: row.originId,
    originRunId: row.originRunId,
  };
}

function toRunSummary(row: HeartbeatRunRow): RunSummary {
  return {
    id: row.id,
    companyId: row.companyId,
    agentId: row.agentId,
    invocationSource: row.invocationSource,
    triggerDetail: row.triggerDetail,
    wakeupRequestId: row.wakeupRequestId,
  };
}

function toDeferredWakeCandidate(row: typeof agentWakeupRequests.$inferSelect): DeferredWakeCandidate {
  const payload = parseObject(row.payload);
  const queuedCommentIds = queuedCommentIdsFromWakePayload(payload);
  const deferredContextSeed = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  const deferredCommentIds = extractWakeCommentIds(deferredContextSeed);
  const wakeReason = readNonEmptyString(deferredContextSeed.wakeReason);
  const queuedReason = wakeReason ?? readNonEmptyString(row.reason);
  const queuedWakeIsCommentOnly =
    !queuedReason ||
    queuedReason === "issue_commented" ||
    queuedReason === "issue_reopened_via_comment" ||
    queuedReason === "issue_comment_mentioned" ||
    // An inbound chat message wake carries only its saved messages. When a
    // completed run already received them, nothing is left to start, and a
    // reviewed chat run with no message cannot be attested.
    (queuedReason === EXTERNAL_CHAT_MESSAGE_WAKE_REASON && payload.mutation === EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION);
  const preservesIndependentContinuation =
    hasInteractionContinuationWakeContext(deferredContextSeed) ||
    deferredContextSeed.resumeIntent === true ||
    !queuedWakeIsCommentOnly;

  return {
    id: row.id,
    companyId: row.companyId,
    agentId: row.agentId,
    reason: row.reason,
    source: row.source,
    triggerDetail: row.triggerDetail,
    requestedByActorType: toRequestedByActorType(row.requestedByActorType),
    requestedByActorId: row.requestedByActorId,
    payload,
    queuedCommentIds,
    preservesIndependentContinuation,
    deferredContextSeed,
    deferredCommentIds,
    wakeReason,
  };
}

/** Recheck a run-detail Retry under the release worker's task lock. Only a
 * server-stamped user receipt, not previousRunId in an arbitrary wake, names it. */
async function deferredRunRetrySource(tx: Db, issueId: string, wake: DeferredWakeCandidate) {
  const { companyId, agentId, requestedByActorId: userId } = wake;
  const sourceId = readNonEmptyString(wake.payload.runDetailRetryOfRunId);
  if (!sourceId || !isUuidLike(sourceId) || !userId || wake.requestedByActorType !== "user" ||
      wake.source !== "on_demand" || wake.triggerDetail !== "manual" || wake.wakeReason !== "retry_failed_run" ||
      wake.deferredContextSeed.previousRunId !== sourceId || wake.deferredContextSeed.issueId !== issueId) return null;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, sourceId))).for("share");
  if (!source || (source.nativeIssueId ?? source.contextSnapshot?.issueId) !== issueId ||
      !["failed", "timed_out"].includes(source.status) || !await canRetryStoppedRun(tx, source)) return null;
  const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId),
    eq(issues.assigneeAgentId, agentId), inArray(issues.status, ["todo", "in_progress", "in_review"])));
  if (!issue || (isConversation(issue) && (issue.conversationUserId !== userId || issue.conversationAgentId !== agentId ||
      issue.conversationSessionGeneration !== wake.deferredContextSeed.conversationSessionGeneration))) return null;
  const [external] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  if (external) return null;
  const permission = await authorizationService(tx).decide({ actor: { type: "board", userId, source: "session" },
    action: "issue:comment", resource: { type: "issue", companyId, issueId, projectId: issue.projectId,
      parentIssueId: issue.parentId, assigneeAgentId: agentId, assigneeUserId: issue.assigneeUserId, status: issue.status } });
  return permission.allowed ? sourceId : null;
}

export type WakeQueuePostgresAdapterDeps = {
  [Port in keyof WakeQueueHost]: (
    input: Parameters<WakeQueueHost[Port]>[0],
    reader: Pick<Db, "select">,
  ) => ReturnType<WakeQueueHost[Port]>;
};

function buildHost(tx: Db, deps: WakeQueuePostgresAdapterDeps): WakeQueueHost {
  return {
    resolveResponsibleUserId: (input) => deps.resolveResponsibleUserId(input, tx),
    getRoutineEnv: (input) => deps.getRoutineEnv(input, tx),
    resolveSessionBeforeForWakeup: (input) => deps.resolveSessionBeforeForWakeup(input, tx),
  };
}

/** A promoted question computes its held-input marker in the insert itself. */
type IssueRunSeed = Omit<typeof heartbeatRuns.$inferInsert, "resultJson"> & {
  resultJson?: typeof heartbeatRuns.$inferInsert["resultJson"] | SQL };

/** Both fresh admission and release hold the task lock. Answer custody is independent
 * of the comment batch: even an exact interrupt can take all of this person's answers. */
async function insertIssueRun(tx: Db, seed: IssueRunSeed, continuation?: AnswerContinuation) {
  const { companyId, agentId, contextSnapshot } = seed;
  const issueId = readNonEmptyString(contextSnapshot?.issueId);
  if (issueId && continuation?.retryId) {
    // Background recovery and budget resumption also dispatch Task Retry on
    // behalf of a user. Only the original, deliberate click lifts a Stop.
    const [receipt] = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.id, continuation.retryId), eq(agentWakeupRequests.requestedByActorId, continuation.userId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    ));
    const retry = readTaskRetryIntent(receipt?.payload);
    if (retry?.generationId !== continuation.retryId || retry.initiatedBy || retry.actorId !== continuation.userId ||
        receipt.idempotencyKey === `task-retry:budget-resume:${retry.sourceRunId}`) continuation = undefined;
  } else if (issueId && continuation?.commentId &&
      !(await undeliveredLegacyUserCommentIds(tx, companyId, issueId, agentId, [continuation.commentId], continuation.userId)).length) {
    continuation = undefined;
  }
  // Stamp the current conversation generation under the caller's issue lock before inserting the run
  // and reserving held answers, so post-/new sends from the conversation outbox match the new session.
  let effectiveSeed = seed;
  if (issueId && typeof contextSnapshot?.conversationSessionGeneration !== "number") {
    const [chat] = await tx.select({
      conversationAgentId: issues.conversationAgentId,
      conversationSessionGeneration: issues.conversationSessionGeneration,
    }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (chat?.conversationAgentId) {
      effectiveSeed = {
        ...seed,
        contextSnapshot: { ...contextSnapshot, conversationSessionGeneration: chat.conversationSessionGeneration },
      };
    }
  }
  if (issueId) await holdFallenAnswers(tx, { companyId, issueId, agentId, userId: seed.responsibleUserId, continuation });
  const [run] = await tx.insert(heartbeatRuns).values(effectiveSeed).returning();
  if (issueId && run.retryOfRunId && !continuation) {
    await answerCustody.inherit(tx, { companyId, issueId, agentId, runId: run.id }, run.retryOfRunId);
  }
  if (issueId && continuation && run.wakeupRequestId) {
    // A model correction excludes unrelated queued comments, not the click's own answer.
    const ids = await answerCustody.reserve(tx, { companyId, issueId, agentId, runId: run.id },
      continuation.userId, continuation.retryId ?? run.wakeupRequestId, continuation.commentId);
    if (ids) run.contextSnapshot = { ...run.contextSnapshot, stopHeldAnswerIds: ids };
  }
  if (issueId && run.wakeupRequestId && readNonEmptyString(contextSnapshot?.wakeReason) === "issue_tree_resumed") {
    const interruptedRunId = readNonEmptyString(contextSnapshot?.interruptedRunId);
    const holdId = readNonEmptyString(contextSnapshot?.holdId);
    const reservedIds = [...(Array.isArray(run.contextSnapshot?.stopHeldAnswerIds)
      ? (run.contextSnapshot.stopHeldAnswerIds as string[]) : [])];
    if (interruptedRunId && isUuidLike(interruptedRunId) && holdId && isUuidLike(holdId)) {
      const inherited = await answerCustody.inherit(tx, { companyId, issueId, agentId, runId: run.id }, interruptedRunId, { pauseHoldId: holdId });
      if (inherited?.length) for (const answerId of inherited) if (!reservedIds.includes(answerId)) reservedIds.push(answerId);
    }
    const carriedIds = queuedCommentIdsFromRunContext(contextSnapshot);
    if (interruptedRunId && isUuidLike(interruptedRunId) && carriedIds.length) {
      const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds: carriedIds });
      const undelivered = carriedIds.filter(id => !delivered.has(id));
      if (undelivered.length) {
        const carriedComments = await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId })
          .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
            inArray(issueComments.id, undelivered), isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId),
            sql`${issueComments.authorUserId} is not null`))
          .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
        for (const comment of carriedComments) {
          if (!comment.authorUserId) continue;
          const ids = await answerCustody.reserve(tx, { companyId, issueId, agentId, runId: run.id },
            comment.authorUserId, run.wakeupRequestId, comment.id, undefined, { treeResumeFromRunId: interruptedRunId });
          if (ids?.length) for (const answerId of ids) if (!reservedIds.includes(answerId)) reservedIds.push(answerId);
        }
      }
    }
    if (reservedIds.length) run.contextSnapshot = { ...run.contextSnapshot, stopHeldAnswerIds: reservedIds };
  }
  return run;
}

// A linked user can sponsor an automatic review. Only the connector's delivery
// record distinguishes that wake from a message the person sent. A manual input
// steered into the same turn still owns its explicit recovery path.
async function cancelledAutomaticReview(tx: Db, run: ReleaseRun) {
  const cancellation = readRunCancellation(run.resultJson);
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || !run.nativeIssueId || !run.wakeupRequestId ||
    cancellation?.source !== "unknown" || cancellation.expected || cancellation.initiator.type !== "system" ||
    nativeRunHasStopRequest(run.resultJson) || run.resultJson?.personStop || run.resultJson?.pauseTurnStop ||
    // Fork: the end of a stalled turn owes its own next run.
    run.resultJson?.stallTurnStop ||
    run.resultJson?.startupCancellation || run.resultJson?.reassignmentStopRequested) return false;

  const sources = await tx.select({ id: chatActions.id, automatic: sql<boolean>`
      ${chatActions.kind} = 'inbound_wakeup' and ${chatActions.status} = 'processed'
      and ${chatEndpoints.provider} = 'github' and ${chatDeliveries.state} = 'processed'
      and jsonb_typeof(${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context') = 'object'
      and not (${chatDeliveries.normalizedEvent} ? 'githubManual')` })
    .from(chatActions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, chatActions.id),
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId)))
    .leftJoin(chatEndpoints, and(eq(chatEndpoints.companyId, run.companyId), eq(chatEndpoints.id, chatActions.endpointId)))
    .leftJoin(chatDeliveries, and(eq(chatDeliveries.companyId, run.companyId), eq(chatDeliveries.id, chatActions.deliveryId),
      eq(chatDeliveries.endpointId, chatActions.endpointId), eq(chatDeliveries.conversationId, chatActions.conversationId),
      eq(chatDeliveries.principalId, chatActions.principalId)))
    .where(and(eq(chatActions.companyId, run.companyId), sql`${chatActions.payload}->>'issueId' = ${run.nativeIssueId}`,
      inArray(chatActions.kind, ["inbound_wakeup", "failed_run_retry"]), or(eq(agentWakeupRequests.runId, run.id),
        sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${run.wakeupRequestId}`)));
  return sources.some(source => source.id === run.wakeupRequestId) && sources.every(source => source.automatic)
    && !await personStoppedRun(tx, run);
}

// A system wake can already hold a person's message. A channel can have
// a system requester too; neither its route nor its dispatch slot is ours.
function nonPersonTaskWake(companyId: string, issueId: string) {
  const wake = agentWakeupRequests;
  const context = sql`${wake.payload}->${DEFERRED_WAKE_CONTEXT_KEY}::text`;
  return and(
    inArray(wake.requestedByActorType, ["agent", "system"]),
    sql`coalesce(${wake.idempotencyKey}, '') not like 'chat-inbound:%'`,
    sql`coalesce(${wake.idempotencyKey}, '') not like 'conversation-comment:%'`,
    sql`${wake.payload}->>'mutation' is distinct from ${EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION}`,
    sql`${context}->>${CHAT_CONVERSATION_ID_KEY}::text is null and coalesce(${context}->>'source', '') not like 'chat%'`,
    sql`not exists (select 1 from ${issueComments} saved where saved.company_id = ${companyId}
      and saved.issue_id = ${issueId}::uuid and saved.author_user_id is not null
      and (saved.id::text = ${wake.payload}->>'commentId'
        or ${context}->'wakeCommentIds' ? saved.id::text))`,
  );
}

// Releasing work requires stronger evidence than suppressing an alarm. Only
// a settled board Stop with a complete set of named cutoffs can split a wake.
// The user attribution of an ordinary cancellation is never a press.
function confirmedBoardPresses(run: ReleaseRun) {
  const marks = run.resultJson ?? {}, stop = parseObject(marks.personStop);
  const presses = new Map<string, string>();
  for (const [user, at] of Object.entries(parseObject(stop.byUser))) {
    if (!user || typeof at !== "string" || !Number.isFinite(micros(at))) return null;
    presses.set(user, at);
  }
  if (typeof stop.userId !== "string" || !presses.has(stop.userId) || typeof stop.lastUserId !== "string"
      || presses.get(stop.lastUserId) !== stop.lastPressedAt || stop.pending != null) return null;
  const cancellation = readRunCancellation(marks);
  if (cancellation?.source !== "operator" || !cancellation.expected || cancellation.initiator.type !== "user"
      || !cancellation.initiator.id || !presses.has(cancellation.initiator.id)
      || !["Cancelled by a user", "Cancelled by a board operator"].includes(cancellation.reason)) return null;
  // Same competing actions as the request and alarm readers. A mixed record
  // is not permission to consume anybody's input.
  if (["operatorInterrupted", "interruptionSource", "queuedCommentInterruptQueueId", "terminalizationStopConfirmed",
    "reassignmentStopRequested", "reassignmentStopConfirmed", "issueMutationStopId", "cancelledByIssueStatus",
    "cancelledInteractionId", "withdrawnInteractionId", "pauseTurnStop", "treeHoldTurnStop", "pauseStop"]
    .some(key => marks[key] != null)) return null;
  for (const { userId, pressedAt } of effectivePersonStopPresses(run)) {
    const at = userId && presses.get(userId);
    if (!at || typeof pressedAt !== "string" || !(micros(at) >= micros(pressedAt))) return null;
  }
  return presses;
}

/** Ordinary board input is still owed to its author when somebody else
 * stopped this run. Restrict the normal release drain to those receipts:
 * never turn release into a Retry, answer a card or restart the opening. */
async function otherAuthorsAtStop(tx: Parameters<typeof lockQueuedStopWakes>[0], run: ReleaseRun, issue: IssueRow) {
  const scope = { companyId: run.companyId, issueId: issue.id, agentId: run.agentId };
  const ids = await lockQueuedStopWakes(tx, scope);
  if (!ids.length) return [];
  // A full cancellation, unlike a turn-only interrupt, may have no prior
  // hand-back. Split out the presser's part before inspecting a shared wake.
  const [current] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
      eq(heartbeatRuns.status, "cancelled"))).for("no key update");
  const presses = current && confirmedBoardPresses({ ...run, ...current });
  if (!presses) return [];
  for (const [userId, pressedAt] of presses) {
    await returnQueuedStopInput(tx, { ...scope, id: run.id }, { userId, pressedAt }, { lockedWakeIds: ids });
  }
  const wakes = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.requestedByActorType, "user"), inArray(agentWakeupRequests.id, ids)));
  const opening = new Set([...extractWakeCommentIds(parseObject(run.contextSnapshot)),
    ...queuedCommentIdsFromRunContext(run.contextSnapshot)]);
  const eligible: string[] = [];
  for (const wake of wakes) {
    const candidate = toDeferredWakeCandidate(wake);
    if (candidate.wakeReason !== "issue_commented" || wake.payload?.queuedCommentInterrupt || wake.payload?.interactionId
        || wake.payload?.preDispatchInputOnly || wake.payload?.taskRetry || wake.idempotencyKey?.startsWith("chat-inbound:")) continue;
    const words = candidate.queuedCommentIds;
    if (!words.length || words.some(id => !isUuidLike(id) || opening.has(id))) continue;
    const authors = await tx.select({ id: issueComments.id, user: issueComments.authorUserId,
      sent: sql<string>`(extract(epoch from ${issueComments.createdAt}) * 1000000)::bigint::text` }).from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, words),
      eq(issueComments.authorType, "user"), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
      sql`coalesce(${issueComments.metadata}->>'sourceChannel', '') = ''`));
    if (authors.length !== words.length || authors.some(a => {
      if (!a.user) return true;
      const own = presses.get(a.user);
      return own != null && !(Number(a.sent) > micros(own));
    })) continue;
    const writer = authors.find(a => a.id === words.at(-1))!.user!;
    if (wake.requestedByActorId !== writer)
      await tx.update(agentWakeupRequests).set({ requestedByActorId: writer })
        .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, run.companyId)));
    eligible.push(wake.id);
  }
  return eligible;
}

function buildTransaction(tx: Db, deps: WakeQueuePostgresAdapterDeps, db: Db, run: ReleaseRun,
  onlyWakeIds?: readonly string[], task?: IssueRow): WakeQueueTransaction {
  const decisions = new Map<string, SavedDecision>();
  /** Acts done during a save (acts-during-save.fork.ts): decisions that may go now, and acts that something keeps back. */
  const decidedInSave = new Set<string>(), keptFromSave: string[] = [];
  const freshAfterHandback = new Set<string>();
  const treeControlSvc = issueTreeControlService(tx);
  const issuesSvc = issueService(tx);
  const interruptQueueId = run.runtimeMode !== "native" && run.status === "cancelled"
    ? readNonEmptyString(run.resultJson?.queuedCommentInterruptQueueId)
    : null;

  return {
    async findInvokableAgent({ companyId, agentId }): Promise<InvokableAgentSnapshot | null> {
      const agent = await tx
        .select()
        .from(agents)
        .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)))
        .then((rows) => rows[0] ?? null);
      if (!agent) return null;
      const invokability = await evaluateAgentInvokabilityFromDb(tx, agent);
      return { id: agent.id, companyId: agent.companyId, name: agent.name, invokable: invokability.invokable,
        paused: !invokability.invokable && invokability.reason === "paused" };
    },

    async findNextDeferredWake({ companyId, issueId, excludedWakeIds }) {
      // Fork: after the last automatic run stalled only a person's message starts a run. The other saved wakes wait on.
      const onlyPersonsWakes = await heldAfterSecondStall(tx, companyId, issueId) !== null;
      while (true) {
        const row = await tx
          .select()
          .from(agentWakeupRequests)
          .where(
            and(
              eq(agentWakeupRequests.companyId, companyId),
              eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS), wakeOfNoUnknownAnswer,
              // A closure beat this promotion. It stays in line for an
              // explicit reopening, not a reason to reopen or discard it.
              task?.status === "done" || task?.status === "cancelled"
                ? sql`${agentWakeupRequests.payload}->>'promotedAfterPersonStopRunId' is null` : undefined,
              // Pending input does not authorize another automatic attempt.
              // The bounded retry/user-admitted successor claims it at turn start.
              sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
              excludedWakeIds?.length ? notInArray(agentWakeupRequests.id, excludedWakeIds) : undefined,
              keptFromSave.length ? notInArray(agentWakeupRequests.id, keptFromSave) : undefined,
              onlyPersonsWakes ? eq(agentWakeupRequests.requestedByActorType, "user") : undefined,
              sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`,
              handedOnWordsAreDue(run), // Fork
              interruptQueueId ? eq(agentWakeupRequests.id, interruptQueueId) : undefined,
              // A release on behalf of a settled hold promotes only the wakes that waited behind that hold.
              onlyWakeIds ? inArray(agentWakeupRequests.id, onlyWakeIds.length ? [...onlyWakeIds] : [""]) : undefined,
              interruptQueueId ? eq(agentWakeupRequests.agentId, run.agentId) : undefined,
            ),
          )
          // An open task already owed the system its slot. A separate request
          // (or a system turn that would drop out on Done) must not make a
          // waiting person pay for an extra turn. Preserve order within each group.
          .orderBy(sql`case when ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,resumeIntent}' = 'true'::jsonb
            and ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' = 'issue_commented'
            and (${agentWakeupRequests.requestedByActorType} = 'agent' or ${task?.status === "done"})
            and ${nonPersonTaskWake(companyId, issueId)} then 1 else 0 end`, ...wakeDispatchOrder)
          .limit(1)
          .then((rows) => rows[0] ?? null);
        if (!row) return null;
        // Fork: words that came with the task start only if this person's own access still carries the turn. They stay on the task.
        if (row.payload?.[HANDED_ON_FOR] && !row.payload.queuedCommentInterrupt && !await worksOnTheirAccess(tx, issueId, row)) {
          await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId, reason: NOT_ON_THEIR_ACCESS, now: new Date() });
          continue;
        }
        // Fork: a refused assignment can be newer than the stopped review.
        // The reservation belongs to the task, not the run releasing its queue.
        if (await pendingHeldReview(tx, companyId, issueId, task?.assigneeAgentId ?? row.agentId)) return null;
        // Fork: the run that a stalled turn owed is not started once another run went on with the task.
        const stalledRunId = stalledTurnContinuationSource(row.payload);
        if (stalledRunId && await hasRunAfterStalledRun(tx, companyId, issueId, stalledRunId)) {
          await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(),
            error: "Another run already went on with the task" }).where(and(eq(agentWakeupRequests.id, row.id), eq(agentWakeupRequests.companyId, companyId)));
          continue;
        }
        // Fork: also when a run that a hold refused releases the queue. It can be newer than the stopped review.
        if ((isSupersededReviewStop(run) || isRefusedBeforeItStarted(run))
          && await laterStatusHoldsReviewRequests(tx, { companyId, issueId })) return null;
        const candidate = toDeferredWakeCandidate(row);
        // A refused run can reach the ordinary release drain again. Do not
        // promote its original request here without the same task authority.
        if (task && !interruptQueueId && !row.payload?.queuedCommentInterrupt) {
          const wait = parseObject(row.payload?.executionWait);
          const dependency = candidate.wakeReason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON &&
            row.reason === "issue_execution_deferred" && !row.payload?.executionWait;
          const sourceRunId = readNonEmptyString(parseObject(row.payload?.dependencyWait).runId);
          let decision: SavedDecision | null = null;
          if (dependency && onlyWakeIds) {
            decision = { kind: "dependency", sourceRunId: run.id, wakeId: row.id, status: task.status,
              statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId };
          } else if (dependency && sourceRunId !== run.id &&
              await hasSettledDependencySource(tx, row, issueId, sourceRunId)) {
            // A later explicit release already did this work; do not turn its
            // successful completion into another automatic dependency run.
            if (run.status === "succeeded" && run.agentId === row.agentId && run.wakeupRequestId &&
                (await explicitRetryAt(tx, run, issueId) || await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
                  .where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
                    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, row.agentId),
                    eq(agentWakeupRequests.requestedByActorType, "user"),
                    inArray(agentWakeupRequests.reason, ["issue_status_changed", "issue_recovery_action_restored"]),
                    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId} and ${agentWakeupRequests.requestedAt} >= ${row.requestedAt.toISOString()}::timestamptz`))
                  .then(rows => rows.length > 0))) {
              await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId,
                reason: "A later task release superseded this dependency request", now: new Date() });
              continue;
            }
            return null;
          }
          const act = await actDuringSave(tx, task, row);
          if (act?.keptBy) {
            keptFromSave.push(row.id);
            continue;
          } else if (act) {
            if (!await savedApprovalCurrent(tx, task, row)) {
              await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId,
                reason: "The approval no longer belongs to this task and requester", now: new Date() });
              continue;
            }
            if (isDecision(row)) decidedInSave.add(row.id);
            candidate.waitedForRecovery = true;
          } else if (row.requestedByActorType === "user" && wait.reason === "execution_recovery" && wait.recoveryActionId &&
              !row.idempotencyKey?.startsWith("chat-inbound:") && candidate.wakeReason === "issue_commented") {
            decision = await heldPersonDecision(tx, task, row);
            if (!decision) return null;
            // Fork: then the drain's ordinary rule for a finished task decides: a person's message reopens it.
            if (await waitedForCommittedResult(tx, task, row, decision)) decision = null;
          }
          if (decision) {
            if (run.status === "succeeded" && run.agentId === row.agentId && decision.kind !== "dependency") {
              const at = await explicitRetryAt(tx, run, issueId);
              if (at && (!decision.explicitRetryAt || at > decision.explicitRetryAt)) {
                decision.explicitRetryAt = at;
                decision.explicitRetryRunId = run.id;
              }
            }
            if (!await savedReceiptCurrent(tx, task, row.agentId, decision)) return null;
            decisions.set(row.id, decision);
          }
        }
        // Upgrade repair: older code could merge two conversations into one
        // saved chat wake. Split it and read the queue again.
        const conversationId = readWakeChatConversationId(candidate.deferredContextSeed);
        if (conversationId && candidate.queuedCommentIds.length > 0 && await splitOtherConversationMessages(tx, row, {
          companyId, issueId, conversationId, queuedCommentIds: candidate.queuedCommentIds, payload: candidate.payload,
        })) continue;
        if (await retireStoppedNativeStatusRetry(tx, row)) continue;
        // The task may have been parked since admission. Retire only the
        // system's removal, then let the drain consider any saved user input.
        if (row.requestedByActorType === "system" && row.requestedByActorId?.startsWith("native-status-wake-dispatch:") &&
            isLastBlockerRemoval({ ...row, reason: candidate.wakeReason }) &&
            await settleRemovalReadiness(tx, row, issueId, "pending") !== true) {
          await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId,
            reason: "The task no longer has this dependency wait", now: new Date() });
          continue;
        }
        try {
          const authorizedFailedChatRetry = await authorizeFailedChatRunRetryWake(
            db,
            tx,
            {
              phase: "promotion",
              wakeupRequestId: row.id,
              companyId,
              agentId: row.agentId,
              issueId,
              contextSnapshot: candidate.deferredContextSeed,
            },
          );
          if (Object.hasOwn(candidate.payload, "runDetailRetryOfRunId")) {
            return { ...candidate, authorizedRunRetryId: authorizedFailedChatRetry ? null
              : await deferredRunRetrySource(tx, issueId, candidate) };
          }
          // The receipt stores a Retry, not a copy of the failed turn's
          // question. Resolve that input under the task lock, after the
          // intervening reply has been published. Leave other signals alone.
          const retry = task && (task.status === "done" || task.status === "cancelled" || task.conversationAgentId) &&
            task.originKind !== "chat_channel" &&
            row.reason === "task_retry" && !authorizedFailedChatRetry && !candidate.queuedCommentIds.length &&
            !candidate.deferredCommentIds.length && !candidate.payload.interactionId && await waitingPersonRetry(tx, row);
          if (retry && task) {
            const allowed = task.status !== "cancelled" && task.assigneeAgentId === row.agentId && !task.hiddenAt &&
              (!task.conversationAgentId || (task.conversationAgentId === row.agentId && task.conversationUserId === retry.actorId)) &&
              !await personStoppedRun(tx, { companyId, id: retry.sourceRunId }) && !await personStoppedRun(tx, run) &&
              await taskRetryMutationAllowed(tx, { companyId, issueId, actorId: retry.actorId, actorSource: retry.actorSource });
            const ids = allowed ? await personRetryOwedQuestionIds(tx, { companyId, issueId, agentId: row.agentId,
              sourceRunId: retry.sourceRunId, userId: retry.actorId, deferred: true }) : [];
            if (ids?.length === 0) {
              await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId,
                reason: allowed ? QUEUED_MESSAGES_DELIVERED_REASON : "Retry is no longer authorized", now: new Date() });
              continue;
            }
            // The regular comment path owns the claim, reopen and session
            // lookup. Don't replay the failed turn's reset or card context.
            if (ids) return { ...candidate, deferredCommentIds: ids, deferredContextSeed: withQueuedCommentIdsInRunContext({
              taskRetryRequestId: row.id, previousRunId: retry.sourceRunId, responsibleUserId: retry.actorId,
              carriedQuestionCommentIds: ids,
              ...(task.conversationAgentId ? { conversationSessionGeneration: task.conversationSessionGeneration } : {}),
            }, ids) };
          }
          const remaining = !authorizedFailedChatRetry && await remainingChatInput(tx, issueId, candidate);
          if (remaining) {
            // An independent card close must still be delivered, even with no person messages left.
            if (!remaining.ids.length && !remaining.carried.length && !candidate.preservesIndependentContinuation) {
              await this.cancelDeferredWake({ companyId, wakeId: row.id, agentId: row.agentId,
                reason: QUEUED_MESSAGES_DELIVERED_REASON, now: new Date() });
              continue;
            }
            const normalized = await this.normalizeDeferredWakeCommentIds({ companyId, wakeId: row.id,
              payload: remaining.payload, liveCommentIds: remaining.ids, now: new Date() });
            if (!normalized) continue;
            return { ...normalized, authorizedFailedChatRetry };
          }
          return { ...candidate, authorizedFailedChatRetry };
        } catch (error) {
          // Retire only a proven denial. Transient failures roll back this
          // transaction instead of discarding otherwise authorized work.
          if (
            !(error instanceof FailedChatRunRetryAuthorizationError) &&
            !(
              error instanceof HttpError &&
              error.status >= 400 &&
              error.status < 500
            )
          ) {
            throw error;
          }
          const now = new Date();
          await notifyStrandedAgentStatus(tx, { companyId, agentId: row.agentId });
          await notifyChatInboundWakeNotices(tx, { companyId, issueId });
          await tx
            .update(agentWakeupRequests)
            .set({
              status: "cancelled",
              finishedAt: now,
              error:
                "The exact failed chat request is no longer authorized. Send a new request in the current connected conversation.",
              updatedAt: now,
            })
            .where(
              and(
                eq(agentWakeupRequests.companyId, companyId),
                eq(agentWakeupRequests.id, row.id),
                eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
              ),
            );
        }
      }
    },

    async getQueuedCommentLiveness({ companyId, issueId, wakeAgentId, finishingRunId, finishingRunAgentId, queuedCommentIds, retainDeliveredCommentBindings }) {
      // Malformed ids (for example an 8-char short form written into a wake
      // payload) can never match a comment row, but Postgres rejects the whole
      // `inArray` statement on the first invalid uuid and blocks every queued
      // wake for the issue. Skip them up front so one bad id cannot take down
      // the batch; the liveness filters below already treat them as not live.
      const queryableCommentIds = queuedCommentIds
        .map((commentId) => commentId.trim())
        .filter((commentId) => isUuidLike(commentId));
      const rows = queryableCommentIds.length === 0 ? [] : await tx
        .select({ id: issueComments.id, deletedAt: issueComments.deletedAt, createdByRunId: issueComments.createdByRunId })
        .from(issueComments)
        .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, queryableCommentIds), currentConversationCommentCondition()));
      const targetsFinishingRunAgent = wakeAgentId === finishingRunAgentId;
      // Fork: a message that a person's Stop gave back to their input box after its wake was saved is theirs to send again.
      const returned = await returnedByPersonStop(tx, companyId, queryableCommentIds);
      const liveAndUnauthored = queryableCommentIds.filter((commentId) => {
        const row = rows.find((candidate) => candidate.id === commentId);
        return Boolean(row && !row.deletedAt && !returned.has(commentId.toLowerCase()) && (!targetsFinishingRunAgent || row.createdByRunId !== finishingRunId));
      });
      // Promoting a saved wake whose comments a completed run already
      // received would deliver them twice and can reopen finished work.
      const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: wakeAgentId,
        commentIds: liveAndUnauthored });
      const liveNonSelfCommentIds = retainDeliveredCommentBindings
        ? liveAndUnauthored
        : liveAndUnauthored.filter(commentId => !delivered.has(commentId));
      const containedSelfAuthoredComment = rows.some(
        (row) => targetsFinishingRunAgent && !row.deletedAt && row.createdByRunId === finishingRunId,
      );
      return { liveNonSelfCommentIds, containedSelfAuthoredComment, deliveredCommentIds: [...delivered] };
    },

    async cancelDeferredWake({ companyId, wakeId, agentId, reason, now, consumedByRunId }) {
      const [existing] = await tx
        .select({ payload: agentWakeupRequests.payload })
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.agentId, agentId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .limit(1);
      if (!existing) return false;
      const issueId = readNonEmptyString(parseObject(existing.payload).issueId);
      await notifyStrandedAgentStatus(tx, { companyId, agentId });
      await notifyChatInboundWakeNotices(tx, { companyId, ...(issueId ? { issueId } : {}) });
      const rows = await tx
        .update(agentWakeupRequests)
        // Cancellation frees the question-response key and lets the worker send the same answer again.
        .set(consumedByRunId
          ? { status: "coalesced", runId: consumedByRunId, finishedAt: now, error: null, updatedAt: now }
          : { status: "cancelled", finishedAt: now, error: reason, updatedAt: now })
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.agentId, agentId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .returning({ id: agentWakeupRequests.id });
      return rows.length > 0;
    },

    async normalizeDeferredWakeCommentIds({ companyId, wakeId, payload, liveCommentIds, now }) {
      const rows = await tx
        .update(agentWakeupRequests)
        .set({ payload: withQueuedCommentIdsInWakePayload(payload, liveCommentIds), updatedAt: now })
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .returning();
      const row = rows[0];
      return row ? toDeferredWakeCandidate(row) : null;
    },

    async failDeferredWake({ companyId, wakeId, agentId, now }) {
      const [existing] = await tx
        .select({ payload: agentWakeupRequests.payload })
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.agentId, agentId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .limit(1);
      if (!existing) return false;
      const issueId = readNonEmptyString(parseObject(existing.payload).issueId);
      await notifyStrandedAgentStatus(tx, { companyId, agentId });
      await notifyChatInboundWakeNotices(tx, { companyId, ...(issueId ? { issueId } : {}) });
      const rows = await tx
        .update(agentWakeupRequests)
        .set({
          status: "failed",
          finishedAt: now,
          error: "Deferred wake could not be promoted: agent is not invokable",
          updatedAt: now,
        })
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.agentId, agentId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .returning({ id: agentWakeupRequests.id });
      return rows.length > 0;
    },

    async handedBackInputRefusal({ companyId, issueId, agentId, wakeId, payload, activePauseHold }) {
      // Fork: a person stopped the task after an agent had given this direction. It starts nothing by itself.
      if (await overruledAgentDirectionWake(tx, { companyId, issueId, agentId, payload })) return "person_stopped_since";
      if (task && !activePauseHold) {
        const session = await savedInputSessionDecision(tx, task, agentId, payload, "release", wakeId);
        if (session === "wait") return "saved_session_unverified";
        if (session === "fresh") freshAfterHandback.add(wakeId);
      }
      const decision = handedBackDecision(wakeId, payload);
      if (!decision) return null;
      // A pause hold keeps handed-back input saved: it is not a verified interaction, and the pause must not cancel it.
      if (activePauseHold) return "pause_hold";
      const [current] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
      if (!current) return "task_missing";
      return await handedBackReceiptCurrent(tx, current, agentId, decision) ? null : "not_current";
    },

    async isHeldAfterRefusedReview(input) {
      const { heldAfterRefusedReview } = await import("../../../services/native-runtime/model-after-refusal.fork.js");
      return heldAfterRefusedReview(tx as unknown as Db, input);
    },

    async waitsForPerson(candidate) {
      if (!task || candidate.agentId !== task.assigneeAgentId || candidate.payload.mutation === EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION ||
          isPersonsStart(candidate.requestedByActorType, candidate.reason, candidate.wakeReason)) return false;
      return await refusedTaskAwaitsPerson(tx, task) && !await holdsPersonsMessage(tx, candidate.companyId, candidate.id);
    },

    async recheckSavedStoppedInput({ companyId, issueId, candidate, now }) {
      const [row] = await tx.select({ key: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, candidate.id)));
      if (!row?.key?.startsWith(STOPPED_PRE_PROVIDER_INPUT_KEY_PREFIX)) return candidate;
      const payload = await withoutWithdrawnSavedQuestion(tx as unknown as Db, { companyId, agentId: candidate.agentId, issueId,
        payload: candidate.payload });
      if (payload === candidate.payload) return candidate;
      if (!queuedCommentIdsFromWakePayload(payload).length) return "withdrawn";
      const [rewritten] = await tx.update(agentWakeupRequests)
        .set({ payload, source: "issue", triggerDetail: "comment", updatedAt: now })
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, candidate.id),
          eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS)))
        .returning();
      return rewritten ? toDeferredWakeCandidate(rewritten) : null;
    },

    async getPauseHoldFacts({ companyId, issueId, wakeAgentId, deferredContextSeed, requestedByActorType, requestedByActorId }) {
      const activePauseHold = await treeControlSvc.getActivePauseHoldGate(companyId, issueId);
      if (!activePauseHold) {
        return {
          activePauseHold: false,
          treeHoldInteractionWake: false,
          holdId: null,
          rootIssueId: null,
          mode: null,
          reason: null,
          releasePolicy: null,
        };
      }
      const treeHoldInteractionWake = await isVerifiedIssueTreeControlInteractionWake(tx, {
        companyId,
        issueId,
        agentId: wakeAgentId,
        contextSnapshot: deferredContextSeed,
        requestedByActorType,
        requestedByActorId,
      });
      return {
        activePauseHold: true,
        treeHoldInteractionWake,
        holdId: activePauseHold.holdId,
        rootIssueId: activePauseHold.rootIssueId,
        mode: activePauseHold.mode,
        reason: activePauseHold.reason,
        releasePolicy: activePauseHold.releasePolicy,
      };
    },

    async hasConsumedInteractionResponse(input) {
      return await hasConsumedInteractionResponse(tx, input) ||
        (task?.status === "blocked" && !input.parkedSource && await heardBlockedQuestion(tx, input));
    },

    async owedInteractionAnswer({ companyId, issueId, wakeId, actorId, payload }) {
      if (payload.mutation === "annotation_reaction") {
        // The finishing run may be an earlier message promoted ahead of the
        // question. Verify the saved holder and its original quota wait, not
        // the finishing run's retry chain.
        const context = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
        const { annotationCommentId, annotationThreadId, quotaQuestionHolderRunId } = payload;
        if (typeof quotaQuestionHolderRunId !== "string" || !isUuidLike(quotaQuestionHolderRunId) || !actorId ||
            payload.issueId !== issueId || payload.annotationReaction !== "question" ||
            typeof annotationCommentId !== "string" || !isUuidLike(annotationCommentId) ||
            typeof annotationThreadId !== "string" || !isUuidLike(annotationThreadId) ||
            context.issueId !== issueId || context.annotationReactionUserId !== actorId || context.annotationReaction !== "question" ||
            context.annotationCommentId !== annotationCommentId || context.annotationThreadId !== annotationThreadId) return null;
        const reaction = documentAnnotationCommentReactions;
        const comment = documentAnnotationComments;
        const wake = agentWakeupRequests;
        const holder = alias(heartbeatRuns, "quota_question_holder");
        const [pending] = await tx.select({ id: wake.id }).from(wake)
          .innerJoin(reaction, and(eq(reaction.companyId, companyId), eq(reaction.commentId, annotationCommentId),
            eq(reaction.actorType, "user"), eq(reaction.actorId, actorId), eq(reaction.reaction, "question"), isNull(reaction.removedAt),
            sql`${wake.idempotencyKey} = 'annotation-question-reaction:' || ${reaction.id}::text`))
          .innerJoin(comment, and(eq(comment.id, reaction.commentId), eq(comment.companyId, companyId),
            eq(comment.issueId, issueId), eq(comment.threadId, annotationThreadId)))
          .innerJoin(issues, and(eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.assigneeAgentId, run.agentId),
            sql`${wake.requestedAt} <= ${issues.completedAt}`))
          .innerJoin(holder, and(eq(holder.id, quotaQuestionHolderRunId), eq(holder.companyId, companyId),
            eq(holder.agentId, run.agentId), eq(holder.issueId, issueId), eq(holder.scheduledRetryReason, PROVIDER_LIMIT_WAIT_RETRY_REASON),
            sql`${wake.payload}->>'quotaQuestionHolderRunId' = ${holder.id}::text`))
          .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, holder.retryOfRunId), eq(heartbeatRuns.companyId, companyId),
            eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.errorCode, "provider_limit_wait"),
            sql`${heartbeatRuns.resultJson}#>>'{providerLimitWait,episodeRunId}' is not null`))
          .where(and(eq(wake.id, wakeId), eq(wake.companyId, companyId), eq(wake.agentId, run.agentId),
            eq(wake.status, DEFERRED_WAKE_STATUS), isNull(wake.runId), eq(wake.requestedByActorType, "user"),
            eq(wake.requestedByActorId, actorId))).for("update", { of: wake });
        return pending ? "question" : null;
      }
      const inSave = decidedInSave.has(wakeId);
      if (!inSave || parseObject(payload.executionWait).personAct !== true) {
        const response = await readQueuedInteractionResponse(tx as unknown as Db, companyId, issueId, payload);
        if (!response?.comment.authorUserId || (response.toolActionOutcome && (!inSave || response.comment.authorUserId !== actorId))) return null;
        const [task] = await tx.select({ completedAt: issues.completedAt }).from(issues)
          .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
        const answeredAt = new Date(response.comment.createdAt);
        if (!task || (task.completedAt && answeredAt.getTime() > task.completedAt.getTime())) return null;
      }
      // in_progress is refused while blockers are unresolved, and reopening would throw inside this drain.
      const readiness = await issuesSvc.getDependencyReadiness(issueId, tx);
      return readiness.unresolvedBlockerIssueIds.length > 0 ? "blocked" : "deliver";
    },

    async getCommentSelfAuthorship({ companyId, issueId, finishingRunId, commentIds, systemWakeId }) {
      const rows = await tx
        .select({
          id: issueComments.id,
          agentResume: systemWakeId ? sql<boolean>`exists (select 1 from ${agentWakeupRequests} receipt
            where receipt.company_id = ${companyId} and receipt.agent_id = ${run.agentId}
              and receipt.status = 'coalesced' and receipt.requested_by_actor_type = 'agent'
              and receipt.requested_by_actor_id = ${issueComments}.author_agent_id::text
              and receipt.payload->>'issueId' = ${issueId}
              and receipt.payload->>'coalescedIntoWakeupRequestId' = ${systemWakeId}
              and receipt.payload->>'commentId' = ${issueComments}.id::text
              and receipt.payload->'resumeIntent' = 'true'::jsonb)` : sql<boolean>`false`,
          createdByRunId: issueComments.createdByRunId, authorType: issueComments.authorType,
          authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId,
          derivedAuthorAgentId: issueComments.derivedAuthorAgentId, deletedAt: issueComments.deletedAt,
        })
        .from(issueComments)
        .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, commentIds)));
      return {
        ...(systemWakeId ? { agentResumeIds: rows.filter(row => row.agentResume && !row.deletedAt &&
          row.authorAgentId !== run.agentId && row.createdByRunId !== finishingRunId).map(row => row.id) } : {}),
        allSelfAuthored: rows.length > 0 && rows.every((row) => row.createdByRunId === finishingRunId),
        includesPersonComment: rows.some((row) => !row.deletedAt && row.authorUserId !== null && row.createdByRunId === null &&
          row.authorAgentId === null && row.derivedAuthorAgentId === null && (row.authorType === "user" || row.authorType === null)),
      };
    },

    async isWatcherCommentDuringFinishingRun({ companyId, issueId, finishingRunId, commentIds }) {
      if (run.companyId !== companyId || run.id !== finishingRunId || !run.startedAt) return false;
      const uniqueCommentIds = [...new Set(commentIds)];
      if (uniqueCommentIds.length === 0) return false;
      const [task] = await tx.select({ createdByAgentId: issues.createdByAgentId, parentId: issues.parentId })
        .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      if (!task) return false;
      const watchers = new Set<string>(task.createdByAgentId ? [task.createdByAgentId] : []);
      if (task.parentId) {
        const [parent] = await tx.select({ assigneeAgentId: issues.assigneeAgentId }).from(issues)
          .where(and(eq(issues.companyId, companyId), eq(issues.id, task.parentId)));
        if (parent?.assigneeAgentId) watchers.add(parent.assigneeAgentId);
      }
      watchers.delete(run.agentId);
      if (watchers.size === 0) return false;
      const comments = await tx.select({ authorType: issueComments.authorType, authorAgentId: issueComments.authorAgentId,
        authorUserId: issueComments.authorUserId, createdAt: issueComments.createdAt })
        .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
          inArray(issueComments.id, uniqueCommentIds), isNull(issueComments.deletedAt)));
      const startedAt = run.startedAt.getTime();
      return comments.length === uniqueCommentIds.length && comments.every((comment) =>
        // Older rows carry no author type; an agent author and no person is the same fact.
        (comment.authorType === "agent" || comment.authorType === null) &&
        comment.authorUserId === null && comment.authorAgentId !== null &&
        watchers.has(comment.authorAgentId) && comment.createdAt.getTime() >= startedAt);
    },

    async isCompletedDelegationMention({ companyId, issueId, finishingRunId, wakeAgentId, commentIds }) {
      if (
        run.companyId !== companyId || run.id !== finishingRunId ||
        readNonEmptyString(parseObject(run.contextSnapshot).issueId) !== issueId
      ) return false;
      const uniqueCommentIds = [...new Set(commentIds)];
      if (uniqueCommentIds.length === 0) return false;
      const parent = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, identifier: issues.identifier })
        .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)))
        .then((rows) => rows[0]);
      if (parent?.status !== "done" || parent.assigneeAgentId !== run.agentId) return false;

      const comments = await tx.select({ body: issueComments.body, createdByRunId: issueComments.createdByRunId,
        authorAgentId: issueComments.authorAgentId })
        .from(issueComments).where(and(
          eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
          inArray(issueComments.id, uniqueCommentIds), isNull(issueComments.deletedAt), currentConversationCommentCondition(),
        ));
      if (comments.length !== uniqueCommentIds.length || comments.some((comment) =>
        comment.createdByRunId !== run.id || (comment.authorAgentId !== null && comment.authorAgentId !== run.agentId)
      )) return false;
      const referencesByComment = comments.map((comment) => extractIssueReferenceIdentifiers(comment.body)
        .filter((identifier) => identifier !== parent.identifier));
      // A parent link is context; every other reference must identify the
      // single completed child. Never discard unrelated follow-up work.
      if (referencesByComment.some((references) => references.length !== 1)) return false;
      const identifiers = [...new Set(referencesByComment.flat())];
      const children = await tx.select({ identifier: issues.identifier, status: issues.status })
        .from(issues).where(and(
          eq(issues.companyId, companyId), eq(issues.parentId, issueId),
          eq(issues.assigneeAgentId, wakeAgentId), inArray(issues.identifier, identifiers),
        ));
      return referencesByComment.every((references) => {
        const referencedChildren = children.filter((child) => child.identifier !== null && references.includes(child.identifier));
        return referencedChildren.length === 1 && referencedChildren[0].status === "done";
      });
    },

    async skipAlreadyReportedChatWake({ companyId, issueId, wake, now }) {
      if (wake.authorizedFailedChatRetry || wake.queuedCommentIds.length > 0) return false;
      const reported = (wake.wakeReason ?? wake.reason) === CHAT_COMPLETION_WAKE_REASON
        ? await settleReportedChatCompletions(tx, { companyId, conversationId: issueId, agentId: wake.agentId })
        : Boolean(await earlierDeclinedOutcomeReply(tx, { companyId, issueId, agentId: wake.agentId, payload: wake.payload }));
      if (!reported) return false;
      await notifyStrandedAgentStatus(tx, { companyId, agentId: wake.agentId });
      await notifyChatInboundWakeNotices(tx, { companyId, issueId });
      const rows = await tx.update(agentWakeupRequests)
        .set({ status: "skipped", finishedAt: now, error: ALREADY_REPORTED_WAKE_REASON, updatedAt: now })
        .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.agentId, wake.agentId),
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS)))
        .returning({ id: agentWakeupRequests.id });
      return rows.length > 0;
    },

    async isCompletedOnboardingHandoffWake(input) {
      return isCompletedOnboardingHandoffWake(tx, input);
    },

    async resumeConsumedInteractionIssue({ companyId, issueId, agentId }) {
      const [issue] = await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
      if (!issue) return null;
      // Match answer-continuation admission without reclaiming a terminal run.
      const updated = await issuesSvc.checkout(issueId, agentId, ["in_review"], null);
      return toIssueSnapshot(updated as unknown as IssueRow);
    },

    async reopenIssue({ companyId, issueId, status = "todo" }) {
      const updated = await issuesSvc.updateForCompany(issueId, companyId, { status, executionState: null }, tx);
      return updated ? toIssueSnapshot(updated as unknown as IssueRow) : null;
    },

    async claimDeferredWakeForPromotion({ companyId, wakeId, now }) {
      // A comment still waiting at Stop has no provider handback receipt. Bind this promotion
      // to the releasing run, not a guessed predecessor or a caller-supplied context field.
      const stop = parseObject(run.resultJson?.personStop);
      const afterStop = run.runtimeMode === "native" && typeof stop.requestedAt === "string" && typeof stop.userId === "string";
      const claimed = await tx
        .update(agentWakeupRequests)
        .set({
          status: "queued",
          reason: "issue_execution_promoted",
          payload: sql`case when ${afterStop} and ${agentWakeupRequests.requestedByActorType} = 'user'
            and ${agentWakeupRequests.requestedByActorId} <> ${afterStop ? stop.userId : null}::text
            then ${agentWakeupRequests.payload} || jsonb_build_object('promotedAfterPersonStopRunId', ${run.id}::text)
            when ${agentWakeupRequests.payload} ? 'promotedAfterPersonStopRunId'
            then ${agentWakeupRequests.payload} - 'promotedAfterPersonStopRunId' else ${agentWakeupRequests.payload} end`,
          claimedAt: null,
          finishedAt: null,
          error: null,
          updatedAt: now,
        })
        .where(
          and(
            eq(agentWakeupRequests.id, wakeId),
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .returning({ id: agentWakeupRequests.id });
      return claimed.length > 0;
    },

    async finalizePromotedWake(input) {
      await notifyChatRunMilestones(tx, { companyId: input.companyId, issueId: input.issue.id });
      const receivingRunId = randomUUID();
      if (freshAfterHandback.has(input.wakeId)) input.contextSnapshot.forceFreshSession = true;
      // Fork: a message that waited in a chat takes along what fallen starts were given, as one that comes after the fall does. The run that ended just
      // before needn't be one of them: it can be a report that ended well, and this message's own good turn then ends every later search.
      const commentId = readNonEmptyString(input.contextSnapshot.wakeCommentId);
      if (commentId && input.responsibleUserId && input.issue.conversationAgentId) {
        const { broughtToWaitingMessage } = await import("../../../services/heartbeat/restart-interrupted-turn.js"), own = queuedCommentIdsFromRunContext(input.contextSnapshot);
        const brought = await broughtToWaitingMessage(tx, { companyId: input.companyId, issueId: input.issue.id, agentId: input.deferredAgent.id, userId: input.responsibleUserId, commentId });
        if (brought.length) {
          const ids = [...new Set([...brought, ...(own.length ? own : [commentId])])];
          Object.assign(input.contextSnapshot, withQueuedCommentIdsInRunContext(input.contextSnapshot, ids), { carriedQuestionCommentIds: brought });
          // The request keeps all else that it says: what the agent may do in this run is read from it (owner-chat-instruction-authority.ts).
          const [saved] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, input.wakeId));
          await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(saved?.payload, ids, { preserveSource: true }) }).where(eq(agentWakeupRequests.id, input.wakeId));
        }
      }
      await bindSavedInputContinuation(tx, { companyId: input.companyId, issueId: input.issue.id, agentId: input.deferredAgent.id,
        wakeId: input.wakeId, receivingRunId, context: input.contextSnapshot });
      await notifyQueuedRunDispatch(tx, {
        companyId: input.deferredAgent.companyId,
        agentId: input.deferredAgent.id,
        issueId: input.issue.id,
      });
      // The promoted question is a new turn, not another retry. Keep the
      // author boundary from its saved quota receipt without inheriting the
      // holder's retry chain or trusting a flag in the incoming context.
      const holderId = input.payload.quotaQuestionHolderRunId;
      const quotaQuestion = input.payload.mutation === "annotation_reaction" &&
        input.contextSnapshot.annotationReaction === "question" && typeof holderId === "string" && isUuidLike(holderId);
      // Only the settled-hold release can authorize a checked dependency continuation.
      delete input.contextSnapshot.settledDependencyDecision;
      delete input.contextSnapshot.savedPersonDecision;
      // Fork: deferred input never inherits the automatic carrier's authority.
      delete input.contextSnapshot.recordedContinuationDecision;
      const decision = decisions.get(input.wakeId);
      if (decision) input.contextSnapshot[decision.kind === "dependency" ? "settledDependencyDecision" : "savedPersonDecision"] = decision;
      await scopeWaitingAnswer(tx, { companyId: input.companyId, issueId: input.issue.id,
        agentId: input.deferredAgent.id, context: input.contextSnapshot });
      // Fork: a comment that was saved while the turn before still worked may meet a blocker which that turn put there.
      // Its run gets the same mark as one that arrives now (heartbeat/queue.ts): an answer, not the blocked work.
      if (allowsIssueInteractionWake(input.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)) {
        const { isDependencyReady, unresolvedBlockerIssueIds, unresolvedBlockerCount } = await issuesSvc.getDependencyReadiness(input.issue.id, tx);
        if (!isDependencyReady) Object.assign(input.contextSnapshot,
          { dependencyBlockedInteraction: true, unresolvedBlockerIssueIds, unresolvedBlockerCount });
      }
      const newRun = await insertIssueRun(tx, {
        id: receivingRunId,
        companyId: input.deferredAgent.companyId,
        agentId: input.deferredAgent.id,
        invocationSource: input.source,
        triggerDetail: input.triggerDetail,
        status: "queued",
        wakeupRequestId: input.wakeId,
        retryOfRunId: input.authorizedFailedChatRetry
          ? readNonEmptyString(input.contextSnapshot.retryOfRunId)
          : input.authorizedRunRetryId ?? null,
        contextSnapshot: input.contextSnapshot,
        ...(quotaQuestion ? { resultJson: sql`(select '{"quotaInputHeld":true}'::jsonb
          from ${agentWakeupRequests} w join ${heartbeatRuns} h on h.id = ${holderId}
          join ${heartbeatRuns} prior on prior.id = h.retry_of_run_id
          where w.id = ${input.wakeId} and w.company_id = ${input.companyId} and w.agent_id = ${input.deferredAgent.id}
            and w.idempotency_key like 'annotation-question-reaction:%' and w.payload->>'quotaQuestionHolderRunId' = h.id::text
            and h.company_id = w.company_id and h.agent_id = w.agent_id and h.issue_id = ${input.issue.id}
            and h.scheduled_retry_reason = ${PROVIDER_LIMIT_WAIT_RETRY_REASON}
            and prior.company_id = h.company_id and prior.agent_id = h.agent_id and prior.issue_id = h.issue_id
            and prior.result_json#>>'{providerLimitWait,episodeRunId}' is not null)` } : {}),
        responsibleUserId: input.responsibleUserId,
        sessionIdBefore: input.sessionBefore,
        continuationAttempt: readContinuationAttempt(input.contextSnapshot.livenessContinuationAttempt),
      }, input.answerContinuation);

      if (run.status === "failed" && !input.issue.conversationAgentId) await carrySavedStarts(tx, newRun, input.issue.id);

      // `claimDeferredWakeForPromotion` already moved this row off
      // `deferred_issue_execution` inside this same transaction, so no
      // concurrent claimer can still match that guard; this extra `runId is
      // null` guard only protects against writing the link twice.
      await tx
        .update(agentWakeupRequests)
        .set({ runId: newRun.id, updatedAt: input.now })
        .where(
          and(
            eq(agentWakeupRequests.id, input.wakeId),
            eq(agentWakeupRequests.companyId, input.companyId),
            isNull(agentWakeupRequests.runId),
          ),
        );
      await carryPermissionToNextRun(tx, { companyId: input.companyId, issueId: input.issue.id, runId: newRun.id });

      // Promoted mention wakes are issue-scoped, not issue ownership
      // transfers. The lock-clearing step earlier in this transaction
      // already set `executionRunId` to null for this issue, so the `is
      // null` guard only protects against taking the lock twice.
      await tx
        .update(issues)
        .set({
          executionRunId: newRun.id,
          executionAgentNameKey: normalizeAgentNameKey(input.deferredAgent.name),
          executionLockedAt: input.now,
          updatedAt: input.now,
        })
        .where(
          and(
            eq(issues.id, input.issue.id),
            eq(issues.companyId, input.companyId),
            eq(issues.assigneeAgentId, input.deferredAgent.id),
            isNull(issues.executionRunId),
          ),
        );

      // A stopped run's undelivered pre-provider input is the next turn's input. When another person's saved wake
      // won this release, keep that input as its own saved wake for its author behind the promoted run so it is
      // not lost with the finishing run and never merges into the other person's promoted run.
      const [promotedWake] = await tx.select({
        requestedByActorType: agentWakeupRequests.requestedByActorType,
        requestedByActorId: agentWakeupRequests.requestedByActorId,
      }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, input.companyId),
        eq(agentWakeupRequests.id, input.wakeId),
      )).limit(1);
      if (promotedWake?.requestedByActorType === "user" && promotedWake.requestedByActorId) {
        const [stopped] = await tx.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.id, input.finishingRun.id),
        )).limit(1);
        if (stopped) {
          await saveStoppedPreProviderInputForAuthor(tx as unknown as Db, {
            run: stopped, issueId: input.issue.id,
            promotedByUserId: promotedWake.requestedByActorId, now: input.now,
          });
        }
      }

      return toRunSummary(newRun);
    },

    async hasExistingExecutionPath({ companyId, issueId, excludeRunId, agentId }) {
      const row = await tx
        .select({ id: heartbeatRuns.id })
        .from(heartbeatRuns)
        .where(
          and(
            eq(heartbeatRuns.companyId, companyId),
            inArray(heartbeatRuns.status, [...EXECUTION_PATH_HEARTBEAT_RUN_STATUSES]),
            sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
            sql`${heartbeatRuns.id} <> ${excludeRunId}`,
            agentId ? eq(heartbeatRuns.agentId, agentId) : sql`true`,
          ),
        )
        .limit(1)
        .then((rows) => rows[0] ?? null);
      if (row || await owesRunAfterStall(tx, companyId, excludeRunId)) return true;
      // The worker admits the retry after release. Between commit and admission its
      // durable wake, not yet a heartbeat run, owns this failed turn's next step.
      if (run.runtimeMode !== "native" || run.status !== "failed" || run.id !== excludeRunId ||
          run.nativeIssueId !== issueId || (agentId && agentId !== run.agentId)) return false;
      const intents = await nativeStatusRetryIntents(tx, { companyId, issueId, agentId: run.agentId, sourceRunIds: [run.id] });
      return intents.some(intent => !intent.runId && (intent.status === "queued" || intent.status === "claimed"));
    },

    async hasPendingWakeInteraction({ companyId, issueId }) {
      return hasPendingWakeInteraction(tx, companyId, issueId);
    },

    async hasExplicitBlockerPath({ companyId, issueId }) {
      const row = await tx
        .select({ issueId: issueRelations.issueId })
        .from(issueRelations)
        .innerJoin(issues, eq(issueRelations.issueId, issues.id))
        .where(
          and(
            eq(issueRelations.companyId, companyId),
            eq(issueRelations.relatedIssueId, issueId),
            eq(issueRelations.type, "blocks"),
            eq(issues.companyId, companyId),
            notInArray(issues.status, ["done", "cancelled"]),
            isNull(issues.hiddenAt),
          ),
        )
        .limit(1)
        .then((rows) => rows[0] ?? null);
      return row !== null;
    },

    async isAutomaticRecoverySuppressedByPauseHold({ companyId, issueId }) {
      return isAutomaticRecoverySuppressedByPauseHold(tx, companyId, issueId, treeControlSvc);
    },

    async isImmediateRecoverySourceBlocked({ companyId, runId }) {
      if (companyId !== run.companyId || runId !== run.id) {
        throw new Error(
          "wake-queue: recovery source does not match the locked execution",
        );
      }
      const failedChatRequestOwner = run.wakeupRequestId
        ? await tx
            .select({ id: chatActions.id })
            .from(chatActions)
            .where(
              and(
                eq(chatActions.id, run.wakeupRequestId),
                eq(chatActions.companyId, run.companyId),
                inArray(chatActions.kind, ["inbound_wakeup", "failed_run_retry"]),
              ),
            )
            .limit(1)
            .then((rows) => rows[0] ?? null)
        : null;
      return (
        run.errorCode === "chat_failed_run_retry_not_authorized" ||
        classifyContinuationFailure(run).kind === "non_retryable" ||
        (Boolean(failedChatRequestOwner) && !await cancelledAutomaticReview(tx, run))
      );
    },

    async queueReviewParticipantRecoveryRun({ companyId, issue, finishingRun, recoveryAgent, sessionBefore, now }) {
      await notifyStatusCardIssueChange(tx, companyId);
      const executionState = parseIssueExecutionState(issue.executionState);
      const wakeupRequest = await tx
        .insert(agentWakeupRequests)
        .values({
          companyId,
          agentId: recoveryAgent.id,
          source: "automation",
          triggerDetail: "system",
          reason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
          payload: withRecoveryContext(
            {
              issueId: issue.id,
              retryOfRunId: finishingRun.id,
              retryReason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
              currentStageId: executionState?.currentStageId ?? null,
              currentStageType: executionState?.currentStageType ?? null,
            },
            "normal_model",
          ),
          status: "queued",
          requestedByActorType: "system",
          requestedByActorId: null,
          updatedAt: now,
        })
        .returning()
        .then((rows) => rows[0]);

      await notifyRunDispatch(tx, { companyId, agentId: recoveryAgent.id, issueId: issue.id });
      const queuedRun = await tx
        .insert(heartbeatRuns)
        .values({
          companyId,
          agentId: recoveryAgent.id,
          invocationSource: "automation",
          triggerDetail: "system",
          status: "queued",
          wakeupRequestId: wakeupRequest.id,
          contextSnapshot: withRecoveryContext(
            {
              issueId: issue.id,
              taskId: issue.id,
              wakeReason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
              retryReason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
              source: "issue.execution_review_recovery",
              retryOfRunId: finishingRun.id,
              currentStageId: executionState?.currentStageId ?? null,
              currentStageType: executionState?.currentStageType ?? null,
              reviewRecoveryInstruction:
                "The previous reviewer run ended while this execution-review stage was still pending. Submit the review decision now, or mark the issue blocked with the exact unblock action.",
            },
            "normal_model",
          ),
          sessionIdBefore: sessionBefore,
          retryOfRunId: finishingRun.id,
          updatedAt: now,
        })
        .returning()
        .then((rows) => rows[0]);
      await answerCustody.inherit(tx, { companyId, issueId: issue.id, agentId: recoveryAgent.id, runId: queuedRun.id }, finishingRun.id);

      await tx
        .update(agentWakeupRequests)
        .set({ runId: queuedRun.id, updatedAt: now })
        .where(and(eq(agentWakeupRequests.id, wakeupRequest.id), eq(agentWakeupRequests.companyId, companyId)));

      await tx
        .update(issues)
        .set({
          executionRunId: queuedRun.id,
          executionAgentNameKey: normalizeAgentNameKey(recoveryAgent.name),
          executionLockedAt: now,
          updatedAt: now,
        })
        .where(and(eq(issues.id, issue.id), eq(issues.companyId, companyId)));

      return toRunSummary(queuedRun);
    },

    async queueImmediateRecoveryRun({
      companyId,
      issue,
      finishingRun,
      recoveryAgent,
      reason,
      contextSnapshot,
      responsibleUserId,
      sessionBefore,
      now,
    }) {
      await notifyChatRunMilestones(tx, { companyId, issueId: issue.id });
      // A run stopped before provider work never delivered the person's input it held. The recovery is its next turn.
      const [stopped] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.id, finishingRun.id), eq(heartbeatRuns.agentId, recoveryAgent.id)));
      const carried = stopped ? await undeliveredPreProviderInput(tx as unknown as Db, { run: stopped, issueId: issue.id }) : {};
      // The carried input belongs to one person; the marker keeps another person's input out of this run.
      const held = carriesInput(carried);
      if (held) contextSnapshot = { ...contextSnapshot, ...carried };
      const wakeupRequest = await tx
        .insert(agentWakeupRequests)
        .values({
          companyId,
          agentId: recoveryAgent.id,
          source: "automation",
          triggerDetail: "system",
          reason,
          payload: withRecoveryContext({ issueId: issue.id, retryOfRunId: finishingRun.id }, "normal_model"),
          status: "queued",
          requestedByActorType: "system",
          requestedByActorId: null,
          updatedAt: now,
        })
        .returning()
        .then((rows) => rows[0]);

      await notifyRunDispatch(tx, { companyId, agentId: recoveryAgent.id, issueId: issue.id });
      const queuedRun = await tx
        .insert(heartbeatRuns)
        .values({
          companyId,
          agentId: recoveryAgent.id,
          invocationSource: "automation",
          triggerDetail: "system",
          status: "queued",
          wakeupRequestId: wakeupRequest.id,
          contextSnapshot,
          ...(held ? { resultJson: { ...QUOTA_INPUT_HELD } } : {}),
          responsibleUserId,
          sessionIdBefore: sessionBefore,
          retryOfRunId: finishingRun.id,
          updatedAt: now,
        })
        .returning()
        .then((rows) => rows[0]);
      await answerCustody.inherit(tx, { companyId, issueId: issue.id, agentId: recoveryAgent.id, runId: queuedRun.id }, finishingRun.id);

      await tx
        .update(agentWakeupRequests)
        .set({ runId: queuedRun.id, updatedAt: now })
        .where(and(eq(agentWakeupRequests.id, wakeupRequest.id), eq(agentWakeupRequests.companyId, companyId)));

      await tx
        .update(issues)
        .set({
          executionRunId: queuedRun.id,
          executionAgentNameKey: normalizeAgentNameKey(recoveryAgent.name),
          executionLockedAt: now,
          updatedAt: now,
        })
        .where(and(eq(issues.id, issue.id), eq(issues.companyId, companyId)));

      return toRunSummary(queuedRun);
    },
  };
}

const RETRYABLE_FAILED_STATUSES = ["failed", "timed_out", "interrupted"];
const RUN_STOP_RESULT_KEYS = ["personStop", "cancellation", "startupCancellation", "nativeCancellation", "executionCancellation"];
async function ownRetryTheDrainPromotes(tx: Db, deps: WakeQueuePostgresAdapterDeps, db: Db, run: ReleaseRun,
  issue: IssueRow, isolationPending: boolean): Promise<string | null> {
  if (run.runtimeMode !== "native" || !RETRYABLE_FAILED_STATUSES.includes(run.status) || isolationPending
    || issue.assigneeAgentId !== run.agentId || ["done", "cancelled"].includes(issue.status)
    || isAcknowledgedNativeStop(run) || isAcknowledgedNativeReassignmentStop(run) || isGovernancePauseStop(run)
    || RUN_STOP_RESULT_KEYS.some(key => run.resultJson?.[key] !== undefined)) return null;
  const own = await unstartedNativeStatusRetryWhere(tx, { companyId: run.companyId, issueId: issue.id, agentId: run.agentId,
    sourceRunIds: [run.id] });
  const parked = own ? await tx.select({ id: agentWakeupRequests.id, own: sql<boolean>`coalesce(${own}, false)`,
    actor: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`)).limit(2) : [];
  const w = parked.length === 1 && parked[0]!.own && parked[0]!.actor?.startsWith("native-status-wake-dispatch:") ? parked[0]! : null;
  if (!w) return null;
  const [held] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
    or(inArray(issueRecoveryActions.status, ["active", "escalated"]),
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'runId' = ${run.id}`))).limit(1);
  if (held || await getExecutionBlocker(tx, issue.companyId, issue.id)) return null;
  const agent = await buildTransaction(tx, deps, db, run).findInvokableAgent({ companyId: run.companyId, agentId: run.agentId });
  if (agent?.invokable !== true || await issueTreeControlService(tx).getActivePauseHoldGate(run.companyId, issue.id)) return null;
  if ((await resolveChatOriginPublicationBindings(tx, run.companyId, issue.id, run.id)).length) return null;
  return await personStoppedRun(tx, run) ? null : w.id;
}

async function hasSettledDependencySource(tx: Db, wake: typeof agentWakeupRequests.$inferSelect, issueId: string, sourceId: string | null) {
  // Match the original PostgreSQL timestamp, including its sub-millisecond
  // precision. Even ambiguous older waits must not escape via a later drain.
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, wake.companyId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.agentId, wake.agentId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`))))
    .where(and(eq(issueRecoveryActions.companyId, wake.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["resolved", "cancelled"]),
      sourceId ? sql`${heartbeatRuns.id}::text = ${sourceId}` : sql`exists (select 1 from agent_wakeup_requests original
        where original.id = ${wake.id} and original.company_id = ${wake.companyId}
          and original.requested_at between ${heartbeatRuns.createdAt} and ${heartbeatRuns.finishedAt})`,
    )).limit(1);
  return !!hold;
}

/** The exact hold recorded for this run has settled, no other hold is open on the task, and the run's
 * finalization (if any) has ended: nothing still owns the run's execution. */
async function recoveryHoldSettledForRun(tx: Db, input: { companyId: string; issueId: string; runId: string; holdId: string }) {
  const [settled] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.holdId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), inArray(issueRecoveryActions.status, ["resolved", "cancelled"]),
    sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') = ${input.runId}`)).limit(1);
  if (!settled) return false;
  const [open] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    inArray(issueRecoveryActions.status, ["active", "escalated"]))).limit(1);
  if (open) return false;
  const [unfinished] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId),
    notInArray(nativeRunFinalizations.phase, [...FINISHED_COORDINATOR_PHASES]))).limit(1);
  return !unfinished;
}

/** The dependency may finish before a hold exists. Both discovery and the locked
 * release require the original owner and decision. For pre-stamp receipts only,
 * require one possible source and no later block. */
function dependencyWaitedOnRun(runId: SQL | string) {
  const stamp = sql`${agentWakeupRequests.payload}->'dependencyWait'`;
  return sql`(${agentWakeupRequests.source} = 'automation' and ${agentWakeupRequests.reason} = 'issue_execution_deferred'
    and ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' = ${ISSUE_BLOCKERS_RESOLVED_WAKE_REASON}
    and ${agentWakeupRequests.payload}->'executionWait' is null and ${agentWakeupRequests.runId} is null
    and exists (select 1 from heartbeat_runs source
      where source.company_id = ${agentWakeupRequests.companyId} and source.id = ${canonicalExecutionUuid(sql`${runId}::text`)}
        and source.native_issue_id::text = ${agentWakeupRequests.payload}->>'issueId'
        and source.agent_id = ${agentWakeupRequests.agentId} and source.runtime_mode = 'native'
        and source.status in ('failed', 'cancelled', 'interrupted', 'timed_out')
        and ${agentWakeupRequests.requestedAt} between source.created_at and source.finished_at
        and ${issues.status} in ('todo', 'in_progress', 'blocked')
        and (${issues.unblockDescriptor} is null or (${issues.status} = 'blocked'
          and ${issues.unblockDescriptor}#>>'{owner,agentId}' = source.agent_id::text
          and exists (select 1 from status_decisions decision
            where decision.company_id = source.company_id and decision.issue_id = source.native_issue_id
              and decision.id = ${issues.lastStatusDecisionId} and decision.application_state = 'applied'
              and decision.reason_code = 'durable_dependency_blocker_bound' and decision.to_status = 'blocked'
              and decision.decision_json->>'projectedStatusVersion' = ${issues.statusVersion}::text)))
        -- Resolving a sibling as blocked need not change the task version.
        and not exists (select 1 from issue_recovery_actions kept where kept.company_id = source.company_id
          and kept.source_issue_id = source.native_issue_id
          and coalesce(kept.evidence->>'runId', kept.evidence->>'sourceRunId') = source.id::text
          and ((kept.status = 'resolved' and kept.outcome = 'blocked')
            or kept.evidence#>>'{completedTurnCleanupSettlement,blockedStatus}' = 'not_owned'))
        and case when ${stamp} is not null then ${stamp}->>'runId' = source.id::text
          and ${stamp} ? 'lastStatusDecisionId' and (
          (${stamp}->>'statusVersion' = ${issues.statusVersion}::text
            and ${stamp}->>'lastStatusDecisionId' is not distinct from ${issues.lastStatusDecisionId}::text)
          or (${issues.status} = 'blocked' and exists (select 1 from issue_recovery_actions owned
            where owned.company_id = source.company_id and owned.source_issue_id = source.native_issue_id
              and owned.status in ('resolved', 'cancelled') and owned.evidence->>'runId' = source.id::text
              and owned.evidence#>>'{nativeFailureBlock,runId}' = source.id::text
              and owned.evidence#>>'{nativeFailureBlock,statusVersion}' = ${issues.statusVersion}::text
              and owned.evidence#>>'{completedTurnCleanupSettlement,blockedStatus}' = 'dependency_wait')))
        else (${issues.blockedTransitionAt} is null or ${issues.blockedTransitionAt} <= ${agentWakeupRequests.createdAt})
          and not exists (select 1 from heartbeat_runs other where other.company_id = source.company_id
            and other.id <> source.id and (other.context_snapshot->>'issueId' = source.native_issue_id::text
              or other.native_issue_id = source.native_issue_id or other.issue_id = source.native_issue_id)
            and other.created_at <= ${agentWakeupRequests.requestedAt}
            and (other.finished_at is null or other.finished_at >= ${agentWakeupRequests.requestedAt}))
          and not exists (select 1 from status_decisions later where later.company_id = source.company_id
            and later.issue_id = source.native_issue_id and later.to_status = 'blocked'
            and later.application_state = 'applied' and later.applied_at > ${agentWakeupRequests.createdAt})
          and not exists (select 1 from activity_log change where change.company_id = source.company_id
            and change.entity_type = 'issue' and change.entity_id = source.native_issue_id::text
            and change.created_at > ${agentWakeupRequests.createdAt} and (change.action = 'kept_task_blocked'
              or change.details->>'status' = 'blocked' or change.details->>'toStatus' = 'blocked'
              or change.details#>>'{changes,status,to}' = 'blocked')) end
        and coalesce(source.error_code, '') not in ('operator_interrupted', 'agent_paused')
        and not (coalesce(source.result_json, '{}'::jsonb) ?| array['personStop', 'cancellation', 'startupCancellation',
          'nativeCancellation', 'executionCancellation', 'cancelledByActorType', 'cancelledByUserId', 'operatorInterrupted',
          'treeHoldTurnStop', 'pauseTurnStop', 'reassignmentStopRequested'])
        and not exists (select 1 from person_stop_receipts stop where stop.run_id = source.id)))`;
}

/** The wait names the hold, the dependency waited behind its run, or a status decision of that run scheduled the retry. */
export function waitedOnSettledHoldSql(holdId: SQL | string, runId: SQL | string) {
  return sql`(${agentWakeupRequests.payload}->'executionWait'->>'recoveryActionId' = ${holdId}::text
    or ${dependencyWaitedOnRun(runId)}
    or (${agentWakeupRequests.payload}->'executionWait' is null
      and ${agentWakeupRequests.requestedByActorId} like 'native-status-wake-dispatch:%'
      and exists (select 1 from status_decisions retry_decision
        inner join status_decision_effects retry_effect on retry_effect.company_id = retry_decision.company_id
          and retry_effect.issue_id = retry_decision.issue_id and retry_effect.decision_id = retry_decision.id
        where retry_decision.company_id = ${agentWakeupRequests.companyId}
          and retry_decision.issue_id = ${canonicalExecutionUuid(sql`${agentWakeupRequests.payload}->>'issueId'`)}
          and retry_decision.run_id::text = ${runId}::text
          and retry_effect.effect_kind = 'schedule_retry' and retry_effect.target_type = 'agent_wakeup_request'
          and retry_effect.target_id = substr(${agentWakeupRequests.requestedByActorId}, ${"native-status-wake-dispatch:".length + 1})
          and ${agentWakeupRequests.idempotencyKey} = 'native-status:' || retry_decision.id::text || ':retry')))`;
}

/** The owner's saved wakes that waited behind the settled hold, in dispatch order, up to the first saved request
 * that did not (a person's or a linked chat's, or any other wait): that one keeps its place and its own path. A
 * person's request that waits as "owner changed" has no such path (nothing re-admits that wait), so it never holds
 * the others back: it stays saved and untouched, and the wakes behind it proceed. */
async function wakesWaitingOnSettledHold(tx: Db, input: { companyId: string; issueId: string; runId: string; holdId: string }) {
  const rows = await tx.select({ id: agentWakeupRequests.id,
    owned: sql<boolean>`(coalesce(${agentWakeupRequests.requestedByActorType}, '') <> 'user' or (${savedActSql}
        and exists (select 1 from ${issueRecoveryActions} where ${issueRecoveryActions.companyId} = ${input.companyId}
          and ${issueRecoveryActions.id} = ${input.holdId} and ${saveHoldSql})))
      and coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'
      and ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null
      and ${waitedOnSettledHoldSql(input.holdId, input.runId)}`,
    withoutResumer: sql<boolean>`coalesce(${agentWakeupRequests.requestedByActorType}, '') = 'user'
      and ${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'source_unavailable'
      and coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'
      and coalesce(${agentWakeupRequests.reason}, '') <> 'task_retry'
      and ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null` })
    .from(agentWakeupRequests).innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId),
      sql`${issues.id}::text = ${agentWakeupRequests.payload}->>'issueId'`, eq(issues.assigneeAgentId, agentWakeupRequests.agentId)))
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`))
    .orderBy(...wakeDispatchOrder);
  const owned: string[] = [];
  for (const row of rows) {
    if (row.owned) owned.push(row.id);
    else if (!row.withoutResumer) break;
  }
  return owned;
}

async function recordNativeTerminalRecoveryIfNeeded(
  tx: Db, run: ReleaseRun, issue: IssueRow, now: Date, acknowledgedNativeStop: boolean,
): Promise<boolean> {
  const applies =
    run.runtimeMode === "native" &&
    ["failed", "timed_out", "interrupted", "cancelled"].includes(run.status) &&
    issue.assigneeAgentId === run.agentId &&
    !["done", "cancelled"].includes(issue.status);
  if (!applies || acknowledgedNativeStop || isAcknowledgedNativeReassignmentStop(run)) return false;
  // Fork: a continuation withdrawn for waiting input before its turn is no incident. The input's own run goes on (cap-start.fork.ts).
  if (run.errorCode === CAP_START_REFUSED && issue.status === "in_progress" && run.resultJson?.firstTurnDispatchCommitted !== true) return false;
  // Fork: the same Stop, only so early that there was nothing to deliver it to.
  if (await personStoppedBeforeRunner(tx, run)) return false;
  // Nor is a chat's start whose message was answered from the alarm's task (alarm-answer.fork.ts).
  if (run.errorCode === ANSWERED_FROM_ALARM) return false;
  // A stale automatic start that never reserved a turn cannot replace the
  // person's newer decision with a reconciliation hold during release.
  if (run.resultJson?.firstTurnDispatchCommitted !== true && !automaticTurnStillOwned(issue, run)) return true;
  // A committed task decision stands. A cancellation receipt alone still needs explicit new input.
  const [committed] = await tx.select({ runOnly: runOnlyCancellationCondition(tx) }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, issue.companyId), eq(nativeRunFinalizations.runId, run.id),
      eq(nativeRunFinalizations.phase, "committed")));
  if (committed && !committed.runOnly) return false;
  // A zero-provider-work pre-dispatch failure whose retry was intentionally
  // suppressed by an active task-level wait (pending response/approval, pause,
  // dependencies, or review) has no work to reconcile and must not overwrite
  // the task's waiting status to `blocked`.
  if (isVerifiedPreDispatchTaskWaitRun(run)) return false;
  // Fork: the system stopped this review for a newer version. Once its Runner is proven stopped there is nothing to hold.
  // Until then the hold is the system's and the task keeps its status (superseded-review-stop.ts clears the hold).
  const supersededReview = isSupersededReviewStop(run);
  if (supersededReview && await supersededReviewStopProven(tx, run)) return false;
  // A pause's stop is intentional: the task keeps its status and resuming
  // continues it. It is never a reconciliation incident with no control. A
  // termination that replaced the pause shares its stop reason, so the agent
  // must still be pausable, not terminating or terminated.
  if (isGovernancePauseStop(run)) {
    const [agent] = await tx.select({ lifecycleState: agents.lifecycleState }).from(agents)
      .where(and(eq(agents.id, run.agentId), eq(agents.companyId, issue.companyId)));
    if (agent && !["terminating", "cleaning_up", "terminated", "rejected"].includes(agent.lifecycleState)) return false;
  }
  if (await hasActiveAcceptedNativeSuccessResult(tx, { companyId: issue.companyId, issueId: issue.id, runId: run.id })) {
    return false;
  }

  // A resolved workspace hold can also match the query below. Only this run's active
  // watchdog authorizes leaving the status alone while the system resumes the session.
  if (run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE) {
    const [watchdog] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
      eq(issueRecoveryActions.returnOwnerAgentId, run.agentId), systemHeldProviderCrashCondition(),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`)).limit(1);
    if (watchdog) return true;
  }
  const existing = await tx
    .select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence, ownerType: issueRecoveryActions.ownerType })
    .from(issueRecoveryActions)
    .where(
      and(
        eq(issueRecoveryActions.companyId, issue.companyId),
        eq(issueRecoveryActions.sourceIssueId, issue.id),
        or(
          inArray(issueRecoveryActions.status, ["active", "escalated"]),
          sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'runId' = ${run.id}`,
        ),
        // Ours (fork): this run's own save of its files, not yet continued, is not this incident.
        // A save can land while the run is still running, before `systemRecovery` is attached, so the
        // run still gets its continuation whichever lands first (and the save is folded into it, as
        // when the release lands first). Files proved not put back, or a save already continued,
        // remain this run's incident.
        sql`not (${issueRecoveryActions.fingerprint} = ${`native-workspace:${run.id}`}
          and ${issueRecoveryActions.status} = 'resolved'
          and coalesce(${issueRecoveryActions.evidence}->>'filesNotPutBack', 'false') <> 'true'
          and ${issueRecoveryActions.evidence}->'freshContinuation' is null
          and ${issueRecoveryActions.evidence}->'coalescedIntoRecoveryActionId' is null)`,
      ),
    )
    .limit(1);
  // A Retry can be refused on todo, before executor checkout. Give that
  // exact refusal the same board action as the checked-out run, not a
  // system recovery which would attempt to replay the lost turn.
  const pin = parseObject(run.contextSnapshot?.preTurnRetrySession);
  const refused = run.errorCode === NATIVE_CHECKPOINT_RESUME_REFUSED && pin.receivingRunId === run.id && !!pin.failedStartId;
  const cause = refused ? NATIVE_CHECKPOINT_RESUME_REFUSED : "native_continuation_requires_reconciliation";
  const unread = await unreadSaveOf(tx, run) !== null;
  // Fork: a superseded review is never the board's.
  const ownerType = refused || (committed && !supersededReview) ? "board" : "system";
  let nativeFailureBlock: { runId: string; statusVersion: number } | undefined;
  if (issue.status !== "blocked" && !supersededReview) { // Fork: a superseded review never sets Blocked.
    const projected = await issueService(tx).update(issue.id, { status: "blocked" }, tx);
    if (projected) {
      nativeFailureBlock = { runId: run.id, statusVersion: projected.statusVersion };
      await logActivityAfterCommit(tx, {
        companyId: issue.companyId, actorType: "system", actorId: "execution-recovery",
        action: "issue.updated", entityType: "issue", entityId: issue.id, runId: run.id,
        details: { status: "blocked", previousStatus: issue.status, reason: cause,
          unblockOwner: existing[0]?.ownerType ?? ownerType },
      });
    }
  }
  // Status projection is required even when restart/finalization created the
  // incident first. Preserve its owner, cause, retry budget, and prior evidence.
  if (nativeFailureBlock) {
    for (const action of existing) {
      await tx.update(issueRecoveryActions).set({
        evidence: { ...action.evidence, nativeFailureBlock }, updatedAt: now,
      }).where(and(eq(issueRecoveryActions.id, action.id), eq(issueRecoveryActions.companyId, issue.companyId)));
    }
  }
  if (!existing.length) {
    await notifyQueuedRunDispatch(tx, { companyId: issue.companyId });
    await tx
      .update(nativeRunFinalizations)
      .set({
        phase: "terminal_failure",
        leaseOwner: null,
        leaseExpiresAt: null,
        nextAttemptAt: null,
        recoveryState: "blocked",
        failureCode: cause,
        updatedAt: now,
      })
      .where(
        and(
          eq(nativeRunFinalizations.companyId, issue.companyId),
          eq(nativeRunFinalizations.runId, run.id),
          isNull(nativeRunFinalizations.resultId),
        ),
      );
    await issueRecoveryActionService(tx).upsertSourceScoped({
      companyId: issue.companyId,
      sourceIssueId: issue.id,
      kind: "active_run_watchdog",
      // Only the uncommitted turn is still eligible for the system's fresh continuation.
      ownerType,
      returnOwnerAgentId: run.agentId,
      cause,
      fingerprint: `native-continuation:${run.id}`,
      evidence: { runId: run.id, originalFailureCode: run.errorCode, ...(nativeFailureBlock ? { nativeFailureBlock } : {}),
        ...(supersededReview ? { [AWAITS_REVIEW_STOP_KEY]: true } : {}) }, // Fork: cleared by the proof of its stop.
      nextAction: unread ? SAVED_CONVERSATION_UNREAD_ACTION : refused ? NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION : "The run stopped before it finished.",
      maxAttempts: 3,
      wakePolicy: null,
      supersedeOnIdentityChange: true,
    });
  }
  return true;
}

function assertAdmissionCompany(admittedCompanyId: string, companyId: string) {
  if (companyId !== admittedCompanyId) {
    throw new Error("wake-queue: admission is locked for a different company");
  }
}

export function createWakeAdmissionReader(rawTx: IssueAdmissionDbTransaction, admittedCompanyId: string): WakeAdmissionReader {
  const tx = rawTx as unknown as Db;
  return {
    async matchesActiveWakeActor(input) {
      assertAdmissionCompany(admittedCompanyId, input.companyId);
      if (!input.wakeupRequestId) return false;
      const actor = await tx
        .select({
          type: agentWakeupRequests.requestedByActorType,
          id: agentWakeupRequests.requestedByActorId,
        })
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.companyId, input.companyId),
            eq(agentWakeupRequests.id, input.wakeupRequestId),
          ),
        )
        .limit(1)
        .then((rows) => rows[0] ?? null);
      return (
        actor !== null &&
        actor.type === input.requestedByActorType &&
        actor.id === input.requestedByActorId
      );
    },
    async isSameExecutionAgent(
      {
        companyId,
        activeExecutionRunAgentId,
        issueExecutionAgentNameKey,
        agentNameKey,
      },
    ) {
      assertAdmissionCompany(admittedCompanyId, companyId);
      const storedNameKey = normalizeAgentNameKey(issueExecutionAgentNameKey);
      if (storedNameKey !== null) return storedNameKey === agentNameKey;
      const executionAgent = await tx
        .select({ name: agents.name })
        .from(agents)
        .where(
          and(
            eq(agents.id, activeExecutionRunAgentId),
            eq(agents.companyId, companyId),
          ),
        )
        .then((rows) => rows[0] ?? null);
      const executionAgentNameKey = normalizeAgentNameKey(executionAgent?.name);
      return executionAgentNameKey !== null && executionAgentNameKey === agentNameKey;
    },

    async findExistingDeferredWake(
      { companyId, agentId, issueId, chatConversationId, durableActor, onePersonAuthorId, agentResume },
    ) {
      assertAdmissionCompany(admittedCompanyId, companyId);
      const row = await tx
        .select()
        .from(agentWakeupRequests)
        .where(
          and(
            eq(agentWakeupRequests.companyId, companyId),
            eq(agentWakeupRequests.agentId, agentId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
            sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`,
            // Fork: don't merge later input into the chosen review during release.
            sql`(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,savedInputFreshContinuation}' is null
              or coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%')`,
            // A run-detail Retry cannot absorb other requests or change sources.
            sql`${agentWakeupRequests.payload}->>'runDetailRetryOfRunId' is null`,
            sql`${agentWakeupRequests.payload}->>${HANDED_ON_FOR}::text is null`, // Fork: these words have a turn of their own.
            // A passive handback cannot absorb a newly authorized request:
            // it joins that request's first turn instead of inheriting its start.
            sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
            // A removal can expire independently. Never let it absorb the
            // next request or leak its dependency trigger into a user comment.
            sql`(${agentWakeupRequests.requestedByActorType} = 'system'
              and ${agentWakeupRequests.requestedByActorId} like 'native-status-wake-dispatch:%'
              and ${agentWakeupRequests.payload}->>'mutation' = 'blocker_removed') is not true`,
            // A saved card response (interaction receipt) never absorbs user
            // input. Skip it so a later message joins the existing message
            // wake instead of starting another one behind the receipt.
            sql`${agentWakeupRequests.payload} ->> 'interactionId' is null`,
            sql`${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text ->> 'interactionId' is null`,
            // Fork: nor does any other act done during a save.
            sql`not ${savedActSql}`,
            // A chat receipt a run gave back (a person's Stop, or a run's end: steered-wake-release.ts) never absorbs
            // another request: the chat's own owner admits it again with only its own message, so a request merged into
            // it would be left behind.
            sql`(${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'
              and ${agentWakeupRequests.payload} ->> 'steeredWakeReleasedFromRun' is not null) is not true`,
            ...(chatConversationId
              ? [
                  sql`coalesce(${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text ->> ${CHAT_CONVERSATION_ID_KEY}::text, ${chatConversationId}) = ${chatConversationId}`,
                  // A wake with no recorded conversation can still hold
                  // another conversation's messages (an outbox-saved wake).
                  deferredWakeHoldsNoOtherConversation(companyId, chatConversationId),
                ]
              : []),
            ...(durableActor
              ? [
                  durableActor.type === null
                    ? isNull(agentWakeupRequests.requestedByActorType)
                    : eq(
                        agentWakeupRequests.requestedByActorType,
                        durableActor.type,
                      ),
                  durableActor.id === null
                    ? isNull(agentWakeupRequests.requestedByActorId)
                    : eq(
                        agentWakeupRequests.requestedByActorId,
                        durableActor.id,
                      ),
                ]
              : []),
            agentResume ? nonPersonTaskWake(companyId, issueId) : undefined,
            // One person's input per turn: join only this person's own wake, and only one that holds no other author's comment.
            ...(onePersonAuthorId
              ? [
                  eq(agentWakeupRequests.requestedByActorType, "user"),
                  eq(agentWakeupRequests.requestedByActorId, onePersonAuthorId),
                  sql`not exists (select 1 from ${issueComments} saved where saved.company_id = ${companyId}
                    and saved.issue_id = ${issueId}::uuid
                    and (saved.id::text = ${agentWakeupRequests.payload}->>'commentId'
                      or coalesce(${agentWakeupRequests.payload}->${DEFERRED_WAKE_CONTEXT_KEY}::text->'wakeCommentIds', '[]'::jsonb) ? saved.id::text)
                    and (saved.author_type <> 'user' or saved.author_user_id is distinct from ${onePersonAuthorId}))`,
                ]
              : []),
          ),
        )
        .orderBy(...wakeDispatchOrder)
        .limit(1)
        .then((rows) => rows[0] ?? null);
      if (!row) return null;
      const payload = parseObject(row.payload);
      return {
        id: row.id,
        runId: row.runId,
        payload,
        deferredContext: parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]),
        coalescedCount: row.coalescedCount,
      };
    },
  };
}

export function createWakeAdmissionWriter(rawTx: IssueAdmissionDbTransaction, admittedCompanyId: string): WakeAdmissionWriter {
  const tx = rawTx as unknown as Db;
  return {
    async coalesceIntoActiveExecutionRun(input) {
      assertAdmissionCompany(admittedCompanyId, input.companyId);
      const now = new Date();
      const [candidate] = await tx.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.id, input.activeExecutionRunId), eq(heartbeatRuns.companyId, input.companyId),
      )).limit(1);
      if (!candidate) throw new Error("wake-queue: the coalesce target run was not found for this company");
      if (candidate.agentId !== input.agentId) return null;
      const lockPrimary = async () => candidate.wakeupRequestId ? await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, candidate.wakeupRequestId), eq(agentWakeupRequests.companyId, input.companyId),
        eq(agentWakeupRequests.agentId, input.agentId),
      )).for("update").limit(1) : [];
      const lockRun = () => tx.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.id, candidate.id), eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
      )).for("update").limit(1);
      // A started run's own bound wake is locked after the run, as terminal projection takes them (with no
      // task lock); a still-queued (or scheduled) run's wake before it, as every queue route does. Under
      // this issue lock a queued run cannot start, and a running one can only end.
      let primary: typeof agentWakeupRequests.$inferSelect | undefined;
      let current: typeof heartbeatRuns.$inferSelect | undefined;
      if (candidate.status === "running") {
        [current] = await lockRun();
        [primary] = await lockPrimary();
      } else {
        [primary] = await lockPrimary();
        [current] = await lockRun();
      }
      if (!current || current.status !== input.activeExecutionRunStatus || current.wakeupRequestId !== candidate.wakeupRequestId) return null;
      // A park can still cancel a removal before or after retry promotion.
      // Keep incoming work on its own deliverable receipt instead.
      if (current.status === "scheduled_retry" || current.status === "queued") {
        if (primary?.requestedByActorType === "system" && primary.payload?.mutation === "blocker_removed") return null;
        // Fork: comments can still join a current restart. Never fold a new
        // decision (especially an unblock) into a run that must be cancelled.
        const saved = savedDecision(current);
        if (saved && (saved.kind !== "recorded" || !input.payload?.commentId ||
            !await savedRunCurrent(tx, current, "claim"))) return null;
      }
      const commentIds = queuedCommentIdsFromRunContext(input.mergedContextSnapshot);
      // A reviewed chat run attests one conversation. Never fold a message
      // into a run that already holds another conversation's messages; the
      // wake is saved behind the run instead.
      const mergedConversationId = readWakeChatConversationId(input.mergedContextSnapshot);
      if (mergedConversationId && commentIds.length > 0 && (await otherConversationCommentIds(tx, {
        companyId: input.companyId, conversationId: mergedConversationId, commentIds })).length > 0) return null;
      const synchronizeBatch = current.status === "queued" && commentIds.length > 0
        && primary?.status === "queued" && queuedCommentIdsFromWakePayload(primary.payload).length > 0;
      if (current.status === "queued" && commentIds.length && current.wakeupRequestId &&
          (!primary || !["queued", "claimed"].includes(primary.status) || primary.runId !== current.id
            || (input.durableReceipt && (primary.requestedByActorType !== input.requestedByActorType || primary.requestedByActorId !== input.requestedByActorId))
            || primary.payload?.issueId !== input.mergedContextSnapshot.issueId)) return null;
      const rawCoalescedIssueId =
        current.nativeIssueId ??
        current.issueId ??
        (typeof input.mergedContextSnapshot.issueId === "string" && input.mergedContextSnapshot.issueId.trim().length > 0
          ? input.mergedContextSnapshot.issueId.trim()
          : undefined) ??
        (typeof input.mergedContextSnapshot.taskId === "string" && input.mergedContextSnapshot.taskId.trim().length > 0
          ? input.mergedContextSnapshot.taskId.trim()
          : undefined);
      const coalescedIssueId = rawCoalescedIssueId && isUuidLike(rawCoalescedIssueId)
        ? rawCoalescedIssueId
        : undefined;
      await notifyChatRunMilestones(tx, {
        companyId: input.companyId,
        issueId: coalescedIssueId,
        runId: input.activeExecutionRunId,
      });
      if (synchronizeBatch && primary) await tx.update(agentWakeupRequests).set({
        payload: withQueuedCommentIdsInWakePayload(primary.payload, commentIds, { preserveSource: true }), updatedAt: now,
      }).where(and(eq(agentWakeupRequests.id, primary.id), eq(agentWakeupRequests.companyId, input.companyId),
        eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.runId, current.id), eq(agentWakeupRequests.status, primary.status)));
      const mergedRun = await tx
        .update(heartbeatRuns)
        .set({ contextSnapshot: withRunRedactionHistory(input.mergedContextSnapshot, current.contextSnapshot), updatedAt: now })
        .where(
          and(
            eq(heartbeatRuns.id, input.activeExecutionRunId),
            eq(heartbeatRuns.companyId, input.companyId),
          ),
        )
        .returning()
        .then((rows) => rows[0] ?? null);
      if (!mergedRun) {
        // The compare-and-set write affected no row. Throw to roll the
        // transaction back instead of recording a coalesced wake against a
        // run this write never touched.
        throw new Error(
          "wake-queue: the coalesce target run was not found for this company",
        );
      }
      await tx.insert(agentWakeupRequests).values({
        ...input.durableReceipt,
        companyId: input.companyId,
        agentId: input.agentId,
        source: input.source,
        triggerDetail: input.triggerDetail,
        reason: "issue_execution_same_name",
        payload: input.payload,
        status: "coalesced",
        coalescedCount: 1,
        requestedByActorType: input.requestedByActorType,
        requestedByActorId: input.requestedByActorId,
        idempotencyKey: input.idempotencyKey,
        runId: mergedRun.id,
        finishedAt: now,
      });
      return mergedRun as unknown as Record<string, unknown>;
    },

    async mergeIntoExistingDeferredWake(input) {
      assertAdmissionCompany(admittedCompanyId, input.companyId);
      const [prior] = await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.existingDeferredWakeId),
        eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
      )).for("update");
      if (!prior) throw new Error("wake-queue: the deferred wake to merge into was not found for this company");
      const priorPayload = parseObject(prior.payload), issueId = readNonEmptyString(priorPayload.issueId);
      if (input.manualUserWakeActorId) await notifyChatInboundWakeNotices(tx, { companyId: input.companyId, ...(issueId ? { issueId } : {}) });
      const previousComments = new Set(queuedCommentIdsFromWakePayload(priorPayload));
      const newComments = queuedCommentIdsFromWakePayload(input.mergedPayload).some(id => !previousComments.has(id));
      const newInteraction = readNonEmptyString(input.mergedPayload.interactionId);
      if (newComments || newInteraction && newInteraction !== readNonEmptyString(priorPayload.interactionId))
        await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: prior.id });
      const priorCommentId = readNonEmptyString(priorPayload.commentId), priorActor = readNonEmptyString(prior.requestedByActorId);
      const [priorComment] = prior.requestedByActorType === "user" && priorActor && issueId && isUuidLike(issueId) &&
        priorCommentId && isUuidLike(priorCommentId) ? await tx.select({ id: issueComments.id, body: issueComments.body }).from(issueComments).where(and(
          eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), eq(issueComments.id, priorCommentId),
          eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, priorActor),
          isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId),
        )) : [];
      if ((input.coalescedReceipt || priorComment?.body.trim()) &&
          (readNonEmptyString(input.mergedPayload.issueId) !== issueId || (input.coalescedReceipt &&
            (input.coalescedReceipt.agentId !== prior.agentId || readNonEmptyString(input.coalescedReceipt.payload.issueId) !== issueId))))
        throw new Error("wake-queue: merged receipt does not match the saved queue scope");
      if (priorComment?.body.trim()) {
        const [recorded] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, prior.agentId),
          eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.requestedByActorType, "user"),
          eq(agentWakeupRequests.requestedByActorId, priorActor!),
          prior.runId ? eq(agentWakeupRequests.runId, prior.runId) : isNull(agentWakeupRequests.runId),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
          sql`${agentWakeupRequests.payload}->>'commentId' = ${priorComment.id}`,
          sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${prior.id}`,
        )).limit(1);
        if (!recorded) await tx.insert(agentWakeupRequests).values({
          companyId: input.companyId, agentId: prior.agentId, source: prior.source, triggerDetail: prior.triggerDetail,
          reason: prior.reason, payload: { issueId, commentId: priorComment.id, coalescedIntoWakeupRequestId: prior.id },
          status: "coalesced", coalescedCount: 1, requestedByActorType: "user", requestedByActorId: priorActor,
          requestedAt: prior.requestedAt, finishedAt: new Date(), runId: prior.runId,
        });
      }
      const rows = await tx
        .update(agentWakeupRequests)
        .set({
          payload: input.mergedPayload,
          coalescedCount: input.nextCoalescedCount,
          ...(input.manualUserWakeActorId ? {
            requestedByActorType: "user",
            requestedByActorId: input.manualUserWakeActorId,
          } : {}),
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(agentWakeupRequests.id, input.existingDeferredWakeId),
            eq(agentWakeupRequests.companyId, input.companyId),
            eq(agentWakeupRequests.status, DEFERRED_WAKE_STATUS),
          ),
        )
        .returning({ id: agentWakeupRequests.id });
      if (rows.length === 0) {
        // The compare-and-set write affected no row: a concurrent writer
        // already moved this wake off `deferred_issue_execution`. Roll the
        // transaction back instead of leaving the merge half-applied.
        throw new Error(
          "wake-queue: the deferred wake to merge into was not found for this company",
        );
      }
      if (input.coalescedReceipt) {
        await tx.insert(agentWakeupRequests).values({
          ...input.coalescedReceipt,
          companyId: input.companyId,
          agentId: prior.agentId,
          runId: prior.runId,
          payload: { ...input.coalescedReceipt.payload, coalescedIntoWakeupRequestId: prior.id },
          status: "coalesced",
          coalescedCount: 1,
          finishedAt: new Date(),
        });
      }
    },

    async insertNewDeferredWake(input) {
      assertAdmissionCompany(admittedCompanyId, input.companyId);
      await notifyDeferredExecutionWork(tx, { companyId: input.companyId },
        input.requestedByActorType === "user" ? readNonEmptyString(input.payload.issueId) : null);
      await tx.insert(agentWakeupRequests).values({
        ...input.durableReceipt,
        companyId: input.companyId,
        agentId: input.agentId,
        source: input.source,
        triggerDetail: input.triggerDetail,
        reason: "issue_execution_deferred",
        payload: input.payload,
        status: DEFERRED_WAKE_STATUS,
        requestedByActorType: input.requestedByActorType,
        requestedByActorId: input.requestedByActorId,
        idempotencyKey: input.idempotencyKey,
      });
    },
  };
}

export function createIssueWakePreflightReader(db: Db) {
  return async (companyId: string, issueId: string) => {
    const [issue] = await db.select({
      conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId,
      conversationState: issues.conversationState,
      status: issues.status,
      originKind: issues.originKind,
    }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    return issue ?? null;
  };
}

const issueAdmissionFields = {
  id: issues.id,
  companyId: issues.companyId,
  identifier: issues.identifier,
  conversationBoundaryCommentId: issues.conversationBoundaryCommentId,
  conversationAgentId: issues.conversationAgentId,
  conversationUserId: issues.conversationUserId,
  conversationState: issues.conversationState,
  status: issues.status,
  statusVersion: issues.statusVersion,
  blockedTransitionAt: issues.blockedTransitionAt,
  unblockDescriptor: issues.unblockDescriptor,
  lastStatusDecisionId: issues.lastStatusDecisionId,
  projectId: issues.projectId,
  projectWorkspaceId: issues.projectWorkspaceId,
  executionWorkspaceId: issues.executionWorkspaceId,
  executionWorkspacePreference: issues.executionWorkspacePreference,
  executionWorkspaceSettings: issues.executionWorkspaceSettings,
  workspacePendingSelection: issues.workspacePendingSelection,
  assigneeAgentId: issues.assigneeAgentId,
  assigneeUserId: issues.assigneeUserId,
  monitorNextCheckAt: issues.monitorNextCheckAt,
  monitorWakeRequestedAt: issues.monitorWakeRequestedAt,
  checkoutRunId: issues.checkoutRunId,
  executionRunId: issues.executionRunId,
  executionAgentNameKey: issues.executionAgentNameKey,
  responsibleUserId: issues.responsibleUserId,
  parentId: issues.parentId,
  originKind: issues.originKind,
  originId: issues.originId,
  originRunId: issues.originRunId,
  createdAt: issues.createdAt,
};

export type IssueAdmissionRow = Pick<IssueRow, keyof typeof issueAdmissionFields>;
export type IssueWakeContinuationInput = Omit<Parameters<typeof admitExplicitNativeContinuation>[0], "db" | "companyId" | "issueId" | "dryRun" | "onBlocked">;
export type IssueWakeContinuationResult = NonNullable<Awaited<ReturnType<typeof admitExplicitNativeContinuation>>>;

export class FreshIssueAdmissionRollbackError extends Error {
  constructor() {
    super("wake-queue: fresh issue admission aborted after continuation write");
    this.name = "FreshIssueAdmissionRollbackError";
  }
}

export function createPostgresIssueWakeAdmission(db: Db) {
  return async function withIssueAdmission(
    { companyId, issueId, durableChatRequest, deferWhilePaused }: IssueAdmissionTarget,
    evaluate: (tx: IssueAdmissionDbTransaction, stores: {
      lockedIssue: IssueAdmissionRow | null;
      lockIssue: () => Promise<IssueAdmissionRow | null>;
      recovery: WakeRecoveryAdmissionStore<IssueWakeContinuationInput, IssueWakeContinuationResult>;
      deferBlockedWake: ReturnType<typeof createWakeRecoveryDeferral<ActivityPublication>>;
      reader: WakeAdmissionReader;
      writer: WakeAdmissionWriter;
      fresh: FreshIssueRunStore<HeartbeatRunRow>;
    }) => Promise<IssueWakeAdmissionOutcome<HeartbeatRunRow>>,
  ): Promise<IssueWakeAdmissionOutcome<HeartbeatRunRow> | null> {
    try {
      let evaluating = false;
      const admit = () => db.transaction(withDurableChatAdmission(durableChatRequest, async (tx) => {
        // Archive locks the company before cancelling deferred receipts. Take
        // the same order here: promotion updates a receipt before run insertion.
        const status = await lockCompanyForAdmission(tx, companyId);
        if (status !== "active" && status !== "paused") return { kind: "skipped" as const, reason: "company.inactive" };
        // Mentions may target another agent, but every admission must share the issue lock.
        let lockedIssue: IssueAdmissionRow | null = null;
        const lockIssue = async () => {
          const [issue] = await tx.select(issueAdmissionFields).from(issues)
            .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).for("update");
          lockedIssue = issue ?? null;
          return lockedIssue;
        };
        const issue = await lockIssue();
        if (status === "paused") {
          // A temporary pause can win after preflight. Preserve the message
          // in this transaction, without authorizing a run or promoting a wake.
          if (issue && await deferWhilePaused?.(tx, issue)) return { kind: "deferred" as const };
          return { kind: "skipped" as const, reason: "company.inactive" };
        }
        const deferBlockedWake = createWakeRecoveryDeferral<ActivityPublication>(issueId, Boolean(durableChatRequest), {
          async updateWait({ requestId, agentId, condition, publications }) {
            const saved = await writeDeferredExecutionWait(tx as unknown as Db, {
              companyId, issueId, agentId, requestId,
            }, condition, { replace: true, publications });
            if (saved) await upsertParkedAgentMessageNotice(tx as unknown as Db, { companyId, issueId });
            return saved;
          },
          async insertDeferred(request) {
            await notifyDeferredExecutionWork(tx, { companyId }, request.requestedByActorType === "user" ? issueId : null);
            await tx.insert(agentWakeupRequests).values({ ...request, companyId, status: DEFERRED_WAKE_STATUS });
            await upsertParkedAgentMessageNotice(tx as unknown as Db, { companyId, issueId });
          },
          async recordWait({ request, condition, nextAction, coalesce }) {
            // Record why this report had to wait under the admission lock, not when its delivery lease expires. A new save hold
            // has no recovery record until the file worker takes it up. That wait ends by itself too.
            const [saving] = request.reason === CHAT_COMPLETION_WAKE_REASON && condition.recoveryActionId
              ? await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
                  eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
                  eq(issueRecoveryActions.id, condition.recoveryActionId), or(savedWorkUnderWayPredicate(), and(
                    inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES]), awaitingWorkspaceAdoption("restore_or_export"))))).limit(1)
              : [];
            await recordExecutionWait(tx as unknown as Db, {
              issueId, condition: saving ? { ...condition, savedWorkUnderWay: true } : condition, coalesce,
              request: { ...request, companyId, reason: "execution_reconciliation_required", error: nextAction },
            });
            await upsertParkedAgentMessageNotice(tx as unknown as Db, { companyId, issueId });
          },
        });
        evaluating = true;
        return evaluate(tx, {
          lockedIssue,
          lockIssue,
          recovery: {
            async readBlocker({ commentId, requestedByActorType, requestedByActorId }) {
              const issue = lockedIssue;
              const userComment = requestedByActorType === "user" ? commentId : null;
              const [resetComment] = isConversation(issue) && userComment && requestedByActorId
                ? await tx.select({ body: issueComments.body }).from(issueComments).where(and(
                    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
                    eq(issueComments.id, userComment), eq(issueComments.authorUserId, requestedByActorId),
                    eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId),
                  )).limit(1)
                : [];
              const verifiedReset = Boolean(resetComment && isConversationReset(resetComment.body));
              const preserveWorkspace = userComment && issue?.executionWorkspaceId;
              if (preserveWorkspace) await preserveTaskRemoteWorkspaceWriter(tx as unknown as Db, companyId, issueId, userComment);
              if (!preserveWorkspace && issue?.conversationAgentId === null) {
                const [recovery] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
                  .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId))).limit(1);
                if (!recovery) return {
                  blocker: await getExecutionOwnershipBlocker(tx as unknown as Db, companyId, issueId),
                  verifiedReset,
                };
              }
              const blocker = await getExecutionBlocker(tx as unknown as Db, companyId, issueId, {
                conversationResetCommentId: verifiedReset ? userComment : null,
                lockedIssue: preserveWorkspace ? undefined : issue ?? undefined,
              });
              return { blocker, verifiedReset };
            },
            admitExplicit(input, dryRun, onBlocked) {
              return admitExplicitNativeContinuation({ ...input, db: tx as unknown as Db, companyId, issueId, dryRun, onBlocked });
            },
          },
          deferBlockedWake: async input => {
            if (!lockedIssue) throw new Error("wake-queue: recovery deferral requires a locked issue");
            return deferBlockedWake(input);
          },
          reader: createWakeAdmissionReader(tx, companyId),
          writer: createWakeAdmissionWriter(tx, companyId),
          fresh: createFreshIssueRunStore(tx, companyId),
        });
      }));
      // PostgreSQL ends one transaction of a deadlock and rolls it back whole. A lost wake is not sent again, so run the
      // whole transaction again, but only while `evaluate` has not started. From then on, hand the error out as a result,
      // so that the retry does not see it.
      const attempt = await retryDeadlockVictim(async () => {
        try {
          return { outcome: await admit() };
        } catch (error) {
          if (evaluating) return { error };
          throw error;
        }
      });
      if ("error" in attempt) throw attempt.error;
      return attempt.outcome;
    } catch (error) {
      if (isExternalChatWaitAuthorizationContention(error) || error instanceof FreshIssueAdmissionRollbackError) return null;
      throw error;
    }
  };
}

// A previous release may have escalated before the retry worker ran. Only the
// actual dispatched successor can settle that source's board action. The issue
// lock is held; lock the action too, since its evidence can change in place.
async function resolveRetriedStrandedAction(tx: Db, run: ReleaseRun, issueId: string) {
  const intentId = run.contextSnapshot?.nativeStatusWakeIntentId;
  const sourceId = parseObject(run.contextSnapshot?.nativeStatusRetry).sourceRunId;
  if (typeof intentId !== "string" || !isUuidLike(intentId) || typeof sourceId !== "string" || !isUuidLike(sourceId)) return;
  const [action] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.kind, "stranded_assigned_issue"), eq(issueRecoveryActions.cause, "stranded_assigned_issue"),
    eq(issueRecoveryActions.ownerType, "board"), isNull(issueRecoveryActions.recoveryIssueId),
    eq(issueRecoveryActions.status, "active"), sql`${issueRecoveryActions.evidence}->>'latestRunId' = ${sourceId}`,
  )).for("update").limit(1);
  if (!action || !await isFailedTurnContinuationRun(tx, run, issueId)) return;
  const intents = await nativeStatusRetryIntents(tx, { companyId: run.companyId, issueId, agentId: run.agentId, sourceRunIds: [sourceId] });
  if (!intents.some(intent => intent.id === intentId)) return;
  await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId: run.companyId, sourceIssueId: issueId,
    actionId: action.id, status: "resolved", outcome: "restored", resolutionNote: "The scheduled retry succeeded." }, tx);
}

export function createPostgresWakeQueueAdapter(db: Db, deps: WakeQueuePostgresAdapterDeps): IssueLockWriter {
  return {
    async withIssueExecutionLock(input, fn): Promise<ReleaseTransactionResult & { run: RunSnapshot }> {
      return db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as Db;
        const evidence = await readReleaseRun(tx, input);
        let run = evidence.run;
        if (!run) {
          throw new Error(`wake-queue: run ${input.runId} was not found while releasing issue execution`);
        }
        let runSnapshot = toRunSnapshot(run);
        if (input.resumeStrandedQueue && (!run.finishedAt || !["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status))) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        const contextIssueId = input.resumeStrandedQueue
          ? boundRunIssueId(run)
          : readNonEmptyString(parseObject(run.contextSnapshot).issueId);

        // Ordinary stranded recovery cannot drain behind a terminal failure.
        // New messages cannot change that verdict: a resolved hold has its own
        // pass. Never shortcut a replacement, a refused waiter, a cancellation
        // (including an obsolete stall), or a coordinator still able to commit.
        // Input handback and steer settlement have already run. This probe
        // grants no admission; the locked checks below still decide all work.
        if (input.resumeStrandedQueue && !input.settledRecoveryHoldId && run.runtimeMode === "native" &&
            run.status === "failed" && run.errorCode !== NATIVE_WARM_OWNER_HANDOVER_TIMEOUT &&
            !agentRunSupersededByFreshContinuation(run) && contextIssueId && run.nativeIssueId === contextIssueId) {
          const [failed] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
            eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id),
            eq(nativeRunFinalizations.issueId, contextIssueId), eq(nativeRunFinalizations.phase, "terminal_failure"),
          )).limit(1);
          if (failed) return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        const lockedRows = await tx.execute<{ id: string }>(
          contextIssueId
            ? sql`
                select id from issues
                where company_id = ${input.companyId}
                  and id in (
                    select id from issues
                    where company_id = ${input.companyId} and id = ${contextIssueId}
                    union
                    select id from issues
                    where company_id = ${input.companyId} and execution_run_id = ${run.id}
                    union
                    select id from issues
                    where company_id = ${input.companyId} and checkout_run_id = ${run.id}
                  )
                order by id
                for update
              `
            : sql`
                select id from issues
                where company_id = ${input.companyId}
                  and id in (
                    select id from issues
                    where company_id = ${input.companyId} and execution_run_id = ${run.id}
                    union
                    select id from issues
                    where company_id = ${input.companyId} and checkout_run_id = ${run.id}
                  )
                order by id
                for update
              `,
        );
        const lockedIssueIds = Array.from(lockedRows, (row) => String(row.id));
        if (run.runtimeMode === "native" && run.status === "succeeded" && contextIssueId &&
            run.nativeIssueId === contextIssueId && lockedIssueIds.includes(contextIssueId)) {
          await resolveRetriedStrandedAction(tx, run, contextIssueId);
          await closeAnsweredSetupHold(tx, run, contextIssueId);
        }

        // A continuation can settle and stamp a failed run while we wait for its
        // task. Decide both admission and the failure block from the locked view.
        if (run.runtimeMode === "native" && lockedIssueIds.length && !agentRunSupersededByFreshContinuation(run)
          && ["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) {
          const current = await readReleaseRun(tx, input);
          if (current.kind !== "native") return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
          run = current.run;
          runSnapshot = toRunSnapshot(run);
        }

        // A run the fresh-continuation fallback replaced is settled for good: its
        // finalization may stay terminal_failure (restart recovery ended it), and
        // the saved input queued behind it is now the task's next turn.
        // A recovery hold recorded for this run that has since settled (resolved or cancelled) decided the run:
        // its finalization may stay terminal_failure, and what waited behind it is the task's next turn. That
        // release does not record the run's failure again (the settled hold already did).
        const settledHoldRelease = Boolean(input.resumeStrandedQueue && input.settledRecoveryHoldId && contextIssueId
          && await recoveryHoldSettledForRun(tx, { companyId: input.companyId, issueId: contextIssueId, runId: run.id,
            holdId: input.settledRecoveryHoldId }));
        // Such a release promotes only the wakes that waited behind this hold, and only ahead of any other saved
        // request of the task's owner: a person's or a linked chat's request keeps its own resumer and its place.
        const settledHoldWakeIds = settledHoldRelease
          ? await wakesWaitingOnSettledHold(tx, { companyId: input.companyId, issueId: contextIssueId!, runId: run.id,
            holdId: input.settledRecoveryHoldId! })
          : undefined;
        if (settledHoldWakeIds && !settledHoldWakeIds.length) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        // The no-turn receipt settles only the notification. Cleanup, ownership and Stop checks still apply.
        const obsoleteStall = input.resumeStrandedQueue && await hasObsoleteStallReceipt(tx, run, contextIssueId);
        // So does a refused waiter that ended at its bound before any provider turn: it has no result to commit.
        const refusedWaiterEnd = input.resumeStrandedQueue && !obsoleteStall && await hasRefusedWaiterEndReceipt(tx, run, contextIssueId);
        if (input.resumeStrandedQueue && run.runtimeMode === "native" && !agentRunSupersededByFreshContinuation(run)
          && !settledHoldRelease && !obsoleteStall && !refusedWaiterEnd) {
          const [finalized] = contextIssueId && run.nativeIssueId === contextIssueId
            ? await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
                eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id),
                eq(nativeRunFinalizations.issueId, run.nativeIssueId), eq(nativeRunFinalizations.phase, "committed"),
              )).limit(1)
            : [];
          if (!finalized) return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        // These two holds protect the old executor's workspace and resources. A
        // continuation in a new isolated workspace (or an abandoned remote epoch)
        // reuses none of them, so they no longer hold the task's next turn; any
        // other replacement still waits for them.
        const isolatedReplacement = agentRunSupersededByFreshContinuation(run)
          ? await freshContinuationIsolatesRun(tx, { companyId: input.companyId, runId: run.id }) : false;
        if (!isolatedReplacement && await nativeManualAdmissionHoldsExecution(tx, { companyId: input.companyId, runId: run.id })) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        if (input.resumeStrandedQueue && !isolatedReplacement && await hasPendingRunCleanup(tx, input.companyId, run.id)) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        // Drain independently authorized input normally. Only the recovery
        // tail (immediate or review) would act on this attempt's authority.
        if (run.issueId && lockedIssueIds.includes(run.issueId) && await refuseCapRetry(tx, run)) {
          runSnapshot.automaticRecoveryRefused = true;
        }
        const candidateIssues = lockedIssueIds.length === 0
          ? []
          : await tx
              .select()
              .from(issues)
              .where(and(eq(issues.companyId, input.companyId), inArray(issues.id, lockedIssueIds)))
              .orderBy(asc(issues.id));

        for (const issue of candidateIssues) {
          if (issue.executionRunId === run.id || issue.checkoutRunId === run.id) {
            if (issue.executionRunId === run.id && issue.monitorNextCheckAt) await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
            await notifyExternalConversationSettlement(tx, { companyId: input.companyId, issueId: issue.id });
            await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: issue.id });
            await notifyNativeStatusReassessment(tx, { companyId: input.companyId, issueId: issue.id });
          }
        }
        const executionReleaseIds = candidateIssues
          .filter((issue) => issue.executionRunId === run.id)
          .map((issue) => issue.id);
        if (executionReleaseIds.length > 0) {
          await tx
            .update(issues)
            .set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt: input.now })
            .where(and(eq(issues.companyId, input.companyId), inArray(issues.id, executionReleaseIds), eq(issues.executionRunId, run.id)));
        }
        const checkoutReleaseIds = candidateIssues
          .filter((issue) => issue.checkoutRunId === run.id)
          .map((issue) => issue.id);
        if (checkoutReleaseIds.length > 0) {
          await tx
            .update(issues)
            .set({ checkoutRunId: null, updatedAt: input.now })
            .where(and(eq(issues.companyId, input.companyId), inArray(issues.id, checkoutReleaseIds), eq(issues.checkoutRunId, run.id)));
        }

        const issueRow =
          (contextIssueId ? candidateIssues.find((candidate) => candidate.id === contextIssueId) : candidateIssues[0]) ?? null;

        // Fork: an answer this run was to bring goes back into the line before the line is looked at. What decides over any other start decides over this one.
        if (issueRow?.assigneeAgentId === run.agentId && !issueRow.assigneeUserId && !issueRow.hiddenAt && issueRow.originKind !== "chat_channel" &&
            !["done", "cancelled"].includes(issueRow.status) && ["failed", "timed_out", "interrupted", "cancelled"].includes(run.status) &&
            await returnFallenAnswers(tx, { companyId: input.companyId, issueId: issueRow.id, agentId: run.agentId, runId: run.id }))
          runSnapshot.automaticRecoveryRefused = true;

        // A stale-lock sweep or another server may have moved the issue on to a different run.
        // Releasing this lock is safe, but no drain may pass the unfinished handback. This pass's own is finished: a note
        // the worker wrote again for this run meanwhile must not stop the only drain that may start what waits.
        if (issueRow?.conversationAgentId && await steeredReleaseHoldsChat(tx, input.companyId, issueRow.id, input.steeredWakesReleased ? run.id : undefined)) {
          if (!input.resumeStrandedQueue) await notifyDeferredWakesForIssue(tx, { companyId: input.companyId, issueId: issueRow.id });
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        // A queue interrupt authorizes only its original pending queue. Replays
        // after dispatch or deleting the final message cannot launch other work.
        const interruptQueueId = run.runtimeMode !== "native"
          ? readNonEmptyString(run.resultJson?.queuedCommentInterruptQueueId)
          : null;
        const [interruptedQueue] = interruptQueueId && issueRow
          ? await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.id, interruptQueueId),
              eq(agentWakeupRequests.companyId, run.companyId),
              eq(agentWakeupRequests.agentId, run.agentId),
              eq(agentWakeupRequests.status, "deferred_issue_execution"),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${issueRow.id}`,
            )).limit(1)
          : [];
        const cancellation = readRunCancellation(run.resultJson);
        const queuedOperatorStop = run.runtimeMode === "legacy" && run.status === "cancelled" &&
          run.runtimeModeResolvedAt === null && run.startedAt === null && run.processStartedAt === null &&
          run.processPid === null && run.processGroupId === null &&
          cancellation?.source === "operator" && cancellation.expected;
        runSnapshot.configurationRestored = Boolean(issueRow && await projectGitAuthorizationService(tx as unknown as Db)
          .hasAcceptedPreparationAuthorization(input.companyId, issueRow.id, run));
        // Only the original release is the Stop. A later stranded-queue pass
        // has already checked its own authority (e.g. a settled hold and its
        // exact waiting wakes). Preserve its existing dispatched-Stop rule.
        const stoppedEmptyStart = !input.resumeStrandedQueue && await emptyStartupStop(tx, run, issueRow?.id);
        if (stoppedEmptyStart && issueRow) {
          // Release has no executor token. Only settle an unclaimed start here;
          // the executor returns its own lease by owner and attempt in giveBackClaimOfStoppedStart.
          await tx.update(nativeRunFinalizations).set({
            phase: "terminal_failure", failureCode: "native_retry_cancelled", nextAttemptAt: null,
            controlDeadlineAt: null, recoveryState: null, updatedAt: input.now,
          }).where(and(
            eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueRow.id),
            eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "observed"),
            eq(nativeRunFinalizations.attempt, 0), isNull(nativeRunFinalizations.resultId),
            isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.leaseExpiresAt),
            sql`not exists (select 1 from ${issueRecoveryActions}
              where ${issueRecoveryActions.companyId} = ${run.companyId} and ${issueRecoveryActions.sourceIssueId} = ${issueRow.id}
                and (${issueRecoveryActions.status} in ('active', 'escalated')
                  or ${issueRecoveryActions.evidence}#>>'{automaticRecovery,runId}' = ${run.id}))`,
          ));
          await notifyEnvironmentCleanup(tx, { companyId: run.companyId, runId: run.id });
        }
        const acknowledgedNativeStop = isAcknowledgedNativeStop(run) || stoppedEmptyStart;
        // Fork: a person's Stop on a start that had failed, or on its next try, which can be booked before this release.
        const stoppedStart = stoppedFailedStart(run) || startFailedBeforeTurn(run) && await nextTryStoppedByPerson(tx, run);
        const preDrainFacts: PreDrainFacts = {
          issueRowPresent: issueRow !== null,
          executionRunIdMatchesRun: !issueRow || !issueRow.executionRunId || issueRow.executionRunId === run.id,
          isWorkspaceValidationFailedRun: !stoppedStart && isWorkspaceValidationFailedRun(run),
          isConfigurationIncompleteFailedRun: !stoppedStart && !runSnapshot.configurationRestored && isConfigurationIncompleteFailedRun(run),
          issueStatus: issueRow?.status ?? "",
          hasAssigneeUser: Boolean(issueRow?.assigneeUserId),
          assigneeAgentMatchesRunAgent: issueRow?.assigneeAgentId === run.agentId,
          legacyExecutionNeedsReconciliation: evidence.kind === "complete" && !agentRunSupersededByFreshContinuation(run) &&
            await legacyExecutionNeedsReconciliationWithEvidence(tx as unknown as Db, evidence.run),
          // Operator Stop closes the broad drain. A narrow allowlist of other
          // authors’ pending comments is computed below under the task lock.
          executionCancellationAcknowledged:
            stoppedStart || isAcknowledgedNativeReassignmentStop(run) ||
            (run.status === "cancelled" &&
            (queuedOperatorStop || parseObject(run.resultJson?.executionCancellation).state === "acknowledged" || acknowledgedNativeStop) &&
            !interruptedQueue),
        };
        const preDrain = decidePreDrain(preDrainFacts);
        // Fork: no executor ever claimed a native start that failed before its turn. Close its coordinator here, as the hold that a
        // stopped start doesn't get would have done: an open one counts as pending cleanup and would keep the person's Retry waiting.
        if (stoppedStart && run.runtimeMode === "native") await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure",
          failureCode: NATIVE_PRE_DISPATCH_FAILURE_CODE, updatedAt: input.now }).where(and(eq(nativeRunFinalizations.companyId, run.companyId),
          eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "observed"), eq(nativeRunFinalizations.attempt, 0),
          isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.controllerBootId), isNull(nativeRunFinalizations.resultId)));
        // A deliberate stop does not promote the stopped agent's queued work.
        // When a reassignment committed while that stop was still settling, the
        // new assignee's wake parked behind this run; it is explicit new work
        // and must run now, or the task is left with no run at all.
        const handoffAssigneeAgentId = preDrain.kind === "released" &&
          decidePreDrain({ ...preDrainFacts, executionCancellationAcknowledged: false }).kind === "proceed" &&
          issueRow?.assigneeAgentId && !issueRow.assigneeUserId && issueRow.assigneeAgentId !== run.agentId
          ? issueRow.assigneeAgentId : undefined;

        const otherAuthorStop = preDrain.kind === "released" && !handoffAssigneeAgentId && !settledHoldRelease
          && decidePreDrain({ ...preDrainFacts, executionCancellationAcknowledged: false }).kind === "proceed"
          && run.runtimeMode === "native" && run.status === "cancelled" && confirmedBoardPresses(run)
          && issueRow && !issueRow.hiddenAt && !issueRow.conversationAgentId && issueRow.originKind !== "chat_channel"
          && ["todo", "in_progress", "in_review"].includes(issueRow.status) && issueRow.assigneeAgentId === run.agentId
          && !issueRow.assigneeUserId;
        if (preDrain.kind === "released" && !handoffAssigneeAgentId && !otherAuthorStop) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        // decidePreDrain only returns "blocked" or "proceed" when the issue row is present.
        if (!issueRow) {
          throw new Error(`wake-queue: pre-drain decision ${preDrain.kind} reached without an issue row`);
        }

        // Enqueue does not stamp executionRunId until dispatch. A concurrent
        // queued successor still owns the next turn, including during a late
        // finalization/stranded-queue retry under this issue lock. Another
        // agent's review participation retains its separate recovery path.
        const successorScope = and(
          eq(heartbeatRuns.companyId, input.companyId),
          eq(boundRunIssueIdSql(), issueRow.id),
          // A cancelled attempt which returned this exact wake before handoff
          // has not consumed it. All other successors still own their place.
          settledHoldWakeIds?.length ? sql`(${heartbeatRuns.status} = 'cancelled'
            and ${heartbeatRuns.resultJson}->'savedReceiptReturned' = 'true'::jsonb
            and ${inArray(heartbeatRuns.wakeupRequestId, settledHoldWakeIds)}) is not true` : undefined,
        );
        const active = tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          successorScope,
          sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`,
          input.resumeStrandedQueue ? undefined : handoffAssigneeAgentId
            ? inArray(heartbeatRuns.agentId, [run.agentId, handoffAssigneeAgentId]) : eq(heartbeatRuns.agentId, run.agentId),
          input.resumeStrandedQueue ? undefined : ne(heartbeatRuns.id, run.id),
        ));
        // Keep one snapshot, but let the active and later probes use separate indexes, the later one each task key's own.
        // The timestamp alone bounds the scan; the pair breaks ties at full database precision.
        const sourceTime = sql`(select source.created_at from heartbeat_runs source
          where source.company_id = ${input.companyId} and source.id = ${run.id})`;
        const later = (key: SQL) => tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          successorScope, key,
          sql`${heartbeatRuns.createdAt} >= ${sourceTime}`,
          sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${sourceTime}, ${run.id})`,
        )).limit(1);
        const [successor] = input.resumeStrandedQueue
          ? await active.unionAll(later(sql`${heartbeatRuns.nativeIssueId} = ${issueRow.id}`))
              .unionAll(later(sql`${heartbeatRuns.issueId} = ${issueRow.id}`))
              .unionAll(later(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueRow.id}`))
              .unionAll(later(sql`${heartbeatRuns.contextSnapshot}->>'taskId' = ${issueRow.id}`)).limit(1)
          : await active.limit(1);
        if (successor) return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };

        if (preDrain.kind === "blocked") {
          return {
            outcome: {
              kind: "blocked",
              issue: toIssueSnapshot(issueRow),
              previousStatus: issueRow.status as "todo" | "in_progress",
              noticeKind: preDrain.noticeKind,
            },
            postCommitEffects: [],
            run: runSnapshot,
          };
        }

        // The durable external answer owns the sole successor of this retired
        // question source; release locks without creating another incident.
        if (
          run.runtimeMode === "native" &&
          run.status === "cancelled" &&
          run.errorCode === "external_chat_continuation" &&
          (await isRetiredExternalChatQuestionSource(tx, {
            companyId: run.companyId,
            issueId: issueRow.id,
            agentId: run.agentId,
            runId: run.id,
          }))
        ) {
          return {
            outcome: { kind: "released" },
            postCommitEffects: [],
            run: runSnapshot,
          };
        }

        // A native run blocked for a rejected model or incomplete configuration waits for that
        // change and a retry. The provider refused the request, so there is no execution to
        // reconcile; a reconciliation incident would also hide the run's Retry.
        if (!runSnapshot.configurationRestored && !handoffAssigneeAgentId && run.runtimeMode === "native" && isConfigurationIncompleteFailedRun(run)
          && issueRow.status === "blocked" && issueRow.assigneeAgentId === run.agentId) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        // Fork: a start that only couldn't read the saved conversation, in an outage, tries again by itself.
        // There is nothing to reconcile, and an incident would cancel that wait.
        if (!runSnapshot.configurationRestored && !handoffAssigneeAgentId && await unreadSaveOf(tx, run) === "waits") {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        // The fallback already decided this run's continuation; a reconciliation
        // incident would re-block the task it just released.
        const holdBranch = !runSnapshot.configurationRestored && !handoffAssigneeAgentId && !agentRunSupersededByFreshContinuation(run)
          && !settledHoldRelease && !obsoleteStall && !refusedWaiterEnd;
        const ownRetryId = holdBranch ? await ownRetryTheDrainPromotes(tx, deps, db, run, issueRow,
          Boolean(isolatedReplacement && isolatedReplacement.continuationPending)) : null;
        if (holdBranch && !ownRetryId && await recordNativeTerminalRecoveryIfNeeded(tx, run, issueRow, input.now, acknowledgedNativeStop)) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        // A release must leave deferred messages intact while execution is held.
        // The finishing conversation may still own its lease until finally cleanup.
        // Allow only bounded retry planning in that case; admission stays gated.
        // The fallback's isolated continuation runs before any saved input: it
        // alone carries the marker that prepares the new workspace and binds it.
        // Promoting the follow-up now would make it the task's next run without
        // that isolation (and the delivery worker would then skip the
        // continuation). The follow-up stays deferred and is promoted behind
        // the continuation when that run is released.
        if (isolatedReplacement && isolatedReplacement.continuationPending) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }
        const executionBlocker = await getExecutionBlocker(tx, issueRow.companyId, issueRow.id);
        const recoveryOnly = Boolean(executionBlocker &&
          executionBlocker.cause === "execution_owner_active" && executionBlocker.runId === run.id &&
          runSnapshot.conversationContinuation && ["failed", "timed_out", "interrupted"].includes(run.status));
        if (executionBlocker && !recoveryOnly) {
          return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        }

        const otherWakes = otherAuthorStop ? await otherAuthorsAtStop(rawTx, run, issueRow) : undefined;
        if (otherWakes && !otherWakes.length) return { outcome: { kind: "released" }, postCommitEffects: [], run: runSnapshot };
        const locked: LockedIssueExecution = { primaryIssue: toIssueSnapshot(issueRow), run: runSnapshot,
          recoveryOnly: recoveryOnly && !handoffAssigneeAgentId, ...(handoffAssigneeAgentId ? { handoffAssigneeAgentId } : {}) };
        const result = await fn(locked, { host: buildHost(tx, deps),
          transaction: buildTransaction(tx, deps, db, run, otherWakes ?? settledHoldWakeIds, issueRow) });
        if (ownRetryId && (result.outcome.kind !== "promoted" || result.outcome.run.wakeupRequestId !== ownRetryId)) {
          await recordNativeTerminalRecoveryIfNeeded(tx, run, issueRow, input.now, acknowledgedNativeStop);
        }
        // Explicit retry admission requires the exact source's task claim.
        // Preserve it only when the existing queue-first recovery policy
        // requests that retry. The clear/restore stays inside this task lock.
        if (run.runtimeMode === "legacy" && ["failed", "timed_out"].includes(run.status) &&
            run.contextSnapshot?.explicitUserContinuation && issueRow.executionRunId === run.id &&
            result.postCommitEffects.some(effect => effect.kind === "conversation_retry_requested" && effect.runId === run.id)) {
          await tx.update(issues).set({ executionRunId: run.id,
            executionAgentNameKey: issueRow.executionAgentNameKey,
            executionLockedAt: issueRow.executionLockedAt,
          }).where(and(eq(issues.companyId, input.companyId), eq(issues.id, issueRow.id),
            sql`${issues.executionRunId} is null`));
        }
        return { ...result, run: runSnapshot };
      });
    },
  };
}

export function createFreshIssueRunStore(
  rawTx: IssueAdmissionDbTransaction,
  companyId: string,
): FreshIssueRunStore<HeartbeatRunRow> {
  const tx = rawTx as unknown as Db;
  return {
    async refuseAutomaticSuccessor(issueId, runId, reconciliationActionId) {
      const [source] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
        issueId: heartbeatRuns.issueId, scheduledRetryReason: heartbeatRuns.scheduledRetryReason }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.issueId, issueId)));
      return !!source && refuseCapRetry(tx, source, reconciliationActionId);
    },
    async saveReceipt(input) {
      if (input.kind === "insert") {
        const [receipt] = await tx.insert(agentWakeupRequests).values({
          ...input.seed, companyId, status: "queued",
        }).returning();
        return receipt;
      }
      const [receipt] = await tx.update(agentWakeupRequests).set({
        payload: preserveWakeDispatchSlot(input.payload), status: "queued", error: null, finishedAt: null, updatedAt: new Date(),
      }).where(and(
        eq(agentWakeupRequests.id, input.wakeId),
        eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, input.agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId),
      )).returning();
      return receipt;
    },
    async readCommentCandidates({ issueId, agentId, handoffRunId, receiptScope, checkExecutionBlocker, reconciledUserId, conversationResetCommentId }) {
      const [handoff] = handoffRunId ? await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.id, handoffRunId), eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "issue_reassigned"),
        ne(heartbeatRuns.agentId, agentId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
        or(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.nativeIssueId, issueId)),
      )) : [];
      const candidates = receiptScope
        ? await tx.select({
            id: agentWakeupRequests.id,
            reason: agentWakeupRequests.reason,
            idempotencyKey: agentWakeupRequests.idempotencyKey,
            payload: agentWakeupRequests.payload,
            requestedByActorType: agentWakeupRequests.requestedByActorType,
            requestedByActorId: agentWakeupRequests.requestedByActorId,
          }).from(agentWakeupRequests).where(and(
            eq(agentWakeupRequests.companyId, companyId),
            inArray(agentWakeupRequests.agentId, handoff ? [agentId, handoff.agentId] : [agentId]),
            eq(agentWakeupRequests.status, "deferred_issue_execution"),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
            receiptScope.kind === "exact" ? eq(agentWakeupRequests.id, receiptScope.wakeId) : undefined,
            // The wake's actor need not be the author of every comment it carries.
            reconciledUserId ? sql`not exists (select 1 from ${issueComments} c
              where c.company_id = ${companyId} and c.issue_id = ${issueId}
                and (c.author_type = 'user' or c.author_user_id is not null) and c.author_user_id is distinct from ${reconciledUserId}
                and ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? c.id::text)` : undefined,
          )).orderBy(...wakeDispatchOrder)
        : [];
      const blocked = candidates.length > 0 && checkExecutionBlocker && await (
        conversationResetCommentId
          ? getExecutionBlocker(tx, companyId, issueId, { conversationResetCommentId })
          : getExecutionBlocker(tx, companyId, issueId)
      );
      // Fork: a run that takes saved messages with it leaves out those that a person's Stop gave back since.
      const returned = blocked ? new Set<string>() : await returnedByPersonStop(tx, companyId,
        candidates.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(isUuidLike));
      const kept = returned.size === 0 ? candidates : candidates.flatMap(wake => {
        const ids = queuedCommentIdsFromWakePayload(wake.payload), left = ids.filter(id => !returned.has(id.toLowerCase()));
        return left.length === ids.length ? [wake] : left.length ? [{ ...wake, payload: withQueuedCommentIdsInWakePayload(wake.payload, left) }] : [];
      });
      return { handoffAgentId: handoff?.agentId ?? null, candidates: blocked ? [] : kept };
    },
    readUndeliveredLegacyCommentIds(issueId, agentId, commentIds) {
      return undeliveredLegacyUserCommentIds(tx, companyId, issueId, agentId, commentIds);
    },
    notifyRunMilestones(issueId) {
      return notifyChatRunMilestones(tx, { companyId, issueId });
    },
    async insertQueuedRun(seed, continuation) {
      await notifyQueuedRunCommitted(tx, { companyId, agentId: seed.agentId, issueId: seed.issueId });
      return insertIssueRun(tx, { ...seed, companyId, status: "queued" }, continuation);
    },
    async bindReceipts({ wakeId, runId, failedChatRetryReceiptId, adopted }) {
      const inCompany = eq(agentWakeupRequests.companyId, companyId);
      const primaryReceipt = and(inCompany, eq(agentWakeupRequests.id, wakeId));
      const [primary] = await tx.update(agentWakeupRequests).set({ runId, updatedAt: new Date() })
        .where(primaryReceipt).returning({ issueId: sql<string>`${agentWakeupRequests.payload}->>'issueId'` });
      if (failedChatRetryReceiptId) {
        await tx.update(agentWakeupRequests).set({
          status: "coalesced", runId, finishedAt: new Date(), updatedAt: new Date(),
        }).where(and(inCompany, eq(agentWakeupRequests.id, failedChatRetryReceiptId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")));
      }
      if (adopted) {
        await tx.update(agentWakeupRequests).set({
          status: "coalesced", runId, finishedAt: new Date(), updatedAt: new Date(),
        }).where(and(inCompany, inArray(agentWakeupRequests.id, adopted.wakeIds)));
        await tx.update(agentWakeupRequests).set({ payload: preserveWakeDispatchSlot(adopted.payload) }).where(primaryReceipt);
      }
      if (primary?.issueId) await carryPermissionToNextRun(tx, { companyId, issueId: primary.issueId, runId });
      if (primary?.issueId) await upsertParkedAgentMessageNotice(tx, { companyId, issueId: primary.issueId });
    },
    orderCommentIds(issueId, commentIds) {
      return inSavedOrder(tx, companyId, issueId, commentIds);
    },
    async bindCarriedReceipt(wakeId, runId) {
      const [run] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "queued")));
      if (!run || !queuedCommentIdsFromRunContext({ wakeCommentIds: run.context?.carriedQuestionCommentIds }).length) return;
      const [receipt] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wakeId)));
      const ids = queuedCommentIdsFromRunContext(run.context);
      if (!receipt || !queuedCommentIdsFromWakePayload(receipt.payload).length || !ids.length) return;
      await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(receipt.payload, ids), updatedAt: new Date() })
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wakeId)));
    },
  };
}
