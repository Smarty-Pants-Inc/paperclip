import { predecessorSettlingElsewhere } from "./predecessor-settling-elsewhere.fork.js";
import { wakeOfNoUnknownAnswer } from "../answer-delivery-states.fork.js";
import { messageWaitForPersonDecision, PERSON_BLOCK_WAIT } from "../native-runtime/person-block.fork.js";
import { stoppedTurnNeverEnded } from "../native-runtime/ended-turn-unsaved.fork.js";
import { conversationOwedInputs, handedInputsAtDailyCap, unansweredHandedInputs } from "../conversation-owed-input.js";
import { notStopHeldAnswer, stopHeldAnswersFor } from "../../lib/person-stop-answer-hold.js";
import { wakeHoldsUnsettledAnswer } from "../question-response-delivery.js";
import { freshAfterUnfinishedRun, freshAskedFor } from "../native-runtime/last-saved-turn-pin.fork.js";
import { pendingSteeredWakeReleases, steeredReleaseHoldsChat } from "../pending-steered-wake-release.js";
import { exactRetryReason, noteRetryFreshReason } from "../native-runtime/retry-conversation.fork.js";
import { companyAdmitsRuns } from "../company-deletion-fence.js";
import { stampReadTrackedRun } from "../managed-ai-session-personal-use.js";
import { runOwingWarmClose } from "../warm-close-owed.js";
import { failedTurnStaysUnsaved } from "../native-runtime/ended-turn-unsaved.fork.js";
import { holdRefusedTaskAgain, refusedTextStands } from "../native-runtime/refused-conversation.fork.js";
import { lastTurnRefused } from "../native-runtime/native-provider-failure-evidence.js";
import { ISSUE_REVIEW_PATH_LOST_WAKE_REASON } from "../recovery/review-path-recovery.js";
import { recoverCommittedNativeChatResponse } from "../native-runtime/native-run-finalizer.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES, saveHoldSql } from "../native-runtime/saved-work-under-way.fork.js";
import { refusedStartKeepsSession } from "../native-runtime/native-turn-start-refusal.js";
import { wakeWorkspaceWaitersAfterRunEnded } from "../workspace-busy-wake-after-run-end.js";
import { hasCommittedNativeConversationTurnWait } from "../native-runtime/native-response-wake-wait.js";
import { QUEUED_MESSAGES_DELIVERED_REASON, TERMINAL_TASK_DEFERRED_WAKE_REASON, WAKE_DISPATCH_SLOT, isAutomaticSteeringWake,
  waitedOnSettledHoldSql, wakeDispatchesBefore, wakeDispatchesBeforeNewReceipt, wakeDispatchOrder } from "../../modules/wake-queue/index.js";
import { managedSandboxRequired } from "../managed-sandbox-host-floor.js";
import { connectionIntentService } from "../connection-intents.js";
import { redirectRefusal, refusalIntent } from "../recovery/continuation-refusal-relay.js";
import { verifyBlockerStallWake } from "../recovery/blocker-stall-wakeups.js";
import { workspaceWaitContext } from "../recovery/run-context-read.js";
import { availableMonitor, monitorCanStart, offerWaitingMonitors } from "./monitor-offers.js";
import { verifyIssueMonitorWake } from "../issue-monitors.js";
import { activeNativeMonitorRun, monitorHeldByAnotherTask } from "./issue-monitor-deferral.js";
import { pendingHeldReview } from "../held-github-review.js";
import { laterStatusHoldsReviewRequests } from "../superseded-review-stop.js";
import { CONTEXT_COMPACTION_WAKE_REASON, ContextCompactionError, isContextCompactionRun, readContextCompactionRequest } from "../context-compaction.js";
import {
  isProcessRunAdmissionClosed,
  isReattachPhaseActive as isProcessReattachPhaseActive,
  isReattachPhaseHoldingAgent as isProcessReattachPhaseHoldingAgent,
  reattachHoldScope as configuredReattachHoldScope,
  type ReattachHoldScope,
} from "./run-admission.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { heartbeatRunJsonKeys } from "./run-json-keys.js";
import { loadedRunColumns, lockedRun as runUnderLock, lockRunRow, toLoadedRun, type LoadedRun } from "./loaded-run.js";
import { blockedAfterContinuation, continuationDecisionCurrent, continueFreshInTransaction, freshContinuationKeepsSession, runRefusedBackup, waitingPersonReceipt, recoveryOwnsAutomaticWake, isFreshIsolatedContinuationWake, requiresCrashResume, restartOwnsKeep, nativeSessionKeepForSourceRun, nativeSessionUntouchedBySourceRun, settleCoalescedFreshContinuationHolds } from "../fresh-continuation-fallback.js";
import { answersBlockedTask, crashSourceStillSaved, automaticCrashResume } from "../native-runtime/native-terminal-hold.js";
import { neverStartedDispatchCancellationPredicate } from "../pre-dispatch-review-wait.js";
import { submitsNoTaskOpening } from "../execution-continuation.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "../native-runtime/native-checkpoint-resume-stop.js";
import { blockForProviderCrash } from "../native-interruption-continuation.js";
import { continueAfterFinishedDependencies, continueBackedOffTaskForPersonInput, rearmLimitReachedFreshContinuationChecks, savedInputContinuationSource, savedInputSessionDecision, savedCommentHandedBack } from "../fresh-continuation-fallback.js";
import { endedBeforeStartingWorkSql } from "../fresh-continuation-eligibility.js";
import { deliverContinuationAsRun, foldWaitingRetriesIntoContinuation, foldWaitingRetriesIntoRecordedContinuation, takeCancelledCrashStart, undeliveredContinuation,
  undeliveredContinuationContext } from "../fresh-continuation-retry-fold.js";
import { isRunControllerReady, lockRunControllerReadiness, refreshRunStartYieldIfStale } from "../run-start-handover.js";
import type { processRunDispatch } from "./process-run-dispatch.js";
import { agentRowIsFree } from "./run-slot-admission.js";
import type { RunDispatchScope } from "../run-dispatch-notifications.js";
import { deliveredQueuedCommentIds, undeliveredLegacyUserCommentIds } from "../queued-comment-delivery.js";
import { hasAutomaticInteractionDeliveryHold, INTERACTION_DELIVERY_DENIED, recheckQueuedRunInteractions, withInteractionDeliveryOrigin } from "../agent-interaction-delivery.js";
import { deferredWorkIntentWait } from "../work-intent-outbox.js";
import { notifyIssueGraphRecovery } from "../issue-recovery-notifications.js";
import { createHeartbeatTimerPolicy, readReservedRuns } from "./timer-policy.js";
import { QUEUED_RUN_AGING_MS, RECOVERY_WAKE_REASONS, createQueuedRunDispatcher, hasQueuedRunAged, isPersonRequestedRun, queuedRunDispatchClass } from "./queued-run-dispatch-order.js";
import { reserveAutomaticRunStart } from "../recovery/automatic-run-brake.js";
import { askedByPersonSql, queuedRunDispatchFacts } from "./queued-run-line.js";
import { QUEUED_RUN_ORDER_CONTEXT_KEYS } from "./queued-run-provenance.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { chatReplyDueUntil } from "../steered-wake-release.js";
import { PersistedExecutionWaitRefusal, unnamedExecutionWait, upsertParkedAgentMessageNotice, writeDeferredExecutionWait } from "../deferred-execution-wait.js";
import { assignmentWakePayloadSql, isAssignmentWakePayload, nativeReviewRepairIntentSql, nativeStatusWakeNotHeldByCompanyPauseSql, notifyDeferredExecutionWork, notifyNativeStatusWakeWork, systemWaitSql, notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import type { DeferredReceiptRecoveryOptions } from "../deferred-execution-notifications.js";
import { notifyQueuedRunCommitted, notifyQueuedRunDispatch, notifyRunDispatch } from "../run-dispatch-notifications.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";
import { notifyExternalConversationSettlement } from "../external-conversation-settlement-notifications.js";
import { notifyStatusCardIssueChange } from "../status-card-notifications.js";
import { notifyRoutineExecutionStatus } from "../routine-execution-status-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyExternalAgentSettlement } from "../../modules/external-agents/index.js";
import { notifyNativeStatusReassessment } from "../native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery, notifyUnsafeWorkspaceExportRunChange } from "../unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../instruction-collection-notifications.js";
import { notifyScheduledRetryCancellation } from "../scheduled-retry-cancellation-notifications.js";
import { notifyChatResponseAvailability } from "../chat-response-availability.js";
import { notifyChatInboundWakeNotices } from "../chat-inbound-wake-notice-notifications.js";
import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { assertTaskRetryConversationAllowed, deferRetryDuringSetupCleanup, PERSON_COMMENT_RETRY_WAITS, readTaskRetryIntent, readTaskRetryBoardMessageOrigin, requestPersonCommentRetry,
  restartHasSavedInput, retireSupersededTaskRetry, taskRetryMutationAllowed } from "../task-retry.js";
import { buildAcceptedConfirmationWakeFields, readStrandedAcceptedConfirmation } from "../stopped-accepted-confirmation.js";
import { applyPiChatModelCorrection, type PiChatModelRetrySelection } from "../native-runtime/pi-chat-model-retry.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { carrySavedStarts, isPersonsStart, refusedTaskAwaitsPerson, saveStartForPerson } from "../refused-task-hold.fork.js";
import { policyRefusalBlocksAgentComment } from "../issue-comment-wakeup.js";
import { runLinkRow, systemNoticePresentation } from "../recovery/notice-format.js";
import { recordedUserStop, requestedRunCancellation, userStopBoundaryAt } from "../run-cancellation.js";
import { actDuringSave, isSavedAct, keepsPersonAct, savedActGoesFirst, savedActSql, settleKeptActs } from "../acts-during-save.fork.js";
import { heldPersonDecision, noBlockedDecisionSql, noNewerTaskRunSql, personStopPressedAt, returnedPersonRetry, savedDecision, stoppersWordsAmong, savedReceiptCurrent, savedRunCurrent, type SavedDecision } from "../saved-receipt-authority.js";
import { isUnstartedTaskQuestionAnswer } from "../unstarted-task-question-answer.js";
import { withExternalAdmissionGuard } from "../../modules/external-agents/index.js";
import { isAgentAwaitingSetup } from "../../modules/agent-lifecycle/index.js";
import { normalizeAgentNameKey } from "./retries.js";
import { GROK_CHAT_FOLLOW_UP_RUN_KEY, publishActiveDotComment } from "../dot-assignment-follow-up.js";
import { publishActiveMuseComment } from "../muse-assignment-follow-up.js";
import {
  type WakeupOptions,
  mergeCoalescedContextSnapshot,
  enrichWakeContextSnapshot,
  hasInteractionContinuationWakeContext,
  isInteractionResolutionWakePayload,
} from "./run-preparation.js";
import { resolveExecutionWorkspaceReuseRequestForIssue } from "./workspaces.js";
import { canApplyTaskWorkspaceSelectionAtAdmission } from "../execution-workspace-policy.js";
import { inspectPendingTaskWorkspaceSelectionHold } from "../pending-task-workspace-recovery.js";
import {
  CHAT_COMPLETION_WAKE_REASON,
  isCompletedOnboardingHandoffWake,
} from "../chat-completion-delivery.js";
import { hasWorkspaceRestoreFailure } from "@paperclipai/shared";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId, readQueuedInteractionResponse } from "../queued-interaction-response.js";
import { listUnresolvedBlockerSummaries } from "../waiting-answer-on-blocked-task.fork.js";
import {
  isConversation,
  isWaitingConversation,
} from "../agent-conversations.js";
import { onboardingGreetingNeeded } from "../onboarding-chat.js";
import { primaryAgentLinkStopHoldsRun } from "../recovery/onboarding-first-task-wait.js";
import { ONBOARDING_CHAT_GREETING_REASON } from "../onboarding-chat-prompt.js";
import { legacyControllerClaim } from "../legacy-controller-lease.js";
import { createWorkScheduler } from "../work-scheduler.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { type createHeartbeatLifecycle, deferRunStartPluginEvent, takeDeferredRunStart } from "./run-lifecycle.js";
import { canRetryStoppedRun } from "../cancelled-native-startup.js";
import { getExecutionBlocker, hasPendingRunCleanup, holdRecoveryInFlight } from "../execution-blocker.js";
import { beforeCapTurn, capStart, refuseCapRetry } from "../native-runtime/cap-start.fork.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE } from "../native-runtime/native-tool-call-limit.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { quotaInputHasOtherAuthor } from "../native-runtime/first-turn-queued-input.js";
import { deferQueuedStatusRetry, retryOfHandedBackTurn } from "../native-runtime/native-status-retry-supersession.js";
import { carriesInput, keepsInputToOnePerson, undeliveredPreProviderInput } from "../pre-provider-input-carry.js";
import { liveHereOrElsewhere } from "./run-live-elsewhere.fork.js";
import { waitingTryIsForAnotherPerson } from "./waiting-try-person.fork.js";
import { nativeManualAdmissionHoldsExecution, nativePendingResumeHoldsExecution } from "../native-runtime/native-runner-ownership.js";
import {
  findPendingPluginTaskLeaseCleanup,
} from "../plugin-runner-task-cleanup-pending-error.js";
import { taskChatRetrySourceCleanupPending } from "../chat-channels/task-retry-authority.js";
import { githubBoardRetryOrigin } from "../chat-channels/github/task-retry-authorization.js";
import { GITHUB_REVIEW_REQUESTER_MISMATCH, GITHUB_REVIEW_SOURCE_UNAVAILABLE } from "../task-retry-eligibility.js";
import { validateNativeWorkspaceReconstruction } from "../native-runtime/native-workspace-reconstruction.js";
import { isConversationAdapter } from "../conversation-continuation.js";
import { parseIssueExecutionState } from "../issue-execution-policy.js";
import { recordExecutionWait } from "../execution-wait.js";
import {
  getNativeReviewAssignment,
  readNativeReviewAssignmentContext,
} from "../native-runtime/native-review-participant.js";
import { claimQueuedNativeReviewRun } from "../native-runtime/native-review-dispatch.js";
import { nativeCleanupHoldsAdmission } from "../native-runtime/native-cleanup-admission-hold.js";
import { adapterExecutionControls } from "../adapter-execution-control.js";
import { executionFailureRetryCount } from "../execution-recovery-attempt.js";
import {
  slackMentionAllowsRunStart,
  resumeDeferredChatWake,
  recordDeferredChatWakeDecline,
  clearDeferredChatWakeRetry,
  deferredChatWakeDeclineForError,
  DEFERRED_CHAT_WAKE_RETRY_KEY,
  assertDurableChatWakeupReceipt,
  assertDurableChatWakeupRequest,
  authorizeFailedChatRunRetryWake,
  FailedChatRunRetryAuthorizationError,
  unadmittedChatWakeupCondition,
} from "../durable-chat-wakeup.js";
import { agentService } from "../agents.js";
import { normalizeLegacyRunnerProvider } from "@paperclipai/adapter-utils";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import {
  and,
  asc,
  desc,
  eq,
  getTableColumns,
  gt,
  gte,
  inArray,
  isNotNull,
  isNull,
  lte,
  lt,
  ne,
  not,
  notInArray,
  or,
  sql,
  type SQL,
} from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { countRepeatedRefusal, FROM_OUTSIDE, isFromOutside, isMuseWireProvider, isOwnComputerAgent, ownerStartsTask, refuseOwnComputerStart, refuseOwnComputerWake } from "../../modules/external-agents/index.js";
import {
  afterTransactionCommit,
  agents,
  agentWakeupRequests,
  activityLog,
  budgetIncidents,
  budgetPolicies,
  chatConversations,
  chatEndpoints,
  companies,
  environments,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  instanceSettings as instanceSettingsTable,
  issueComments,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
  primaryAgentLinks,
} from "@paperclipai/db";
import {
  conflict,
  HttpError,
  notFound,
} from "../../errors.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { isUniqueViolation } from "../../db-errors.js";
import { calledOffAfter, fellOpeningTwice } from "../native-runtime/called-off-start.fork.js";
import { answerCameBack, liftBlockForReturnedAnswer, messageAfterStoppedFallKeepsConversation, returnedMessageKeepsConversation, returnedMessageMayStart, mayStartAfterStoppedStart } from "../native-runtime/crash-start-returned.fork.js";
import { publishLiveEvent } from "../live-events.js";
import { allocateHeartbeatRunEventSeq } from "../heartbeat-run-events.js";
import {
  CRASH_START_WAIT,
  DEFERRED_WAKE_CONTEXT_KEY,
  HANDED_ON_FOR,
  queuedCommentIdsFromWakePayload,
  returnedWakeCardClose,
  queuedCommentIdsFromRunContext,
  withQueuedCommentIdsInWakePayload,
  withQueuedCommentIdsInRunContext,
} from "../../lib/queued-comment-context.js";
import { mapWithConcurrency } from "../../lib/map-with-concurrency.js";
import { parseObject } from "../../adapters/utils.js";
import { isExternalChatWaitAuthorizationContention } from "../native-runtime/chat-attachment-reuse.js";
import { stalledConversationKeptFor } from "../native-runtime/kept-restart-source.fork.js";
import { chainCountsAfter, hasRunAfterStalledRun, heldAfterSecondStall, settleStalledHold, STALLED_CONVERSATION_KEPT, stalledTurnContinuationSource } from "../stalled-turn.fork.js";
import { savedMessageAwaitsEnvironment, startupStopHasLateWork } from "../native-runtime/startup-stop-release.fork.js";
import { personStartupStopDidNoProviderWork, stoppedFollowerDidNoProviderWork } from "../native-runtime/stopped-follower.js";
import { nativeRunOnlyWaitedForPredecessor, waitedRunActedForWriter } from "../native-local-process-stop.js";
import { checkPreTurnOpening, preTurnRetrySession, replacementRetryPin, samePreTurnWriter } from "../native-runtime/pre-turn-session.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import {
  CHAT_CONTROL_RECOVERY_ADMISSION_KEY,
  CHAT_CONTROL_RECOVERY_STOP_CODE,
  CHAT_CONTROL_RECOVERY_UNRESOLVED_CODE,
  chatControlRecoveryAdmission,
  readChatControlRecoveryAdmission,
  readChatControlNativeParent,
  readChatControlRecoveryStop,
} from "../chat-control-recovery-stop.js";
import {
  ISSUE_NEW_INPUT_ACTIVITY_ACTIONS,
  ISSUE_PROGRESS_ACTIVITY_ACTIONS,
  ISSUE_REWAKE_LOOKBACK_MS,
  ISSUE_REWAKE_RUN_SAMPLE_LIMIT,
  evaluateIssueRewakeThrottle,
  isThrottleCandidateIssueRewake,
  NATIVE_STATUS_COMMITTER_ACTOR_ID,
} from "../issue-rewake-throttle.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../execution-control-deadline.js";
import {
  ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
  findExistingIssueBlockersResolvedWakeForReadyState,
  isDependencyResolvedWakePayload,
  isOwedDependencyWake,
  dependencyResolvedWakePayloadSql,
  buildIssueBlockersResolvedWakeStateKey,
  REFUSED_TEXT_STANDS_REASON,
} from "../issue-dependency-wakeups.js";
import { isLastBlockerRemoval, removalForRun, removalOwnsDependencyWake, removalStillCurrent, settleRemovalReadiness } from "../last-blocker-removal.fork.js";
import { resumeIfPauseAlreadyReleased } from "../issue-tree-resume.js";
import {
  ISSUE_PAUSED_ERROR_CODE,
  ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
  isVerifiedIssueTreeControlInteractionWake,
  pauseSuppressionResult,
} from "../issue-tree-control.js";
import {
  buildExecutionWorkspaceAdapterConfig,
  isUnrunnableWorktreeCombo,
  parseIssueExecutionWorkspaceSettings,
  resolveEffectiveWorkspaceStrategyType,
  resolveExecutionWorkspaceMode,
  WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE,
  WORKSPACE_WORKTREE_REQUIRES_PROJECT_MESSAGE,
  WORKSPACE_WORKTREE_REQUIRES_PROJECT_REMEDIATION,
} from "../execution-workspace-policy.js";
import { isExecutionForcedToKubernetes } from "../execution-allowlist.js";
import { shouldUseIsolatedTaskDirectory } from "../isolated-task-directory.js";
import { readTaskDirectoryRetention } from "../isolated-task-directory-retention.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { readContinuationAttempt } from "../recovery/index.js";
import { AI_CONNECTION_POOL_WAIT_RETRY_REASON, PROVIDER_LIMIT_WAIT_RETRY_REASON, allowsDependencyBlockedWake, allowsIssueInteractionWake, extractWakeCommentIds, wakeChatConversationsConflict } from "../../modules/run-dispatch/index.js";
import { releaseProviderLimitWaits } from "./provider-limit-wait.js";
import { dispatchForAgent, outsideAgentDispatch } from "../agent-start-lock.js";
import { RUN_SLOT_ANSWER_MS, RUN_SLOT_OPEN_STARTS, gaveSlot, guaranteedStarts, joinAsks, lineUpForSlots, passOver, readRunForSlot, readRunsWaitingForSlot, runSlotMemory, runSlotShare, takeNextForSlot, usedModelSlot, type RunSlotAsks } from "./run-slot-priority.js";
import { chooseCodingProvider, readCoders } from "./coding-provider-choice.js";
import type { ModelSlots } from "./run-slot-settings.js";
import { AgentRunSlotsFull, ModelRunSlotsFull, ServerRunSlotsFull, assertNoExternalOverlapAndRunSlotFree, reservedPlaceFreeSql, reservedRunSql, readReservedRunIds, serverRunAtCapacity, serverRunHasRoomSql, serverRunLimit, memberWithOwnAgentSql } from "./run-slot-admission.js";
import { ageInLineSql, keptPlaceSql, runsWaitInLine } from "./place-in-line.fork.js";
import {
  evaluateAgentInvokability,
  evaluateAgentInvokabilityFromDb,
  shouldCancelRunsForNonInvokableAgent,
  type AgentOrgRow,
} from "../agent-invokability.js";
import { isHeartbeatWakeOnDemandEnabled, supportsUnscopedHeartbeat, supportsUnscopedTimerHeartbeat } from "../heartbeat-policy.js";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON, PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES as PRIMARY_AGENT_LINK_CODES, PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON, PRIMARY_AGENT_LINK_ORIGIN_KIND, isAgentStatusInvokable, isUuidLike } from "@paperclipai/shared";
import { retryChatControlAdmission } from "../chat-control-admission-retry.js";

import type { HeartbeatServiceOptions } from "../heartbeat.js";
import type { createHeartbeatRunState } from "./run-state.js";
import type { createHeartbeatRunPreparation } from "./run-preparation.js";
import type { HeartbeatRetryDependencies } from "./retries.js";
import type { createHeartbeatRecovery } from "./recovery.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "./recovery.js";
import { executeIssuePostCommitActions, type IssuePostCommitAction, type issueService } from "../issues.js";
import type { issueTreeControlService } from "../issue-tree-control.js";
import { hasPendingLinkedApproval } from "../issue-approvals.js";
import { classifyRunAttemptTrigger, type budgetService } from "../budgets.js";
import { isBoardOwnedBudgetBlock } from "../budget-block-ownership.js";
import type { instanceSettingsService } from "../instance-settings.js";
import type { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { handOverWaitingStarts, hasRetainedExternalChatRetry, isForTheHolder, KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS, wordsWaitBehindTheStart, worksOnTheirAccess, type IssueAttributionSnapshot, type PostCommitEffect as WakeQueuePostCommitEffect, type createWakeQueue } from "../../modules/wake-queue/index.js";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { emitSystemTaskBlockedAfterCommit } from "../product-telemetry.js";
import { runContextWithRedactionHistory } from "../run-secret-redaction.js";
import { pinnedColumn } from "../prepared-pins.js";
import { columnPlaceholder, preparedStatement, preparedStatements, supportsPreparedStatements } from "../prepared-statements.js";

type HeartbeatRun = typeof heartbeatRuns.$inferSelect;

// A decision under the lock, not a new receipt or a call to the preflight observer.
function skippedWake(reason: string) {
  return { kind: "skipped" as const, reason };
}

type DeferredScopeShape = `${"c" | "_"}${"r" | "_"}${"t" | "_"}`;
type DeferredScopeNoCutoffShape = `${"c" | "_"}${"r" | "_"}`;

function deferredScopeShape(companyId?: string, requestId?: string, cutoff?: Date | null): DeferredScopeShape {
  return `${companyId ? "c" : "_"}${requestId ? "r" : "_"}${cutoff ? "t" : "_"}`;
}

function deferredScopeNoCutoffShape(companyId?: string, requestId?: string): DeferredScopeNoCutoffShape {
  return `${companyId ? "c" : "_"}${requestId ? "r" : "_"}`;
}

const WAKEUP_PAYLOAD_ISSUE_UUID_SQL = sql`case when (${agentWakeupRequests.payload}->>'issueId') ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (${agentWakeupRequests.payload}->>'issueId')::uuid end`;

type HoldReadScope = {
  companyId?: string | ReturnType<typeof sql.placeholder>;
  requestId?: string | ReturnType<typeof sql.placeholder>;
};
type HoldReadCutoff = Date | ReturnType<typeof columnPlaceholder> | null;

function holdScopeParameters(shape: DeferredScopeShape | DeferredScopeNoCutoffShape) {
  return {
    companyId: shape[0] === "c" ? sql.placeholder("companyId") : undefined,
    requestId: shape[1] === "r" ? sql.placeholder("requestId") : undefined,
  };
}

function holdCutoffParameter(shape: DeferredScopeShape) {
  return shape[2] === "t" ? columnPlaceholder("cutoff", agentWakeupRequests.requestedAt) : null;
}

function parkedAgentTasksQuery(db: Db, scope: HoldReadScope) {
  return db.selectDistinct({ companyId: issues.companyId, issueId: issues.id })
    .from(agentWakeupRequests).innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId),
      sql`${issues.id}::text = ${agentWakeupRequests.payload}->>'issueId'`))
    .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
      scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.requestedByActorType} = 'agent'`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`));
}

const parkedAgentTasksStatements = preparedStatements((db: Db, shape: DeferredScopeNoCutoffShape) =>
  parkedAgentTasksQuery(db, holdScopeParameters(shape)).prepare(`heartbeat_parked_agent_tasks_${shape}`),
);

/** Fork: what a message's wait says once it was refused while the run before it was ending: its files, its sandbox or its session. */
const WAITS_FOR_ITS_END = ["workspace_repair_required", "controller_settling", "execution_settling", "remote_cleanup", "local_cleanup",
  "cleanup_pending", "process_running"];
/** Fork: so long after the last sign of the saving, a stopped run's sandbox and session may still be put away. It takes seconds. */
const PUT_AWAY_MS = 5 * 60_000;
/** Fork: nobody confirmed a person's Stop, the server ended the run at its deadline, and the run had done nothing. Then the hold leaves no
 * block and no card, so this is the only thing that still starts what was written after that Stop. */
const unconfirmedStopHeldNothingSql = sql`(${issueRecoveryActions.outcome} = 'false_positive' and ${issueRecoveryActions.cause} = ${EXECUTION_FINALIZATION_DEADLINE_EXCEEDED})`;

/** Fork: a person's message that waited behind a run that fell, and whose wait names no hold: it was saved while that run worked.
 * The end of that run's hold releases it like one that names the hold, as long as the task has had no newer run. Not after a
 * Stop, and not after a fresh continuation or a hold folded into one: that releases what waits itself. A run's context can be many megabytes: newer runs are looked
 * for by their own column first, each by its index, and the context is asked only of a run that has no such column. Not after somebody ended
 * a hold with "blocked" either. A Stop during the end of a run leaves no cancellation: resolvedHoldPersonPick compares its time. */
const waitedBehindRunSql = (hold: SQL, ended: SQL) => sql`(${hold} and ${issueRecoveryActions.evidence}->'freshContinuation' is null
  and ${issueRecoveryActions.evidence}->>'coalescedIntoRecoveryActionId' is null
  and ${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' is null
  and coalesce(${agentWakeupRequests.payload}#>>'{executionWait,reason}', 'execution_recovery') in ('execution_recovery', 'task_blocked')
  and ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null
  and coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb
  and exists (select 1 from heartbeat_runs fallen
    join issues task on task.company_id = fallen.company_id and task.id = ${issueRecoveryActions.sourceIssueId}
    where fallen.company_id = ${issueRecoveryActions.companyId}
      and fallen.id = ${canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)}
      and fallen.agent_id = ${agentWakeupRequests.agentId} and ${ended}
      and ${agentWakeupRequests.requestedAt} >= fallen.created_at
      and task.execution_run_id is null and task.assignee_agent_id = fallen.agent_id and task.status not in ('done', 'cancelled')
      and ${noNewerTaskRunSql(sql`fallen`, sql`task.id`)}))`;
// The last queued comment is the message, even when it joined an earlier request.
const messageAtSql = sql`coalesce((select message.created_at from issue_comments message
  where message.company_id = ${agentWakeupRequests.companyId} and message.issue_id = ${issueRecoveryActions.sourceIssueId}
    and message.id = ${canonicalExecutionUuid(sql`coalesce(${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeCommentIds,-1}', ${agentWakeupRequests.payload}->>'commentId')`)}
    and message.deleted_at is null), ${agentWakeupRequests.requestedAt})`;
const waitedBehindFallenRunSql = waitedBehindRunSql(sql`(${issueRecoveryActions.outcome} = 'restored' or ${unconfirmedStopHeldNothingSql}) and ${noBlockedDecisionSql({
  companyId: issueRecoveryActions.companyId, issueId: issueRecoveryActions.sourceIssueId,
  runId: sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`, messageAt: messageAtSql })}`,
sql`fallen.status in ('failed', 'timed_out', 'interrupted')`);
/** Fork: one Stop does release what somebody else wrote behind it: the one whose turn never ended (native-session-executor.ts, confirmedStop). Its run
 * is cancelled, and the server itself ends that hold with "blocked", at the moment that it records with it. A person's "blocked" comes later. The words of the person who pressed Stop stay, as after any Stop. */
const waitedBehindStoppedTurnSql = waitedBehindRunSql(sql`${issueRecoveryActions.outcome} = 'blocked'
  and date_trunc('milliseconds', ${issueRecoveryActions.resolvedAt}) = (${issueRecoveryActions.evidence}#>>'{automaticRecovery,recordedAt}')::timestamptz`,
  sql`fallen.status = 'cancelled' and fallen.result_json->>'turnStoppedAt' is not null and fallen.result_json->>'cancelledByUserId' <> ${agentWakeupRequests.requestedByActorId}`);

/** A person's saved request that waits on a hold that has since resolved, in dispatch order. */
function resolvedHoldHintsQuery(db: Db, scope: HoldReadScope & { issueId?: string; agentId?: string }, cutoff: HoldReadCutoff) {
  return db.select({ wake: agentWakeupRequests, action: issueRecoveryActions })
    .from(agentWakeupRequests).innerJoin(issueRecoveryActions, and(
      eq(issueRecoveryActions.companyId, agentWakeupRequests.companyId),
      eq(issueRecoveryActions.sourceIssueId, WAKEUP_PAYLOAD_ISSUE_UUID_SQL),
      sql`(${issueRecoveryActions.id} = ${canonicalExecutionUuid(sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}'`)}
        or ${waitedBehindFallenRunSql} or ${waitedBehindStoppedTurnSql})`,
      sql`${issueRecoveryActions.status} = 'resolved'`))
    .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
      scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
      scope.issueId ? sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}` : undefined,
      scope.agentId ? eq(agentWakeupRequests.agentId, scope.agentId) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.requestedByActorType} = 'user'`,
      // Fork: a hold that turned out to hold nothing also releases a message that waited for the stopped run's proof or its box.
      // No other pass would: those look at messages behind a hold that still stands. So does a Stop that ended the start the server owed after a crash.
      sql`(coalesce(${agentWakeupRequests.payload}->'executionWait'->>'reason', 'execution_recovery') in ('execution_recovery', 'task_blocked')
        or (${agentWakeupRequests.payload}->'executionWait'->>'reason' in (${sql.join(WAITS_FOR_ITS_END.map(reason => sql`${reason}`), sql`, `)})
          and ${issueRecoveryActions.evidence}->>'savedPersonWakeNoticeCommentId' is null)
        or (${issueRecoveryActions.outcome} = 'cancelled' and ${agentWakeupRequests.payload}->'executionWait'->>'reason' = ${sql.raw(`'${CRASH_START_WAIT}'`)})
        or (${issueRecoveryActions.outcome} = 'false_positive'
        and ${agentWakeupRequests.payload}->'executionWait'->>'reason' in ('previous_execution_unverified', 'execution_settling', 'remote_cleanup'))
        or (${unconfirmedStopHeldNothingSql} and ${agentWakeupRequests.payload}->'executionWait'->>'reason' = 'process_identity_missing'))`,
      sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
      // Fork: admission refuses these. The drains below take them, and pass over what is named here.
      sql`not (${savedActSql} and ${saveHoldSql})`,
      cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
    .orderBy(...wakeDispatchOrder).limit(50);
}

const resolvedHoldHintsStatements = preparedStatements((db: Db, shape: DeferredScopeShape) =>
  resolvedHoldHintsQuery(db, holdScopeParameters(shape), holdCutoffParameter(shape))
    .prepare(`heartbeat_resolved_hold_hints_${shape}`),
);

// Recovery can clear the task's execution pointer before the saved wake
// drains. Use the same binding as admission, including column-only runs.
// Read live bindings once per list, not once per waiting request. Both company IDs
// are required, but an unbound run must be left out of NOT IN or it hides every task.
function noActiveRunOnDeferredTask(companyId: HoldReadScope["companyId"]) {
  return sql`(${issues.companyId}, ${issues.id}::text) not in (
    with live as materialized (
      select ${heartbeatRuns.companyId}, ${boundRunIssueIdSql()} as task from ${heartbeatRuns}
      where ${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')
        ${companyId ? sql`and ${heartbeatRuns.companyId} = ${companyId}` : sql``}
    ) select company_id, task from live where task is not null
  )`;
}

function settledHoldWakesQuery(db: Db, scope: HoldReadScope, cutoff: HoldReadCutoff) {
  const wake = scope.companyId && scope.requestId && !cutoff
    ? { ...getTableColumns(agentWakeupRequests), id: pinnedColumn("heartbeat.settled-hold-wakes", agentWakeupRequests.id) }
    : agentWakeupRequests;
  return db.select({ wake, issue: issues,
    holdId: issueRecoveryActions.id,
    holdRunId: sql<string | null>`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')` })
    .from(agentWakeupRequests)
    .innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId),
      // As uuid: comparing the task id as text reads every task the agent was ever assigned.
      sql`${issues.id} = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL}`,
      eq(issues.assigneeAgentId, agentWakeupRequests.agentId), isNull(issues.executionRunId)))
    .innerJoin(companies, and(eq(companies.id, issues.companyId), sql`${companies.status} = 'active'`))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, agentWakeupRequests.companyId),
      eq(issueRecoveryActions.sourceIssueId, issues.id), sql`${issueRecoveryActions.status} in ('resolved', 'cancelled')`,
      // Its wait names the hold, or it is the owner's failed-turn retry of that hold's own run, saved behind the
      // run's lock before the run's release opened the hold.
      waitedOnSettledHoldSql(sql`${issueRecoveryActions.id}`,
        sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)))
    .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
      scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
      // A person's saved message has its own resumer above; a linked chat's, its own reauthorization.
      sql`(coalesce(${agentWakeupRequests.requestedByActorType}, '') <> 'user' or (${savedActSql} and ${saveHoldSql}))`,
      sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
      sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
      sql`coalesce(${agentWakeupRequests.payload}->'executionWait'->>'reason', 'execution_recovery') = 'execution_recovery'`,
      sql`not exists (select 1 from issue_recovery_actions open_hold where open_hold.company_id = ${issues.companyId}
        and open_hold.source_issue_id = ${issues.id} and open_hold.status in ('active', 'escalated'))`,
      noActiveRunOnDeferredTask(scope.companyId),
      cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
    .orderBy(asc(agentWakeupRequests.updatedAt), asc(agentWakeupRequests.id), desc(issueRecoveryActions.createdAt)).limit(50);
}

const settledHoldWakesStatements = preparedStatements((db: Db, shape: DeferredScopeShape) =>
  settledHoldWakesQuery(db, holdScopeParameters(shape), holdCutoffParameter(shape))
    .prepare(`heartbeat_settled_hold_wakes_${shape}`),
);

const deferredScopedProbeStatements = preparedStatements<"request" | "company_request", any, Db>((db, shape) =>
  db
    .select({
      status: agentWakeupRequests.status,
      reason: agentWakeupRequests.reason,
      requestedByActorType: agentWakeupRequests.requestedByActorType,
      idempotencyKey: agentWakeupRequests.idempotencyKey,
      hasExecutionWait: sql<boolean>`${agentWakeupRequests.payload}->'executionWait' is not null`,
      hasQueuedCommentInterrupt: sql<boolean>`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
      hasTaskRetryChat: sql<boolean>`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' is not null or ${agentWakeupRequests.payload}#>>'{taskRetry,queuedChatRequestId}' is not null`,
    })
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.id, sql.placeholder("requestId")),
      shape === "company_request" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
    ))
    .limit(1)
    .prepare(`heartbeat_deferred_scoped_probe_${shape}`),
);

const deferredPendingInterruptsStatements = preparedStatements<DeferredScopeShape, any, Db>((db, shape) =>
  db
    .select({ id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId })
    .from(agentWakeupRequests)
    .innerJoin(companies, eq(companies.id, agentWakeupRequests.companyId))
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
      sql`${companies.status} = 'active'`,
      sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
      lte(agentWakeupRequests.updatedAt, columnPlaceholder("staleBefore", agentWakeupRequests.updatedAt)),
      shape[2] === "t" ? gte(agentWakeupRequests.requestedAt, columnPlaceholder("cutoff", agentWakeupRequests.requestedAt)) : undefined,
    ))
    .orderBy(asc(agentWakeupRequests.updatedAt))
    .limit(50)
    .prepare(`heartbeat_deferred_pending_interrupts_${shape}`),
);

const touchDeferredWakeupStatement = preparedStatement<any, Db>((db) =>
  db
    .update(agentWakeupRequests)
    .set({ updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}` })
    .where(and(
      eq(agentWakeupRequests.id, sql.placeholder("id")),
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
    ))
    .prepare("heartbeat_touch_deferred_wakeup"),
);

// Only the board comments explicitly saved at a tree pause use the pause resumer.
// It adopts the existing receipt through normal admission, including any remaining ancestor hold.
const pauseResumeTrigger = sql`(${agentWakeupRequests.payload}->'executionWait'->>'trigger' in ('pause_lifted', 'reconciler_backstop')
  or (${agentWakeupRequests.payload}#>>'{executionWait,trigger}' = 'tree_hold_released'
    and ${agentWakeupRequests.payload}#>'{executionWait,savedAtPauseStop}' = 'true'::jsonb))`;

const deferredPauseLiftedStatements = preparedStatements<DeferredScopeShape, any, Db>((db, shape) =>
  db
    .select({ wake: agentWakeupRequests })
    .from(agentWakeupRequests)
    .innerJoin(issues, and(
      eq(issues.companyId, agentWakeupRequests.companyId),
      sql`${issues.id} = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL}`,
      eq(issues.assigneeAgentId, agentWakeupRequests.agentId),
      isNull(issues.executionRunId),
      sql`${issues.status} not in ('done', 'cancelled')`,
    ))
    .innerJoin(companies, and(eq(companies.id, agentWakeupRequests.companyId), sql`${companies.status} = 'active'`))
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
      isNull(agentWakeupRequests.runId),
      pauseResumeTrigger,
      sql`(${agentWakeupRequests.payload}->'executionWait'->>'reason' in ('company.inactive', 'agent.not_invokable', 'wake_lost') or coalesce(${agentWakeupRequests.payload}->'executionWait'->'savedAtPauseStop' = 'true'::jsonb, false))`,
      sql`${agentWakeupRequests.requestedByActorType} = 'user'`,
      sql`(${issues.conversationAgentId} is null or ${issues.conversationUserId} = ${agentWakeupRequests.requestedByActorId} or coalesce(${agentWakeupRequests.payload}->>'mutation', '') <> 'annotation_reaction')`,
      sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
      sql`exists (select 1 from agents pause_agent where pause_agent.id = ${agentWakeupRequests.agentId}
        and pause_agent.status not in ('paused', 'terminated', 'pending_approval'))`,
      sql`NOT EXISTS (SELECT 1 FROM heartbeat_runs live_issue_run
        WHERE live_issue_run.company_id = ${issues.companyId}
          AND (live_issue_run.context_snapshot->>'issueId' = ${issues.id}::text
            OR live_issue_run.native_issue_id = ${issues.id})
          AND live_issue_run.status IN ('queued', 'running', 'scheduled_retry'))`,
      shape[2] === "t" ? gte(agentWakeupRequests.requestedAt, columnPlaceholder("cutoff", agentWakeupRequests.requestedAt)) : undefined,
    ))
    .orderBy(asc(agentWakeupRequests.updatedAt))
    .limit(50)
    .prepare(`heartbeat_deferred_pause_lifted_${shape}`),
);

const deferredSavedIssueWakesStatement = preparedStatement<any, Db>((db) =>
  db
    .select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.companyId, sql.placeholder("companyId")),
      eq(agentWakeupRequests.agentId, sql.placeholder("agentId")),
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
      isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${sql.placeholder("issueId")}`,
    ))
    .prepare("heartbeat_deferred_saved_issue_wakes"),
);

const deferredCurrentWakePayloadStatement = preparedStatement<any, Db>((db) =>
  db
    .select({ payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.id, sql.placeholder("id")),
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
    ))
    .prepare("heartbeat_deferred_current_wake_payload"),
);

const deferredOrphanedChatWakesStatements = preparedStatements<DeferredScopeNoCutoffShape, any, Db>((db, shape) =>
  db
    .select({
      id: agentWakeupRequests.id,
      companyId: agentWakeupRequests.companyId,
      issueId: sql<string | null>`${agentWakeupRequests.payload}->>'issueId'`,
    })
    .from(agentWakeupRequests)
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
      isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
      sql`EXISTS (SELECT 1 FROM chat_actions chat_wake_source WHERE chat_wake_source.company_id = ${agentWakeupRequests.companyId}
        AND chat_wake_source.id = ${agentWakeupRequests.id} AND chat_wake_source.kind = 'inbound_wakeup')`,
      sql`NOT EXISTS (SELECT 1 FROM issues chat_wake_issue WHERE chat_wake_issue.company_id = ${agentWakeupRequests.companyId}
        AND chat_wake_issue.id = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL})`,
    ))
    .limit(50)
    .prepare(`heartbeat_deferred_orphaned_chat_wakes_${shape}`),
);

const deferredStrandedQueuesStatements = preparedStatements<DeferredScopeShape, any, Db>((db, shape) =>
  db
    .select({ wake: agentWakeupRequests })
    .from(agentWakeupRequests)
    .innerJoin(issues, and(
      eq(issues.companyId, agentWakeupRequests.companyId),
      sql`${issues.id} = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL}`,
      or(
        eq(issues.assigneeAgentId, agentWakeupRequests.agentId),
        sql`${agentWakeupRequests.payload} #>> '{_paperclipWakeContext,wakeReason}' = 'issue_comment_mentioned'`,
      ),
    ))
    .innerJoin(companies, and(eq(companies.id, issues.companyId), sql`${companies.status} = 'active'`))
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, wakeOfNoUnknownAnswer,
      isNull(issues.executionRunId),
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
      or(
        and(
          sql`jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'`,
          sql`${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb`,
        ),
        sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
        sql`${agentWakeupRequests.payload}->>'mutation' = 'annotation_reaction'`,
        dependencyResolvedWakePayloadSql,
        assignmentWakePayloadSql, savedActSql, systemWaitSql,
      ),
      sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
      shape[1] === "r" ? undefined : sql`coalesce((${agentWakeupRequests.payload} #>> ${`{${DEFERRED_CHAT_WAKE_RETRY_KEY},nextAttemptAt}`})::timestamptz <= now(), true)`,
      noActiveRunOnDeferredTask(holdScopeParameters(shape).companyId),
      shape[2] === "t" ? gte(agentWakeupRequests.requestedAt, columnPlaceholder("cutoff", agentWakeupRequests.requestedAt)) : undefined,
    ))
    .orderBy(asc(agentWakeupRequests.updatedAt))
    .limit(50)
    .prepare(`heartbeat_deferred_stranded_queues_${shape}`),
);

function deferredLatestIssueRunQuery(
  db: Db,
  companyId: string | ReturnType<typeof sql.placeholder>,
  issueId: string | ReturnType<typeof sql.placeholder>,
) {
  // Each key has its own company/time index. Check binding precedence before taking a winner:
  // a newer run can mention this task in its context but belong to another one.
  const newest = (key: SQL) => sql`(select id, created_at from ${heartbeatRuns}
    where company_id = ${companyId} and ${key} and ${boundRunIssueIdSql()} = ${issueId}
    order by created_at desc, id desc limit 1)`;

  // A context key with spaces around it, which the binding would trim, isn't found here. Nothing writes one,
  // and looking for it would read every run without a task column.
  const latestId = sql`select id from (
    ${newest(sql`native_issue_id = ${issueId}`)} union all
    ${newest(sql`issue_id = ${issueId}`)} union all
    ${newest(sql`context_snapshot->>'issueId' = ${issueId}`)} union all
    ${newest(sql`context_snapshot->>'taskId' = ${issueId}`)}
  ) candidates order by created_at desc, id desc limit 1`;
  return db
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      status: heartbeatRuns.status,
      finishedAt: heartbeatRuns.finishedAt,
      startedAt: heartbeatRuns.startedAt,
      runtimeMode: heartbeatRuns.runtimeMode,
      errorCode: heartbeatRuns.errorCode,
      sourceVersion: sql<string>`${heartbeatRuns}.xmin::text`,
    })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} = (${latestId})`));
}

const deferredLatestIssueRunStatement = preparedStatement((db: Db) =>
  deferredLatestIssueRunQuery(db, sql.placeholder("companyId"), sql.placeholder("issueId"))
    .prepare("heartbeat_deferred_latest_issue_run"),
);

const deferredInterruptedQueuesStatements = preparedStatements<DeferredScopeShape, any, Db>((db, shape) =>
  db
    .select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId })
    .from(agentWakeupRequests)
    .innerJoin(heartbeatRuns, and(
      sql`${heartbeatRuns.resultJson}->>'queuedCommentInterruptQueueId' = ${agentWakeupRequests.id}::text`,
      eq(heartbeatRuns.companyId, agentWakeupRequests.companyId),
      eq(heartbeatRuns.agentId, agentWakeupRequests.agentId),
    ))
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
      sql`${heartbeatRuns.status} = 'cancelled'`,
      sql`${heartbeatRuns.runtimeMode} = 'legacy'`,
      sql`${companies.status} = 'active'`,
      shape[2] === "t" ? gte(heartbeatRuns.createdAt, columnPlaceholder("cutoff", heartbeatRuns.createdAt)) : undefined,
    ))
    .prepare(`heartbeat_deferred_interrupted_queues_${shape}`),
);

const nativeStatusWakeFields = { candidate: agentWakeupRequests, nativeReviewRepair: nativeReviewRepairIntentSql };
const nativeStatusWakeCandidatesStatements = preparedStatements<DeferredScopeNoCutoffShape, any, Db>((db, shape) =>
  db
    .select(nativeStatusWakeFields)
    .from(agentWakeupRequests)
    .where(and(
      shape[0] === "c" ? eq(agentWakeupRequests.companyId, sql.placeholder("companyId")) : undefined,
      shape[1] === "r" ? eq(agentWakeupRequests.id, sql.placeholder("requestId")) : undefined,
      sql`${agentWakeupRequests.requestedByActorType} = 'system'`,
      sql`${agentWakeupRequests.requestedByActorId} = 'native-status-committer'`,
      sql`${agentWakeupRequests.status} IN ('queued', 'claimed')`,
      isNull(agentWakeupRequests.runId),
      nativeStatusWakeNotHeldByCompanyPauseSql,
    ))
    .orderBy(...wakeDispatchOrder)
    .limit(sql.placeholder("limit"))
    .prepare(`heartbeat_native_status_wake_candidates_${shape}`),
);

const nativeStatusWakeDispatchLookupStatement = preparedStatement<any, Db>((db) =>
  db
    .select({
      status: agentWakeupRequests.status,
      reason: agentWakeupRequests.reason,
      runId: agentWakeupRequests.runId,
      finishedAt: agentWakeupRequests.finishedAt,
      error: agentWakeupRequests.error,
      throttledNextAllowedAt: sql<string | null>`${agentWakeupRequests.payload}->'heartbeatSkip'->>'nextAllowedAt'`,
    })
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.companyId, sql.placeholder("companyId")),
      sql`${agentWakeupRequests.requestedByActorType} = 'system'`,
      sql`${agentWakeupRequests.requestedByActorId} LIKE 'native-status-wake-dispatch:%'`,
      eq(agentWakeupRequests.requestedByActorId, sql.placeholder("dispatchActorId")),
    ))
    .orderBy(desc(agentWakeupRequests.requestedAt))
    .limit(1)
    .prepare("heartbeat_native_status_wake_dispatch_lookup"),
);

const nativeStatusWakeClaimStatements = preparedStatements<"claimed" | "queued", any, Db>((db, shape) =>
  db
    .update(agentWakeupRequests)
    .set({
      status: "claimed",
      claimedAt: sql`${columnPlaceholder("now", agentWakeupRequests.claimedAt)}`,
      error: null,
      updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}`,
    })
    .where(and(
      eq(agentWakeupRequests.id, sql.placeholder("id")),
      isNull(agentWakeupRequests.runId),
      shape === "claimed" ? sql`${agentWakeupRequests.status} = 'claimed'` : sql`${agentWakeupRequests.status} = 'queued'`,
    ))
    .returning({ id: agentWakeupRequests.id })
    .prepare(`heartbeat_native_status_wake_claim_${shape}`),
);

const nativeStatusWakeTargetIssueStatement = preparedStatement<any, Db>((db) =>
  db
    .select({
      status: issues.status,
      statusVersion: issues.statusVersion,
      assigneeAgentId: issues.assigneeAgentId,
    })
    .from(issues)
    .where(and(eq(issues.id, sql.placeholder("issueId")), eq(issues.companyId, sql.placeholder("companyId"))))
    .limit(1)
    .prepare("heartbeat_native_status_wake_target_issue"),
);

type HeartbeatTx = Parameters<Parameters<Db["transaction"]>[0]>[0];

const nativeStatusWakeRecoverUpdateStatement = preparedStatement<any, HeartbeatTx>((tx) =>
  tx
    .update(agentWakeupRequests)
    .set({
      status: sql`${sql.placeholder("status")}`,
      runId: sql`${sql.placeholder("runId")}::uuid`,
      finishedAt: sql`${sql.placeholder("finishedAt")}::timestamptz`,
      error: sql`${sql.placeholder("error")}`,
      updatedAt: sql`${columnPlaceholder("updatedAt", agentWakeupRequests.updatedAt)}`,
    })
    .where(and(eq(agentWakeupRequests.id, sql.placeholder("id")), isNull(agentWakeupRequests.runId)))
    .prepare("heartbeat_native_status_wake_recover_update"),
);

const nativeStatusWakePriorDeliveryUpdateStatement = preparedStatement<any, HeartbeatTx>((tx) =>
  tx
    .update(agentWakeupRequests)
    .set({
      status: "coalesced",
      runId: sql`${sql.placeholder("runId")}::uuid`,
      finishedAt: sql`${columnPlaceholder("now", agentWakeupRequests.finishedAt)}`,
      error: null,
      updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}`,
    })
    .where(eq(agentWakeupRequests.id, sql.placeholder("id")))
    .prepare("heartbeat_native_status_wake_prior_delivery_update"),
);

const nativeStatusWakeSkipUpdateStatement = preparedStatement<any, HeartbeatTx>((tx) =>
  tx
    .update(agentWakeupRequests)
    .set({
      status: "skipped",
      finishedAt: sql`${columnPlaceholder("now", agentWakeupRequests.finishedAt)}`,
      error: sql`${sql.placeholder("error")}`,
      updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}`,
    })
    .where(eq(agentWakeupRequests.id, sql.placeholder("id")))
    .prepare("heartbeat_native_status_wake_skip_update"),
);

const nativeStatusWakeRequeueThrottledStatement = preparedStatement<any, Db>((db) =>
  db
    .update(agentWakeupRequests)
    .set({
      status: "queued",
      claimedAt: null,
      finishedAt: null,
      error: null,
      updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}`,
    })
    .where(and(eq(agentWakeupRequests.id, sql.placeholder("id")), isNull(agentWakeupRequests.runId)))
    .prepare("heartbeat_native_status_wake_requeue_throttled"),
);

const nativeStatusWakeDeliverUpdateStatement = preparedStatement<any, HeartbeatTx>((tx) =>
  tx
    .update(agentWakeupRequests)
    .set({
      status: sql`${sql.placeholder("status")}`,
      runId: sql`${sql.placeholder("runId")}::uuid`,
      finishedAt: sql`${sql.placeholder("finishedAt")}::timestamptz`,
      error: sql`${sql.placeholder("error")}`,
      updatedAt: sql`${columnPlaceholder("updatedAt", agentWakeupRequests.updatedAt)}`,
    })
    .where(eq(agentWakeupRequests.id, sql.placeholder("id")))
    .prepare("heartbeat_native_status_wake_deliver_update"),
);

const nativeStatusWakeErrorRequeueStatement = preparedStatement<any, Db>((db) =>
  db
    .update(agentWakeupRequests)
    .set({
      status: "queued",
      claimedAt: null,
      error: sql`${sql.placeholder("error")}`,
      updatedAt: sql`${columnPlaceholder("now", agentWakeupRequests.updatedAt)}`,
    })
    .where(and(
      eq(agentWakeupRequests.id, sql.placeholder("id")),
      sql`${agentWakeupRequests.status} = 'claimed'`,
      isNull(agentWakeupRequests.runId),
    ))
    .prepare("heartbeat_native_status_wake_error_requeue"),
);
type QueuedRunCandidate = Pick<HeartbeatRun, "id" | "companyId" | "agentId" | "status" | "invocationSource" | "createdAt"
  | "startedAt" | "wakeupRequestId" | "retryOfRunId" | "scheduledRetryAt" | "scheduledRetryAttempt" | "scheduledRetryReason"
  | "contextSnapshot"> & { configurationSupersessionReady?: boolean };
type DirectClaimHint = {
  run: typeof heartbeatRuns.$inferSelect;
  agent: typeof agents.$inferSelect;
};
/** Fork: an agent in the line: how many runs it has at work, and the places of its waiting runs in the line. */
type AgentInLine = { agentId: string; running: number; places: number[]; /** Only runs that go before the line can start, so its place is theirs. */ onlyEarly?: boolean; /** It has more at work than the line knew: it gets its turn later. */ again?: boolean };
type QueuedDispatchRequest = {
  attachSetupRequest: boolean;
  retryRefused: boolean;
  continuesChain: boolean;
  triedRunIds: ReadonlySet<string>;
  directHint?: DirectClaimHint;
  // Claim only the agent's reserved runs (reservedRunSql): the drain's first pass.
  // Fork: and as many others as the agent has free reserved places (reservedPlaceFreeSql).
  reservedOnly: boolean;
  inLine: boolean; // Fork: the line of waiting runs asked for this pass.
  onlyRunId?: string; // Fork: and for this run alone.
  exceptRunIds?: ReadonlySet<string>; // Fork: and for one run of the agent that is none of these.
  onePlace?: boolean; // Fork: and for one run, whichever comes first.
  turn?: AgentInLine; // Fork: and only while the agent has no more at work than the line counted.
  cannotStart?: Set<string>; // Fork: gets the agent when it has no free place or may not work: none of its runs can start now.
  // Claim only these runs: the ones a free place was given to (run-slot-priority.ts).
  onlyRunIds?: ReadonlySet<string>;
};
// What a dispatch pass returns when it did not run (another server has the agent's), when no place was free, and for a run that waits no more.
const NOT_ASKED: Array<typeof heartbeatRuns.$inferSelect> = [], NO_PLACE: typeof NOT_ASKED = [], MODEL_FULL: typeof NOT_ASKED = [], GONE: typeof NOT_ASKED = [];
type HeartbeatRunState = ReturnType<typeof createHeartbeatRunState>;
type RunPreparation = ReturnType<typeof createHeartbeatRunPreparation>;

/** Queue policy uses the service's lifecycle effects and process-wide ownership sets. */
export interface HeartbeatQueueDependencies extends Pick<HeartbeatRetryDependencies,
  "setWakeupStatus" | "appendRunEvent" | "finalizeAgentStatus" |
  "getAgentInvokability" | "getWorktreeExecutionCutoff" | "applyRunDispatchPostCommitEffects">,
  Pick<RunPreparation, "toAgentOrgRow" | "listCompanyAgentOrgRows" |
    "resolveResponsibleUserIdForRun" | "getIssueExecutionContext" |
    "getRoutineEnvForExecutionIssue" | "resolveResponsibleUserIdForRunSeed">,
  Pick<HeartbeatRunState, "getAgent" | "getRun" | "resolveExplicitResumeSessionOverride" |
    "resolveSessionBeforeForWakeup" | "hasResolvablePriorSessionWorkspaceForWake">,
  Pick<ReturnType<typeof createHeartbeatLifecycle>, "setRunStatusFromLive"> {
  sweepPendingCleanupLeases: ReturnType<typeof createHeartbeatRecovery>["sweepPendingCleanupLeases"];
  options: Pick<HeartbeatServiceOptions, "beforeChatControlRecoveryCheck">;
  issuesSvc: Pick<ReturnType<typeof issueService>, "getDependencyReadiness" | "listDependencyReadiness" | "updateForCompany">;
  treeControlSvc: Pick<ReturnType<typeof issueTreeControlService>, "getActivePauseHoldGate">;
  budgets: Pick<ReturnType<typeof budgetService>, "getInvocationBlock">
    & Partial<Pick<ReturnType<typeof budgetService>, "recordRunAttempt" | "markRunAttemptPreLeaseFailed">>;
  instanceSettings: Pick<ReturnType<typeof instanceSettingsService>, "getExperimental">;
  runDispatch: Pick<ReturnType<typeof createRunDispatch>, "cancelStaleQueuedRun">;
  wakeQueue: Pick<ReturnType<typeof createWakeQueue>, "preflightIssueWake" | "admitIssueWake">;
  activeRunExecutions: Set<string>;
  activeRunExecutionPromises: Set<Promise<void>>;
  activeWakeupPromises: Set<Promise<unknown>>;
  liveRunExecutions: { has(id: string): boolean };
  isHeartbeatRunTerminalStatus: (status: string | null | undefined) => boolean;
  isSameTaskScope: (left: string | null, right: string | null) => boolean;
  runTaskKey: (run: HeartbeatRun) => string | null;
  filterZombieCoalesceTarget: <T extends { id: string; status: string }>(run: T | null, live: { has(id: string): boolean }) => T | null;
  getSchedulingSuppression: () => Promise<{ suppressed: boolean; reason: "worktree_instance" | "database_restore_in_progress" | "task_drain" | null }>;
  isRunAdmissionClosed?: () => boolean;
  localDispatch?: ReturnType<typeof processRunDispatch>;
  isReattachPhaseActive?: () => boolean;
  isReattachPhaseHoldingAgent?: (agentId: string) => boolean;
  reattachHoldScope?: ReattachHoldScope;
  /** Before a dispatch pass, refresh admission inputs that have gone stale; null when current. */
  refreshRunAdmission?: () => Promise<void> | null;
  canStartNewExternalBotWork: (agent: typeof agents.$inferSelect) => Promise<boolean>;
  /** `claim` is the queued-to-running claim the caller made for this execution. */
  executeRun: (runId: string, runOptions?: { claim?: HeartbeatRun }) => Promise<void>;
  onClaimedRunPrefetch?: (run: typeof heartbeatRuns.$inferSelect, agent: typeof agents.$inferSelect) => void;
  releaseIssueExecutionAndPromote: (run: Pick<HeartbeatRun, "id" | "companyId">, options?: { suppressImmediateRecovery?: boolean; resumeStrandedQueue?: boolean; strandedCommentRequestId?: string; settledRecoveryHoldId?: string; deferredPostCommitEffects?: WakeQueuePostCommitEffect[] }) => Promise<unknown>;
  /** Admits a saved task Retry (run-control). */
  resumeTaskRetry?: (companyId: string, requestId: string) => Promise<unknown>;
  applyWakeQueuePostCommitEffects: (effects: WakeQueuePostCommitEffect[]) => Promise<void>;
  publishRunLifecyclePluginEvent: (run: HeartbeatRun) => void;
  cancelRunInternal: (runId: string, reason?: string,
    options?: { errorCode?: string; resultJson?: Record<string, unknown>; expectedStatus?: "running"; finishRecordedStop?: boolean }) => Promise<unknown>;
  cancelActiveForAgentInternal: (agentId: string, reason: string) => Promise<unknown>;
  resumeExecutionWaitComments: (scope?: DeferredReceiptRecoveryOptions) => Promise<unknown>;
  resumeQueuedCommentInterrupt: (companyId: string, queueId: string) => Promise<unknown>;
  resumeSavedLegacyComments: (companyId: string, queueId: string) => Promise<unknown>;
  formatIssueIdentifierLink: (identifier: string | null, fallback: string) => string;
}




export { DEFERRED_WAKE_CONTEXT_KEY } from "../../lib/queued-comment-context.js";

export const EXECUTION_PATH_HEARTBEAT_RUN_STATUSES = [
  "queued",
  "running",
  "scheduled_retry",
] as const;


export class ChatControlRecoveryUnresolvedError extends Error {
  constructor() {
    super(
      "Run admission could not acquire its database locks after bounded retries. No provider work started. Review database contention and send a fresh request; this attempt will not automatically retry.",
    );
  }
}

const RUNNING_ISSUE_WAKE_REASONS_REQUIRING_FOLLOWUP = new Set([
  CHAT_COMPLETION_WAKE_REASON,
  "approval_approved",
  ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
  "issue_recovery_action_restored",
]);


export function shouldRequireIssueCommentForWake(
  contextSnapshot: Record<string, unknown> | null | undefined,
) {
  if (contextSnapshot?.skipIssueComment === true) return false;

  const wakeReason = readNonEmptyString(contextSnapshot?.wakeReason);
  return (
    wakeReason === "issue_assigned" ||
    wakeReason === "execution_review_requested" ||
    wakeReason === "execution_approval_requested" ||
    wakeReason === "execution_changes_requested"
  );
}

export function shouldDeferFollowupWakeForSameIssue(input: {
  activeRunStatus: string | null | undefined;
  isSameExecutionAgent: boolean;
  wakeCommentId: string | null | undefined;
  forceFreshSession: boolean;
}) {
  // A comment follow-up or explicit fresh-session wake needs a new run boundary.
  if (!input.isSameExecutionAgent) return false;
  if (input.activeRunStatus !== "running") return false;
  if (input.wakeCommentId) return true;
  if (input.forceFreshSession) return true;
  return false;
}

export function shouldQueueFollowupForRunningIssueWake(input: {
  contextSnapshot: Record<string, unknown> | null | undefined;
  wakeCommentId: string | null;
}) {
  if (input.wakeCommentId) return true;
  // A structured interaction response is new input just like a comment. It
  // must run after the turn that created the interaction instead of being
  // merged into that still-running turn.
  if (
    readNonEmptyString(input.contextSnapshot?.interactionId) &&
    readNonEmptyString(input.contextSnapshot?.interactionStatus)
  ) {
    return true;
  }
  const wakeReason = readNonEmptyString(input.contextSnapshot?.wakeReason);
  if (wakeReason === "issue_children_completed" && (
    input.contextSnapshot?.onboardingCompletion === true ||
    (input.contextSnapshot?.statusDecisionSource === "native_status_decision" &&
      readNonEmptyString(input.contextSnapshot?.nativeChildCompletionDecisionId))
  )) return true;
  return Boolean(
    wakeReason && RUNNING_ISSUE_WAKE_REASONS_REQUIRING_FOLLOWUP.has(wakeReason),
  );
}

/** Agent Chat outbox receipts. The outbox, not a skipped receipt, owns a capped message. */
const CONVERSATION_COMMENT_KEY_PREFIX = "conversation-comment:";
const QUEUED_RUN_CLAIM_ATTEMPTS_PER_PASS = 24;
const QUEUED_RUN_RESUME_AGENT_CONCURRENCY = 4;
const QUEUED_RUN_CLAIM_BACKOFF_BASE_MS = 5_000;
const QUEUED_RUN_CLAIM_BACKOFF_MAX_MS = 60_000;
const QUEUED_PERSON_RUN_CLAIM_BACKOFF_MS = 2_000;
const HELD_AGENT_RETRY_MS = 1_000;
function dailyLimitConversationRefusal(cap: { reason: string; observed: number; limit: number }) {
  // No receipt is written, so the person's message stays owed in the outbox
  // until the limit resets (agent-conversations.ts conversationDeliveryHold).
  return conflict("Agent reached its daily limit", { reason: cap.reason, observed: cap.observed, limit: cap.limit });
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

export async function claimDueTimerHeartbeatForAgent(
  db: Db,
  agent: typeof agents.$inferSelect,
  now: Date,
  intervalSec: number,
) {
  // With cross-process work the occurrence is due by the database clock, read in
  // this guarded update, never by the discovering host's clock.
  const databaseClock = crossProcessWorkEnabled();
  const claimedAt = databaseClock ? sql<Date>`clock_timestamp()` : now;
  const dueBefore = databaseClock ? sql<Date>`clock_timestamp() - make_interval(secs => ${intervalSec})`
    : new Date(now.getTime() - intervalSec * 1000);
  const claimed = await db.transaction(async tx => {
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
    return tx
      .update(agents)
      .set({ lastHeartbeatAt: claimedAt, updatedAt: claimedAt })
      .where(and(
        eq(agents.id, agent.id),
        eq(agents.companyId, agent.companyId),
        or(
          lte(agents.lastHeartbeatAt, dueBefore),
          and(isNull(agents.lastHeartbeatAt), lte(agents.createdAt, dueBefore)),
        ),
      ))
      .returning({ id: agents.id })
      .then((rows) => rows[0] ?? null);
  });
  if (!claimed) return null;
  return { wasFirstHeartbeat: !agent.lastHeartbeatAt };
}


/** Queue admission and dispatch share the service lifecycle callbacks and execution ownership. */
// Wake admissions that have not committed their wake and run yet. Process-wide, like
// the pending-wake set: a server replacement loses these, and only these, pending wakes.
/** Rolls back a claim whose server closed run admission while it was being taken. */
class RunAdmissionClosedDuringClaim extends Error {}

const unsavedWakeAdmissions = new Set<object>();
export function unsavedWakeAdmissionCount() { return unsavedWakeAdmissions.size; }

interface PluginWorkerWait {
  scheduler: ReturnType<typeof createWorkScheduler>;
}

const pluginWorkerWaitsByDb = new WeakMap<Db, Map<string, PluginWorkerWait>>();
// Runs this process released after its local worker failed to start. Each is
// released here at most once; a peer with a ready worker can claim it meanwhile.
const pluginWorkerFailuresByDb = new WeakMap<Db, Set<string>>();
const MAX_PLUGIN_WORKER_FAILURES = 1_000;

export async function notifyOtherAgentsQueuedOnSettledIssue(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "companyId" | "agentId" | "runtimeMode" | "contextSnapshot">): Promise<boolean> {
  const issueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
  if (run.runtimeMode !== "native" || !issueId) return false;
  const [waiting] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.status, "queued"),
    ne(heartbeatRuns.agentId, run.agentId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
  )).limit(1);
  if (!waiting) return false;
  await db.transaction(tx => notifyQueuedRunDispatch(tx, { companyId: run.companyId }));
  return true;
}

/** Fork: whether the end of a stopped run may still free its task by itself. While its files are being saved, and then until its
 * sandbox and its session are put away: another server may be doing that, and here only a refusal is seen. */
function stoppedRunStillEnds(hold: { createdAt: Date; evidence: Record<string, unknown> }, now = Date.now()) {
  const activeAt = hold.evidence.systemRecoveryActiveAt;
  return holdRecoveryInFlight(hold, now) || now < Math.max(hold.createdAt.getTime(), typeof activeAt === "number" ? activeAt : 0) + PUT_AWAY_MS;
}
/** A saved receipt a recovery hold refused keeps its Pause marks (deferred-execution-wait.ts).
 * While that hold still blocks its task, admitting it again would only be refused again,
 * so it waits for the hold to clear rather than being retried on every pass. */
async function stillHeldByRecovery(db: Db, wake: { companyId: string; payload: Record<string, unknown> | null },
  issueId: string) {
  return Boolean(readNonEmptyString(parseObject(parseObject(wake.payload).executionWait).recoveryActionId)
    && await getExecutionBlocker(db, wake.companyId, issueId));
}

export function createHeartbeatQueue(db: Db, dependencies: HeartbeatQueueDependencies) {
  const {
    setRunStatusFromLive,
    setWakeupStatus,
    appendRunEvent,
    releaseIssueExecutionAndPromote,
    applyWakeQueuePostCommitEffects,
    issuesSvc,
    options,
    publishRunLifecyclePluginEvent,
    finalizeAgentStatus,
    getAgent,
    cancelRunInternal,
    toAgentOrgRow,
    getAgentInvokability,
    budgets,
    activeRunExecutions,
    treeControlSvc,
    runDispatch,
    applyRunDispatchPostCommitEffects,
    resolveResponsibleUserIdForRun,
    getIssueExecutionContext,
    isHeartbeatRunTerminalStatus,
    liveRunExecutions,
    getSchedulingSuppression,
    isRunAdmissionClosed: isStartAdmissionClosed = isProcessRunAdmissionClosed,
    localDispatch,
    isReattachPhaseActive = isProcessReattachPhaseActive,
    isReattachPhaseHoldingAgent = isProcessReattachPhaseHoldingAgent,
    reattachHoldScope = configuredReattachHoldScope(),
    refreshRunAdmission = refreshRunStartYieldIfStale,
    resumeExecutionWaitComments,
    getWorktreeExecutionCutoff,
    resumeQueuedCommentInterrupt,
    resumeSavedLegacyComments,
    cancelActiveForAgentInternal,
    listCompanyAgentOrgRows,
    executeRun,
    onClaimedRunPrefetch,
    canStartNewExternalBotWork,
    activeRunExecutionPromises,
    activeWakeupPromises,
    instanceSettings,
    getRun,
    sweepPendingCleanupLeases,
    resolveExplicitResumeSessionOverride,
    resolveSessionBeforeForWakeup,
    hasResolvablePriorSessionWorkspaceForWake,
    getRoutineEnvForExecutionIssue,
    resolveResponsibleUserIdForRunSeed,
    formatIssueIdentifierLink,
    wakeQueue,
    isSameTaskScope,
    runTaskKey,
    filterZombieCoalesceTarget,
  } = dependencies;

  const isReattachHolding = (agentId?: string) => reattachHoldScope === "agent"
    ? agentId !== undefined && isReattachPhaseHoldingAgent(agentId)
    : isReattachPhaseActive();
  const isRunAdmissionClosed = (agentId?: string) => isStartAdmissionClosed() || isReattachHolding(agentId)
    || (localDispatch !== undefined && !isRunControllerReady());

  const { parseHeartbeatPolicy, getHeartbeatDailyCapBlock, hasActionableTimerWork, nextTimerHeartbeatAt } = createHeartbeatTimerPolicy(db);

  // claimQueuedRun works from the caller's copy of a queued run. Another
  // dispatcher (an overlapping server during a swap) may have started and even
  // finished that run since, so every cancellation it makes is a
  // compare-and-set from "queued": it never overwrites a newer outcome.
  async function cancelRunIfStillQueued(runId: string, patch: Partial<typeof heartbeatRuns.$inferInsert>,
    onQueuedCancellation?: (tx: Db, cancelled: typeof heartbeatRuns.$inferSelect) => Promise<void>, stillDue?: (tx: Db) => Promise<boolean>) {
    const write = onQueuedCancellation || stillDue
      ? await setRunStatusFromLive(runId, "cancelled", ["queued"], patch, undefined, undefined, { onQueuedCancellation, stillDue })
      : await setRunStatusFromLive(runId, "cancelled", ["queued"], patch);
    return write.updated ? write.run : null;
  }

  async function cancelQueuedRunForHeartbeatDailyCap(
    run: typeof heartbeatRuns.$inferSelect,
    dailyCapBlock: NonNullable<
      Awaited<ReturnType<typeof getHeartbeatDailyCapBlock>>
    >,
  ) {
    const now = new Date();
    const reason =
      "Cancelled because the agent reached a per-day heartbeat budget cap before adapter invocation";
    const cancelled = await cancelRunIfStillQueued(run.id, {
      finishedAt: now,
      error: reason,
      errorCode: dailyCapBlock.reason,
      resultJson: {
        ...parseObject(run.resultJson),
        stopReason: dailyCapBlock.reason,
        observed: dailyCapBlock.observed,
        limit: dailyCapBlock.limit,
        effectiveTimeoutSec: 0,
        timeoutConfigured: false,
        timeoutSource: "heartbeat_daily_cap_gate",
        timeoutFired: false,
      },
      // In one transaction: a failure in between would leave the messages with a run that never starts, and nobody would owe them.
    }, releaseConversationCommentsForDailyCap);
    if (!cancelled) return null;

    await setWakeupStatus(run.wakeupRequestId, "skipped", {
      finishedAt: now,
      error: reason,
    });

    await appendRunEvent(cancelled, {
      eventType: "lifecycle",
      stream: "system",
      level: "warn",
      message: reason,
      payload: {
        reason: dailyCapBlock.reason,
        observed: dailyCapBlock.observed,
        limit: dailyCapBlock.limit,
      },
    });

    await releaseIssueExecutionAndPromote(cancelled, {
      suppressImmediateRecovery: true,
    });

    return cancelled;
  }

  /**
   * A chat message accepted before the limit was reached must not be consumed
   * when dispatch then cancels its run at the limit. Releasing the outbox key
   * on its receipts (the run's own and any coalesced into it) makes the
   * message owed again; the outbox holds it until the limit resets.
   */
  async function releaseConversationCommentsForDailyCap(tx: Db, run: typeof heartbeatRuns.$inferSelect) {
    const scope = and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId));
    const onRun = or(eq(agentWakeupRequests.runId, run.id),
      run.wakeupRequestId ? eq(agentWakeupRequests.id, run.wakeupRequestId) : undefined);
    // An ended turn gives several messages back on one wake. The original requests of those that had joined it
    // still hold their outbox keys.
    const context = parseObject(run.contextSnapshot);
    const issueId = run.nativeIssueId ?? run.issueId ?? readNonEmptyString(context.issueId);
    const wakeIds = ({ payload }: { payload: Record<string, unknown> | null }) =>
      [...queuedCommentIdsFromWakePayload(payload), payload?.commentId, parseObject(payload?.[DEFERRED_WAKE_CONTEXT_KEY]).wakeCommentId];
    const { held: runHeld, owed } = issueId && isUuidLike(issueId)
      ? await handedInputsAtDailyCap(tx, run.companyId, run.agentId, issueId, run.id) : { held: [], owed: [] };
    // Another live wake may carry the message under a different key. Leave it with that wake.
    const liveStatuses = ["queued", "claimed", "deferred_issue_execution"];
    const live = issueId ? await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(and(scope, sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
        inArray(agentWakeupRequests.status, liveStatuses),
        // The cancelled run's own wake is marked skipped after this commit.
        run.wakeupRequestId ? ne(agentWakeupRequests.id, run.wakeupRequestId) : undefined)) : [];
    const held = new Set([...runHeld, ...live.flatMap(wakeIds).filter((id): id is string => typeof id === "string")]);
    const key = (id: string) => CONVERSATION_COMMENT_KEY_PREFIX + id;
    const keys = owed.filter(id => !held.has(id)).map(key);
    // A cancelled run still releases its own keys, but not of a message that left it for another run or that another live
    // owner has. A run that names no message can't tell, so it releases them all.
    const carried = [...queuedCommentIdsFromRunContext(context), readNonEmptyString(context.wakeCommentId)].filter(id => id !== null);
    const ordinary = and(onRun, notInArray(agentWakeupRequests.idempotencyKey, [...held].map(key)),
      carried.length ? inArray(agentWakeupRequests.idempotencyKey, carried.map(key)) : undefined);
    const owned = and(scope, sql`${agentWakeupRequests.idempotencyKey} like ${CONVERSATION_COMMENT_KEY_PREFIX + "%"}`,
      or(ordinary, and(notInArray(agentWakeupRequests.status, liveStatuses),
        inArray(agentWakeupRequests.idempotencyKey, keys))));
    const receipts = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(owned)
      .orderBy(asc(agentWakeupRequests.id)).for("update");
    if (!receipts.length) return;
    // Register the recovery signal before the write it announces.
    await notifyIssueGraphRecovery(tx, { companyId: run.companyId, runId: run.id });
    await tx.update(agentWakeupRequests).set({
      idempotencyKey: null,
      payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb)
        || jsonb_build_object('releasedConversationCommentKey', ${agentWakeupRequests.idempotencyKey})`,
      updatedAt: new Date(),
    }).where(and(owned, inArray(agentWakeupRequests.id, receipts.map(row => row.id))));
  }

  async function markTimerHeartbeatChecked(
    agentId: string,
    source: WakeupOptions["source"],
  ) {
    if (source !== "timer") return;
    await db.transaction(async tx => {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      const now = new Date();
      await tx.update(agents).set({ lastHeartbeatAt: now, updatedAt: now })
        .where(eq(agents.id, agentId));
    });
  }

  const claimDueTimerHeartbeat = (agent: typeof agents.$inferSelect, now: Date, intervalSec: number) =>
    claimDueTimerHeartbeatForAgent(db, agent, now, intervalSec);

  async function listQueuedRunDependencyReadiness(
    companyId: string,
    queuedRuns: Array<Pick<HeartbeatRun, "contextSnapshot">>,
  ) {
    const issueIds = [
      ...new Set(
        queuedRuns
          .map((run) =>
            readNonEmptyString(parseObject(run.contextSnapshot).issueId),
          )
          .filter((issueId): issueId is string => Boolean(issueId)),
      ),
    ];
    if (issueIds.length === 0) {
      return new Map<
        string,
        Awaited<ReturnType<typeof issuesSvc.getDependencyReadiness>>
      >();
    }
    return issuesSvc.listDependencyReadiness(companyId, issueIds);
  }

  /**
   * Fork: of these runs, the ones whose task has open blockers. The agent's own line (queued-run-line.ts) asks the same question and puts
   * them last, so none of them holds a place for an agent that has another run. Only the order of the agents uses it: the claim decides what begins.
   */
  async function runsBehindOpenBlockers(runs: Array<{ id: string; agentId: string; companyId: string; issueId: string | null }>): Promise<Set<string>> {
    const waiting = new Set<string>();
    if (new Set(runs.map(run => run.agentId)).size < 2) return waiting;
    try {
      for (const companyId of new Set(runs.map(run => run.companyId))) {
        const own = runs.filter(run => run.companyId === companyId && run.issueId && isUuidLike(run.issueId));
        if (!own.length) continue;
        const readiness = await issuesSvc.listDependencyReadiness(companyId, own.map(run => run.issueId!));
        for (const run of own) if (readiness.get(run.issueId!)?.isDependencyReady === false) waiting.add(run.id);
      }
      return waiting;
    } catch (err) {
      logger.warn({ errorCode: boundedErrorFields(err).errorCode }, "could not read which queued runs wait for other tasks; asking the agents in the order of their oldest runs");
      return new Set();
    }
  }

  async function countRunningRunsForAgent(agentId: string) {
    const [{ count }] = await db
      .select({ count: sql<number>`count(*)` })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.agentId, agentId),
          // Written into the text, so a kept plan can use the index of queued and running runs.
          sql`${heartbeatRuns.status} = 'running'`,
        ),
      );
    return Number(count ?? 0);
  }

  type ChatControlRecoveryGateContext = {
    inTransaction: boolean;
    issueOwner?: {
      assigneeAgentId: string | null;
      conversationAgentId: string | null;
      statusVersion: number;
      executionRunId: string | null;
      checkoutRunId: string | null;
      workspacePendingSelection?: typeof issues.$inferSelect["workspacePendingSelection"];
    };
    lockedRun?: typeof heartbeatRuns.$inferSelect;
    chatControlProfilePatch?: Record<string, unknown>;
  };

  async function withChatControlRecoveryGate(
    run: typeof heartbeatRuns.$inferSelect,
    stage: "claim" | "dispatch",
    onClear: (
      tx: Db,
      gateContext?: ChatControlRecoveryGateContext,
    ) => Promise<typeof heartbeatRuns.$inferSelect | null>,
    nativeRecovery = false,
    gateOptions?: { deferClaimProfilePatch?: boolean; loaded?: LoadedRun | null },
  ) {
    const issueId = readNonEmptyString(
      parseObject(run.contextSnapshot).issueId,
    );
    if (!issueId || run.invocationSource !== "automation") return onClear(db, { inTransaction: false });
    await options.beforeChatControlRecoveryCheck?.({
      runId: run.id,
      issueId,
      stage,
    });
    if (stage === "dispatch" && nativeRecovery) {
      // Protected historical/already-admitted owners did not previously take
      // this fence's locks. A fresh exact read keeps unrelated Board contention
      // from turning their recovery into a new admission failure.
      const [current] = await db
        .select()
        .from(heartbeatRuns)
        .where(
          and(
            eq(heartbeatRuns.id, run.id),
            eq(heartbeatRuns.companyId, run.companyId),
            eq(heartbeatRuns.agentId, run.agentId),
            eq(heartbeatRuns.status, "running"),
          ),
        )
        .limit(1);
      if (
        current &&
        current.wakeupRequestId === run.wakeupRequestId &&
        parseObject(current.contextSnapshot).issueId === issueId
      ) {
        const admission = readChatControlRecoveryAdmission(current);
        const expected = readChatControlRecoveryAdmission(run);
        if (
          expected !== "invalid" &&
          (admission === "admitted" ||
            (admission === "historical" && expected === "historical"))
        )
          return onClear(db, { inTransaction: false });
      }
    }
    let terminal: typeof heartbeatRuns.$inferSelect | null = null;
    try {
      const attempt = () => db.transaction(async (tx) => {
        terminal = null;
        // Same queue-edit lock order, then the close committer's conversation
        // row. NOWAIT releases partial locks on contention. Claim defers to the
        // queue; dispatch retries this transaction before considering failure.
        const [issue] = await tx
          .select({
            id: issues.id,
            assigneeAgentId: issues.assigneeAgentId,
              conversationAgentId: issues.conversationAgentId,
            statusVersion: issues.statusVersion,
            executionRunId: issues.executionRunId,
            checkoutRunId: issues.checkoutRunId,
            workspacePendingSelection: issues.workspacePendingSelection,
          })
          .from(issues)
          .where(
            and(eq(issues.id, issueId), eq(issues.companyId, run.companyId)),
          )
          .for("update", { noWait: true })
          .limit(1);
        if (!issue) return null;
        const runScope = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId));
        const [wakeRows, currentRows] = await Promise.all([
          run.wakeupRequestId
            ? tx
                .select()
                .from(agentWakeupRequests)
                .where(
                  and(
                    eq(agentWakeupRequests.id, run.wakeupRequestId),
                    eq(agentWakeupRequests.companyId, run.companyId),
                    eq(agentWakeupRequests.agentId, run.agentId),
                  ),
                )
                .for("update", { noWait: true })
                .limit(1)
            : Promise.resolve([]),
          lockRunRow(tx, runScope, gateOptions?.loaded, { noWait: true }),
        ]);
        const wake = wakeRows[0] ?? null;
        const current = await runUnderLock(tx, runScope, currentRows, gateOptions?.loaded);
        if (
          !current ||
          current.status !== (stage === "claim" ? "queued" : "running")
        )
          return null;
        const admission = readChatControlRecoveryAdmission(current);
        const expectedAdmission = readChatControlRecoveryAdmission(run);
        const admissionLost =
          expectedAdmission !== "historical" && admission === "historical";
        if (
          stage === "dispatch" &&
          nativeRecovery &&
          !admissionLost &&
          (admission === "historical" || admission === "admitted")
        )
          return onClear(tx as unknown as Db, {
            inTransaction: true,
            issueOwner: issue,
            lockedRun: current,
          });
        // A new warm child can inherit a prior runner's PID during preparation.
        // Those fields do not prove this run's turn was dispatched.
        // Exact admitted/historical recovery retains its existing ownership;
        // a marked, unadmitted bootstrap must earn admission even after crash.
        const proof =
          admission === "invalid" || admissionLost
            ? { kind: "unresolved" as const }
            : await readChatControlRecoveryStop(
                tx as unknown as Db,
                {
                  companyId: run.companyId,
                  issueId,
                  agentId: run.agentId,
                  sourceRunId: run.id,
                },
                true,
                {
                  lockedInTransaction: true,
                  run: current,
                  wake: wake ?? undefined,
                },
              );
        // This is the final task → receipt → run lock before a queued
        // automation run starts. An intervening decision revokes the claim.
        const removal = stage === "claim" && proof.kind === "clear" ? await removalForRun(tx as unknown as Db, current) : null;
        const ready = removal ? await settleRemovalReadiness(tx as unknown as Db, removal, issueId, "pending") : true;
        const revoked = ready !== true;
        if (proof.kind === "clear" && !revoked) {
          const chatControlProfilePatch =
            stage === "claim" || admission === "required"
              ? {
                  [CHAT_CONTROL_RECOVERY_ADMISSION_KEY]:
                    chatControlRecoveryAdmission(
                      current,
                      stage === "dispatch"
                        ? "admitted"
                        : admission === "admitted"
                          ? "admitted"
                          : "required",
                    ),
                }
              : undefined;
          const deferPatch = Boolean(
            stage === "claim" && gateOptions?.deferClaimProfilePatch,
          );
          if (chatControlProfilePatch && !deferPatch)
            await tx
              .update(heartbeatRuns)
              .set({
                runnerProfileJson: {
                  ...parseObject(current.runnerProfileJson),
                  ...chatControlProfilePatch,
                },
                updatedAt: new Date(),
              })
              .where(eq(heartbeatRuns.id, current.id));
          return onClear(tx as unknown as Db, {
            inTransaction: true,
            issueOwner: issue,
            lockedRun: current,
            ...(deferPatch && chatControlProfilePatch ? { chatControlProfilePatch } : {}),
          });
        }
        if (proof.kind === "unresolved" && stage === "claim") return null;
        const now = new Date();
        const stopped = proof.kind === "stopped";
        // A superseded unstarted removal is a stale queue decision, not
        // an unknown interruption that must hold subsequent saved comments.
        const code = typeof ready !== "boolean" ? "issue_dependencies_blocked" : revoked ? "issue_execution_lock_changed" : stopped
          ? CHAT_CONTROL_RECOVERY_STOP_CODE
          : CHAT_CONTROL_RECOVERY_UNRESOLVED_CODE;
        const error = revoked ? "The task no longer needs this dependency wake" : stopped
          ? "Automatic continuation stopped by the committed chat conversation close. Send a new request in chat or on the task to start fresh work."
          : "Automatic continuation source could not be verified before provider admission. Review the task and send a fresh request; this attempt will not automatically retry.";
        await notifyChatRunMilestones(tx, { companyId: current.companyId, issueId });
        await notifyInstructionCollection(tx, { companyId: current.companyId, runId: current.id });
        await notifyExternalAgentSettlement(tx, { companyId: current.companyId, runId: current.id });
        await notifyCancelledWorkspacePreservation(tx, { companyId: current.companyId, runId: current.id });
        await notifyExecutionRunWork(tx, { companyId: current.companyId, agentId: current.agentId, runId: current.id });
        await notifyUnsafeWorkspaceExportRunChange(tx, current);
        [terminal] = await tx
          .update(heartbeatRuns)
          .set({
            status: stopped || revoked ? "cancelled" : "failed",
            errorCode: code,
            error,
            finishedAt: now,
            resultJson: {
              ...parseObject(current.resultJson),
              ...(revoked ? { stopReason: code, timeoutSource: "stale_queued_run_gate", timeoutFired: false } : {}),
              automaticRecovery: {
                code,
                providerDispatched: false,
                ...(stopped
                  ? {
                      sourceRunId: proof.sourceRunId,
                      conversationId: proof.conversationId,
                      publicationId: proof.publicationId,
                    }
                  : {}),
              },
            },
            updatedAt: now,
          })
          .where(
            and(
              eq(heartbeatRuns.id, current.id),
              eq(heartbeatRuns.status, current.status),
            ),
          )
          .returning();
        if (!terminal) return null;
        if (current.wakeupRequestId)
          await tx
            .update(agentWakeupRequests)
            .set({
              status: stopped || revoked ? "skipped" : "failed",
              error,
              finishedAt: now,
              updatedAt: now,
            })
            .where(
              and(
                eq(agentWakeupRequests.id, current.wakeupRequestId),
                eq(agentWakeupRequests.companyId, current.companyId),
                eq(agentWakeupRequests.agentId, current.agentId),
                eq(agentWakeupRequests.runId, current.id),
                ne(agentWakeupRequests.status, "cancelled"),
              ),
            );
        await tx
          .update(issues)
          .set({
            executionRunId: null,
            executionAgentNameKey: null,
            executionLockedAt: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(issues.companyId, current.companyId),
              eq(issues.id, issueId),
              eq(issues.executionRunId, current.id),
            ),
          );
        return null;
      });
      // Two servers that claim one run at the same moment refuse each other here. While places go by priority both ask again,
      // else neither starts it, and a lesser one takes the place.
      const result = stage === "dispatch" || runSlotShare() !== null
        ? await retryChatControlAdmission(attempt)
        : await attempt();
      if (terminal) {
        const settled = terminal as typeof heartbeatRuns.$inferSelect;
        // At dispatch the run was running and ended without writeRunStatus:
        // wake its workspace-busy waiters now that the end has committed.
        if (stage === "dispatch") await wakeWorkspaceWaitersAfterRunEnded(db, settled.id);
        publishLiveEvent({
          companyId: settled.companyId,
          type: "heartbeat.run.status",
          payload: {
            runId: settled.id,
            agentId: settled.agentId,
            status: settled.status,
            errorCode: settled.errorCode,
            error: settled.error,
          },
        });
        publishRunLifecyclePluginEvent(settled);
        if (stage === "dispatch")
          await finalizeAgentStatus(settled.agentId, "cancelled");
      }
      return result;
    } catch (error) {
      if (!isExternalChatWaitAuthorizationContention(error)) throw error;
      if (stage === "dispatch") {
        // No effect was admitted. Let the existing setup-failure path settle
        // this attempt distinctly; it must not become a successful close.
        throw new ChatControlRecoveryUnresolvedError();
      }
      return null;
    }
  }

  // Run admission can close (SIGTERM drain, or the hand-over yield) while
  // claimQueuedRun awaits its checks, after its first admission check passed.
  // Checked again inside the claim's transaction, right after the write that
  // moves the run to running: throwing rolls the whole claim back, so the run,
  // its wake and the task's execution lock stay exactly as they were, queued
  // for the serving server.
  function confirmRunAdmissionStillOpen(claimedRun: unknown, agentId: string) {
    if (claimedRun && isRunAdmissionClosed(agentId)) throw new RunAdmissionClosedDuringClaim();
  }

  async function confirmSharedAdmission(tx: Pick<Db, "execute">) {
    if (!isRunControllerReady() || !(await lockRunControllerReadiness(tx))) {
      throw new RunAdmissionClosedDuringClaim();
    }
  }

  const CLOSED_TASK_CONTINUATION = { error: "The task was closed before this continuation started.",
    errorCode: "issue_closed_before_start" };
  const RECOVERY_NO_LONGER_NEEDED = { error: "The task no longer needed this recovery run when its turn came.",
    errorCode: "recovery_no_longer_needed" };

  /**
   * A system recovery run waits behind people's work, so by its turn the task
   * may have moved on. It is still needed only while its agent still owns the
   * task and no other run continues it: none started after it was queued,
   * none running, and no queued non-recovery run (a person's or an
   * assignment's). Of two queued recovery runs for one task, the newer one stays.
   */
  async function recoveryRunNoLongerNeeded(run: typeof heartbeatRuns.$inferSelect, issueId: string,
    task: { assigneeAgentId: string | null }, seen?: { finishedTurn?: boolean }) {
    if (run.wakeupRequestId) {
      const [request] = await db.select({ actor: agentWakeupRequests.requestedByActorType }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, run.wakeupRequestId)));
      // A person asked for this one (a board restore): it is theirs to keep.
      if (request?.actor === "user") return false;
    }
    if (task.assigneeAgentId !== run.agentId) return true;
    const owes = await finishedChatTurnOwes(run, issueId);
    if (seen) seen.finishedTurn = owes !== null;
    if (owes === false) return true;
    const recoveryReasons = sql.join([...RECOVERY_WAKE_REASONS].map(reason => sql`${reason}`), sql`, `);
    // The run it recovers is never newer work, whatever the two rows' timestamps say.
    const notOwnRuns = [run.id, run.retryOfRunId, readNonEmptyString(parseObject(run.contextSnapshot).previousRunId)]
      .filter((id): id is string => Boolean(id && isUuidLike(id)));
    const [other] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      notInArray(heartbeatRuns.id, notOwnRuns),
      or(
        // Ran after this one was queued: the task already continued.
        gt(heartbeatRuns.startedAt, run.createdAt),
        eq(heartbeatRuns.status, "running"),
        and(eq(heartbeatRuns.status, "queued"), or(
          sql`coalesce(${heartbeatRuns.contextSnapshot}->>'wakeReason', '') not in (${recoveryReasons})`,
          gt(heartbeatRuns.createdAt, run.createdAt))),
      ),
    )).limit(1);
    return Boolean(other);
  }

  /**
   * For a run that continues a finished chat turn: whether a person's message
   * from before that turn finished is still unanswered. Null when the run it
   * continues is not a finished chat turn. Before a claim the turn publishes
   * its own reply first; under a claim's lock (`claim`) this only reads.
   */
  async function finishedChatTurnOwes(run: typeof heartbeatRuns.$inferSelect, issueId: string, claim?: Db) {
    const read = claim ?? db;
    if (!run.retryOfRunId || !(await hasCommittedNativeConversationTurnWait(read, { companyId: run.companyId, issueId,
      runId: run.retryOfRunId, agentId: run.agentId }))) return null;
    // A reply that could not be attempted is not a missing answer: ask again under the claim's lock.
    if (!claim && await recoverCommittedNativeChatResponse(db, { companyId: run.companyId, issueId, runId: run.retryOfRunId })
      .then(() => false, () => true)) return null;
    const [turn] = await read.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.retryOfRunId)));
    return (await conversationOwedInputs(read, run.companyId, [issueId], turn?.finishedAt ?? undefined)).has(issueId);
  }

  /** System continuations that only make sense for an open task. */
  const SYSTEM_CONTINUATION_WAKE_REASONS = new Set(["issue_recovery_action_restored", "issue_continuation_needed",
    "issue_assignment_recovery", ISSUE_BLOCKER_STALLED_WAKE_REASON, "issue_children_completed"]);

  /**
   * Cancels a system continuation whose task closed while it was queued,
   * unless it carries a person's message that no run of this agent has
   * received yet (admission can attach deferred comments to a queued system
   * continuation without changing its wake reason). Its wake and run are
   * locked in the order admission's coalescing uses while the message check
   * reads them. The cancel itself goes through the run lifecycle's
   * compare-and-set, so it saves the same never-started proof as every other
   * queued-run cancel (task release needs it to promote messages saved behind
   * this run), and it is fenced on the row version the check saw: a message
   * attached after the check changes the run, the cancel matches nothing, and
   * the check runs again.
   */
  async function cancelClosedTaskContinuation(run: typeof heartbeatRuns.$inferSelect, issueId: string,
    outcome: { error: string; errorCode: string } = CLOSED_TASK_CONTINUATION,
    retry?: "defer" | "retire") {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const decision = await checkClosedTaskContinuation(run, issueId, retry);
      if (decision.kind !== "cancel") return decision;
      const write = await setRunStatusFromLive(run.id, "cancelled", ["queued"], {
        finishedAt: new Date(), ...outcome,
      }, undefined, sql`${heartbeatRuns}.xmin::text = ${decision.rowVersion}`,
      retry === "defer" ? { onQueuedCancellation: deferQueuedStatusRetry } : undefined);
      if (write.updated && write.run) return { kind: "cancelled" as const, run: write.run };
      if (write.run?.status !== "queued") return { kind: "not_queued" as const };
    }
    // Still changing under us: leave it queued; the next dispatch pass checks again.
    return { kind: "still_queued" as const };
  }

  async function checkClosedTaskContinuation(run: typeof heartbeatRuns.$inferSelect, issueId: string, retry?: "defer" | "retire") {
    return db.transaction(async (tx) => {
      if (run.wakeupRequestId) await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
      )).for("update");
      const [locked] = await tx.select({ run: heartbeatRuns, rowVersion: sql<string>`${heartbeatRuns}.xmin::text` })
        .from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "queued"),
        )).for("update");
      if (!locked) return { kind: "not_queued" as const };
      const current = locked.run;
      if (retry && await retryOfHandedBackTurn(tx as unknown as Db, current) !== retry) return { kind: "still_queued" as const };
      const context = parseObject(current.contextSnapshot);
      const commentIds = [...new Set([...extractWakeCommentIds(context), ...queuedCommentIdsFromRunContext(context),
        readNonEmptyString(context.wakeCommentId), readNonEmptyString(context.commentId)]
        .filter((id): id is string => Boolean(id)))];
      if (commentIds.length > 0) {
        const personComments = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
          eq(issueComments.companyId, current.companyId), eq(issueComments.issueId, issueId),
          inArray(issueComments.id, commentIds), eq(issueComments.authorType, "user"),
          isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)));
        const delivered = await deliveredQueuedCommentIds(tx as unknown as Db, { companyId: current.companyId, issueId,
          agentId: current.agentId, commentIds: personComments.map(comment => comment.id) });
        if (personComments.some(comment => !delivered.has(comment.id))) return { kind: "carries_person_message" as const };
      }
      return { kind: "cancel" as const, rowVersion: locked.rowVersion };
    });
  }

  const synchronizePluginWorkers = crossProcessWorkEnabled();
  const pluginWorkerWaits = synchronizePluginWorkers ? pluginWorkerWaitsByDb.get(db) ?? new Map<string, PluginWorkerWait>() : null;
  if (pluginWorkerWaits) pluginWorkerWaitsByDb.set(db, pluginWorkerWaits);
  const pluginWorkerRedispatch = synchronizePluginWorkers ? createWorkScheduler() : null;
  const pluginWorkerFailures = synchronizePluginWorkers ? pluginWorkerFailuresByDb.get(db) ?? new Set<string>() : null;
  if (pluginWorkerFailures) pluginWorkerFailuresByDb.set(db, pluginWorkerFailures);
  const PLUGIN_WORKER_REDISPATCH_DELAY_MS = 1_000;
  let pluginWorkerRedispatchStopped = false;

  /** True once per run this process already released after its local worker failed to start. */
  function takePluginWorkerFailure(runId: string): boolean {
    return pluginWorkerFailures?.delete(runId) ?? false;
  }

  async function releaseRunForPluginWorker(run: HeartbeatRun, pending: Promise<boolean>) {
    if (!pluginWorkerWaits || !pluginWorkerRedispatch || !pluginWorkerFailures) return;
    const wait: PluginWorkerWait = { scheduler: pluginWorkerRedispatch };
    if (!pluginWorkerRedispatchStopped) pluginWorkerWaits.set(run.id, wait);
    const clearWait = () => pluginWorkerWaits.get(run.id) === wait && pluginWorkerWaits.delete(run.id);
    let released = false;
    try {
      released = Boolean(await releaseRunClaimedJustBeforeSuppression(run.id, run));
      if (!released) return;
      takeDeferredRunStart(run.id);
      void pending.then(ready => {
        if (!ready) {
          pluginWorkerFailures.add(run.id);
          if (pluginWorkerFailures.size > MAX_PLUGIN_WORKER_FAILURES) {
            pluginWorkerFailures.delete(pluginWorkerFailures.values().next().value!);
          }
        }
        if (pluginWorkerWaits.get(run.id) !== wait) return;
        pluginWorkerRedispatch.schedule(run.id, Date.now() + (ready ? 0 : PLUGIN_WORKER_REDISPATCH_DELAY_MS), () => {
          if (!clearWait()) return;
          void startNextQueuedRunForAgent(run.agentId).catch(err => logger.warn({ err, runId: run.id },
            "Could not redispatch run waiting for the local plugin worker"));
        });
      });
    } finally {
      if (!released) clearWait();
    }
  }

  function stopPluginWorkerRedispatch() {
    if (!pluginWorkerWaits || !pluginWorkerRedispatch) return;
    pluginWorkerRedispatchStopped = true;
    pluginWorkerRedispatch.stop();
    for (const [runId, wait] of pluginWorkerWaits) {
      if (wait.scheduler === pluginWorkerRedispatch) pluginWorkerWaits.delete(runId);
    }
  }

  // A message can join a queued crash restore before its old task decision is checked. If that start is withdrawn,
  // give the person's own receipt back to the ordinary release below. Never replay the restore or copy its authority.
  async function returnJoinedRestoreMessages(run: HeartbeatRun, issueId: string) {
    await db.transaction(async tx => {
      const [task] = await tx.select({ id: issues.id }).from(issues).where(and(
        eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.assigneeAgentId, run.agentId),
        isNull(issues.conversationAgentId), inArray(issues.status, ["todo", "in_progress"]),
      )).for("update");
      if (!task) return;
      const w = agentWakeupRequests;
      await tx.update(w).set({ status: "deferred_issue_execution", reason: "issue_execution_deferred", runId: null,
        claimedAt: null, finishedAt: null, updatedAt: new Date() }).where(and(
        eq(w.companyId, run.companyId), eq(w.agentId, run.agentId), eq(w.runId, run.id),
        eq(w.status, "coalesced"), eq(w.reason, "issue_execution_same_name"), eq(w.requestedByActorType, "user"),
        sql`${w.payload}->>'issueId' = ${issueId} and ${w.payload}#>>'{_paperclipWakeContext,wakeCommentIds,0}' is not null
          and ${w.payload}#>>'{_paperclipWakeContext,wakeReason}' in ('issue_commented', 'issue_reopened_via_comment')
          and coalesce(${w.payload}->>'mutation', 'comment') = 'comment'`,
        sql`exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${run.companyId}
          and ${heartbeatRuns.id} = ${run.id} and ${neverStartedDispatchCancellationPredicate()})`,
      ));
      await notifyDeferredWakesForIssue(tx, { companyId: run.companyId, issueId });
    });
  }

  const takesPlace = (slots: { guaranteed?: boolean } | undefined, place: { guaranteed: boolean }) => { if (slots) slots.guaranteed = place.guaranteed; };

  async function claimQueuedRun(
    run: typeof heartbeatRuns.$inferSelect,
    companyAgents?: AgentOrgRow[],
    deferredPostCommitEffects?: WakeQueuePostCommitEffect[],
    deferredCancellations?: Array<() => Promise<void>>,
    slots?: { offered?: Set<string>; refused: "agent" | "server" | "model" | null; guaranteed?: boolean; atWork?: number /* Fork: assertStillItsTurn. */ },
    prefetched?: {
      agent?: typeof agents.$inferSelect;
      loaded?: LoadedRun | null;
    },
  ) {
    if (run.status !== "queued") return run;
    if (pluginWorkerWaits?.has(run.id)) return null;
    const claimStartMs = Date.now();
    const runCreatedAtMs = new Date(run.createdAt).getTime();
    const runnableSinceMs = run.scheduledRetryAt
      ? Math.max(runCreatedAtMs, new Date(run.scheduledRetryAt).getTime())
      : runCreatedAtMs;
    const queueWaitBeforeClaimMs = Math.max(0, claimStartMs - runnableSinceMs);
    const runAgeBeforeClaimMs = Math.max(0, claimStartMs - runCreatedAtMs);
    // Every start path ends here (dispatch passes, executeRun of a queued run,
    // a delivered continuation). A server whose run admission is closed (it
    // received SIGTERM and is draining) or that yields new starts to a
    // replacement already dispatching leaves the run queued for that server:
    // anything it started now would be cut off by its own exit.
    const refreshing = refreshRunAdmission();
    if (refreshing) await refreshing;
    if (isRunAdmissionClosed(run.agentId)) return null;
    if (slots && !(await agentRowIsFree(db, run.agentId))) {
      logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, reason: "agent_row_held" },
        "claimQueuedRun: queued run kept queued while somebody holds its agent");
      slots.refused = "agent";
      return null;
    }
    // A system continuation queued while its task was open has nothing left to
    // do once another run finished or cancelled the task before this one
    // started. A person's message on a done task is not one of these reasons.
    const runContext = parseObject(run.contextSnapshot);
    const systemContinuationReason = readNonEmptyString(runContext.wakeReason);
    const continuedIssueId = readNonEmptyString(runContext.issueId);
    // For a recovery run judged still needed: whether that answer saw the run it continues as a finished chat turn.
    let sourceTurnSeen: boolean | null = null;
    if (systemContinuationReason === ONBOARDING_CHAT_GREETING_REASON && !run.startedAt) {
      const [chat] = continuedIssueId ? await db.select().from(issues)
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, continuedIssueId))) : [];
      if (!chat || !(await onboardingGreetingNeeded(db, chat))) {
        const errorCode = "onboarding_welcome_superseded";
        const cancelled = await cancelRunIfStillQueued(run.id, { finishedAt: new Date(), errorCode,
          error: "The conversation no longer needs an opening welcome." });
        if (cancelled) {
          await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: cancelled.finishedAt!, error: errorCode });
          await releaseIssueExecutionAndPromote(cancelled, { suppressImmediateRecovery: true, deferredPostCommitEffects });
        }
        return null;
      }
    }
    // A stop of a primary agent link holds the runs that still wait in its thread too, whatever asked for them. What came in
    // stays unread until the link works again; liveness recovery starts it then.
    if (!run.startedAt && continuedIssueId && await primaryAgentLinkStopHoldsRun(db, {
      companyId: run.companyId, issueId: continuedIssueId, forMessage: systemContinuationReason === PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
    })) {
      const errorCode = "primary_agent_link_stopped";
      // Under the locks of the run and its wake: a message of the person's own that joins it meanwhile is never lost with it.
      const held = await cancelClosedTaskContinuation(run, continuedIssueId, { errorCode, error: "The link this message came over is stopped." });
      if (held.kind === "cancelled") {
        await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: held.run.finishedAt ?? new Date(), error: errorCode });
        await releaseIssueExecutionAndPromote(held.run, { suppressImmediateRecovery: true, deferredPostCommitEffects });
      }
      // With an undelivered message of the person's on it, it runs as their follow-up.
      if (held.kind !== "carries_person_message") return null;
    }
    // Wait behind the actual message run. If this queued retry is in its way,
    // give the retry back to the drain, not away: the message run can still fail.
    const handedBack = await retryOfHandedBackTurn(db, run);
    if (handedBack === "wait") return null;
    if (continuedIssueId && (handedBack || systemContinuationReason && SYSTEM_CONTINUATION_WAKE_REASONS.has(systemContinuationReason)
      && runContext.onboardingCompletion !== true)) {
      const [target] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, continuedIssueId)));
      const closedTask = Boolean(target && ["done", "cancelled"].includes(target.status));
      // Dropped quietly: the run is cancelled before it started and its wake is
      // skipped, the same as a continuation whose task closed. Nothing failed.
      const seen: { finishedTurn?: boolean } = {};
      const why = handedBack === "defer" ? "Waiting behind the failed turn's messages." : "The failed turn's messages ran on their own request.";
      const outcome = handedBack ? { error: why, errorCode: "native_status_retry_superseded", resultJson: { ...run.resultJson, cancellation: requestedRunCancellation({}, why) } }
        : closedTask ? CLOSED_TASK_CONTINUATION
        : target && RECOVERY_WAKE_REASONS.has(systemContinuationReason!)
          && await recoveryRunNoLongerNeeded(run, continuedIssueId, target, seen) ? RECOVERY_NO_LONGER_NEEDED : null;
      if (!outcome) sourceTurnSeen = seen.finishedTurn ?? null;
      if (outcome) {
        const closed = await cancelClosedTaskContinuation(run, continuedIssueId, outcome, handedBack || undefined);
        if (closed.kind === "cancelled") {
          const cancelled = closed.run;
          if (handedBack !== "defer") await setWakeupStatus(run.wakeupRequestId, "skipped",
            { finishedAt: cancelled.finishedAt ?? new Date(), error: outcome.errorCode });
          await releaseIssueExecutionAndPromote(cancelled, { suppressImmediateRecovery: true, deferredPostCommitEffects });
        }
        // A person's undelivered message rides on this run: it runs as their
        // follow-up, which may reopen the task through the normal path.
        if (closed.kind !== "carries_person_message") return null;
      }
    }
    // Overlap interaction recheck with independent read-only agent/budget checks
    // (Batch 1) in a single wave, then evaluate interaction recheck and Batch 1
    // gates in their exact original order before running Batch 2 issue-level gates.
    const initialContext = parseObject(run.contextSnapshot);
    const initialIssueId = readNonEmptyString(initialContext.issueId);
    const initialProjectId = readNonEmptyString(initialContext.projectId);
    const prefetchedAgent = prefetched?.agent ?? null;
    const prefetchedPolicy = prefetchedAgent ? parseHeartbeatPolicy(prefetchedAgent) : null;
    const prefetchedHasDailyCap = Boolean(
      prefetchedPolicy &&
      ((prefetchedPolicy.maxDailyRuns ?? 0) > 0 || (prefetchedPolicy.maxDailyCostCents ?? 0) > 0),
    );
    const prefetchedCleanupChecked = Boolean(initialIssueId && !run.startedAt && prefetchedAgent);
    const prefetchedPauseHoldChecked = Boolean(initialIssueId && prefetchedAgent && !prefetchedHasDailyCap);
    const batch1StartMs = Date.now();
    const [
      interactionDeliveryResult,
      agentResult,
      slackMentionResult,
      invokabilityResult,
      externalBotResult,
      budgetBlockResult,
      dailyCapBlockResult,
      prefetchedSettlingOwnerResult,
      prefetchedCleanupBlockResult,
      prefetchedActivePauseHoldResult,
      prefetchedDependencyReadinessResult,
      prefetchedIssueContextResult,
    ] = await Promise.allSettled([
      recheckQueuedRunInteractions(db, run, { patient: !slots, loaded: prefetched?.loaded }),
      prefetchedAgent ? Promise.resolve(prefetchedAgent) : getAgent(run.agentId),
      !run.startedAt ? slackMentionAllowsRunStart(db, run) : Promise.resolve(true),
      prefetchedAgent
        ? companyAgents
          ? Promise.resolve(evaluateAgentInvokability(toAgentOrgRow(prefetchedAgent), companyAgents))
          : getAgentInvokability(prefetchedAgent)
        : Promise.resolve(undefined),
      prefetchedAgent && !run.startedAt ? canStartNewExternalBotWork(prefetchedAgent) : Promise.resolve(undefined),
      prefetchedAgent
        // The run being admitted never counts its own attempted-run slot: a run put back in line (a worker
        // wait, a configuration supersession) is the same admitted wake, so its own admission still holds.
        ? budgets.getInvocationBlock(run.companyId, run.agentId, { issueId: initialIssueId, projectId: initialProjectId, runId: run.id })
        : Promise.resolve(undefined),
      prefetchedAgent
        ? getHeartbeatDailyCapBlock(prefetchedAgent, prefetchedPolicy!, {
            excludeRunId: run.id,
            checkRunCap: true,
            checkCostCap: true,
          })
        : Promise.resolve(undefined),
      initialIssueId && activeRunExecutions.size > 0
        ? db
            .select({ id: heartbeatRuns.id })
            .from(heartbeatRuns)
            .where(
              and(
                eq(heartbeatRuns.companyId, run.companyId),
                or(
                  eq(heartbeatRuns.agentId, run.agentId),
                  inArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES]),
                ),
                eq(heartbeatRuns.runtimeMode, "native"),
                inArray(heartbeatRuns.id, [...activeRunExecutions]),
                sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${initialIssueId}`,
              ),
            )
            .limit(1)
            .then((rows) => rows[0] ?? null)
        : Promise.resolve(null),
      prefetchedCleanupChecked && prefetchedAgent!.adapterType === "paperclip_runner"
        ? nativeCleanupHoldsAdmission(db, { companyId: run.companyId, issueId: initialIssueId! })
        : Promise.resolve(null),
      prefetchedPauseHoldChecked ? treeControlSvc.getActivePauseHoldGate(run.companyId, initialIssueId!) : Promise.resolve(null),
      initialIssueId ? issuesSvc.listDependencyReadiness(run.companyId, [initialIssueId]) : Promise.resolve(null),
      initialIssueId ? getIssueExecutionContext(run.companyId, initialIssueId) : Promise.resolve(null),
    ]);

    if (interactionDeliveryResult.status === "rejected") {
      if (!slots || !isExternalChatWaitAuthorizationContention(interactionDeliveryResult.reason)) throw interactionDeliveryResult.reason;
      logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, reason: "sender_row_held" },
        "claimQueuedRun: queued run kept queued while somebody holds what its last permission check needs");
      slots.refused = "agent";
      return null;
    }
    const interactionDelivery = interactionDeliveryResult.value;
    if (interactionDelivery.run.status !== "queued" || interactionDelivery.run.agentId !== run.agentId) return null;
    run = { ...run, contextSnapshot: interactionDelivery.run.contextSnapshot,
      resultJson: interactionDelivery.run.resultJson, updatedAt: interactionDelivery.run.updatedAt };
    if (interactionDelivery.denied) {
      const cancelled = await cancelRunIfStillQueued(run.id, {
        finishedAt: new Date(), error: "Queued agent input is no longer permitted.",
        errorCode: INTERACTION_DELIVERY_DENIED,
      });
      if (cancelled) {
        await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: new Date(), error: INTERACTION_DELIVERY_DENIED });
        await appendRunEvent(cancelled, { eventType: "lifecycle", stream: "system", level: "warn",
          message: "Queued agent input was refused after its interaction permission changed.", payload: { code: INTERACTION_DELIVERY_DENIED, denials: interactionDelivery.denials } });
        await releaseIssueExecutionAndPromote(cancelled, { suppressImmediateRecovery: true, deferredPostCommitEffects });
      }
      return null;
    }

    if (agentResult.status === "rejected") throw agentResult.reason;
    const agent = agentResult.value;
    const context = parseObject(run.contextSnapshot);
    const issueId = readNonEmptyString(context.issueId);
    const projectId = readNonEmptyString(context.projectId);

    if (slackMentionResult.status === "rejected") throw slackMentionResult.reason;
    const slackMentionAllowed = slackMentionResult.value;
    if (invokabilityResult.status === "rejected") throw invokabilityResult.reason;
    if (externalBotResult.status === "rejected") throw externalBotResult.reason;
    if (budgetBlockResult.status === "rejected") throw budgetBlockResult.reason;
    if (dailyCapBlockResult.status === "rejected") throw dailyCapBlockResult.reason;

    const needsAgentDependentReads = !prefetchedAgent && Boolean(agent);
    const [
      invokability,
      externalBotAllowed,
      budgetBlock,
      dailyCapBlock,
    ] = needsAgentDependentReads
      ? await Promise.all([
          companyAgents
            ? Promise.resolve(evaluateAgentInvokability(toAgentOrgRow(agent!), companyAgents))
            : getAgentInvokability(agent!),
          !run.startedAt ? canStartNewExternalBotWork(agent!) : Promise.resolve(true),
          budgets.getInvocationBlock(run.companyId, run.agentId, { issueId, projectId, runId: run.id }),
          getHeartbeatDailyCapBlock(agent!, parseHeartbeatPolicy(agent!), {
            excludeRunId: run.id,
            checkRunCap: true,
            checkCostCap: true,
          }),
        ])
      : [
          invokabilityResult.value ?? null,
          externalBotResult.value ?? true,
          budgetBlockResult.value ?? null,
          dailyCapBlockResult.value ?? null,
        ];

    // Claim is the first execution boundary. startedAt survives same-run
    // retries; restart recovery may also enter executeRun already running.
    // Neither may reinterpret an admitted, already-started message as new work.
    if (!run.startedAt && !slackMentionAllowed) {
      const now = new Date();
      const reason = "Message did not @mention the bot";
      // This runs under the agent start lock. Do not use cancelRunInternal,
      // which recursively starts the next run and reacquires that lock.
      const cancelled = await cancelRunIfStillQueued(run.id, {
        finishedAt: now,
        error: reason,
        errorCode: "chat_mention_required",
      });
      if (cancelled) {
        await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: now, error: reason });
        await appendRunEvent(cancelled, {
          eventType: "lifecycle", stream: "system", level: "warn", message: reason,
        });
        await releaseIssueExecutionAndPromote(cancelled, {
          suppressImmediateRecovery: true, deferredPostCommitEffects,
        });
      }
      return null;
    }

    if (!agent) {
      await cancelRunInternal(
        run.id,
        "Cancelled because the agent no longer exists",
      );
      return null;
    }
    // Keep accepted work in the durable queue until setup completes.
    if (isAgentAwaitingSetup(agent)) return null;
    if (!invokability || !invokability.invokable) {
      await cancelRunInternal(
        run.id,
        `Cancelled because the agent is not invokable: ${invokability?.reason ?? "unknown"}`,
      );
      return null;
    }
    // Under the agent start lock, like the mention check above: nothing was launched yet.
    const ownComputerRefusal = isOwnComputerAgent(agent) ? await refuseOwnComputerStart(db, run) : null;
    if (ownComputerRefusal) {
      const now = new Date(), errorCode = `own_computer.${ownComputerRefusal}`;
      const reason = "Only work that the owner of this computer started can run on it.";
      const cancelled = await cancelRunIfStillQueued(run.id, { finishedAt: now, error: reason, errorCode });
      if (cancelled) {
        await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: now, error: errorCode });
        await appendRunEvent(cancelled, { eventType: "lifecycle", stream: "system", level: "warn", message: reason, payload: { code: errorCode } });
        await releaseIssueExecutionAndPromote(cancelled, { suppressImmediateRecovery: true, deferredPostCommitEffects });
      }
      return null;
    }
    if (!run.startedAt && !externalBotAllowed) return null;

    if (budgetBlock) {
      // A temporary hold (accounting that is still settling) only delays
      // accepted work. Cancelling the unstarted run would drop the user's
      // message, Retry, or recovery it carries; keep it queued. Settling
      // accounting re-notifies run dispatch. A reached hard stop is the board's.
      if (!run.startedAt && !(await isBoardOwnedBudgetBlock(db, run.companyId, budgetBlock))) {
        logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, reason: "budget_hold_settling",
          scopeType: budgetBlock.scopeType }, "claimQueuedRun: queued run kept queued behind a temporary budget hold");
        return null;
      }
      // Record which budget stops this queued run, so Raise budget and resume
      // continues it (budget-resume-continuation.ts). Saved before the cancel
      // so a crash between them cannot lose it; the resume matches it only
      // against a recorded cancellation with this same reason.
      const budgetAdmissionStop = { scopeType: budgetBlock.scopeType, scopeId: budgetBlock.scopeId,
        reason: budgetBlock.reason.slice(0, 512) };
      const stamped = await db.transaction(async tx => {
        // The same commit touches the scope's open incident. A Raise budget
        // and resume whose repeatable-read snapshot predates this commit then
        // conflicts on that row and retries, so its resume sees the stamp
        // (a still-queued stamped run is claimed and waits for this cancel).
        const open = await tx.update(budgetIncidents).set({ updatedAt: new Date() }).where(and(
          eq(budgetIncidents.companyId, run.companyId), eq(budgetIncidents.scopeType, budgetBlock.scopeType),
          eq(budgetIncidents.scopeId, budgetBlock.scopeId), eq(budgetIncidents.status, "open")))
          .returning({ id: budgetIncidents.id });
        if (!open.length) return false;
        await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
          || jsonb_build_object('budgetAdmissionStop', jsonb_build_object('scopeType', ${budgetAdmissionStop.scopeType}::text,
            'scopeId', ${budgetAdmissionStop.scopeId}::text, 'reason', ${budgetAdmissionStop.reason}::text))` })
          .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, run.status)));
        return true;
      });
      if (!stamped) {
        // No open incident: a resume may have just closed it and raised the
        // budget. Read the block again; resumed work stays queued.
        const current = await budgets.getInvocationBlock(run.companyId, run.agentId, {
          issueId, projectId });
        if (!current) return null;
        if (!run.startedAt && !(await isBoardOwnedBudgetBlock(db, run.companyId, current))) return null;
        await cancelRunInternal(run.id, current.reason);
        return null;
      }
      await cancelRunInternal(run.id, budgetBlock.reason, { resultJson: { budgetAdmissionStop } });
      return null;
    }

    if (dailyCapBlock) {
      await cancelQueuedRunForHeartbeatDailyCap(run, dailyCapBlock);
      return null;
    }

    const batch1Ms = Date.now() - batch1StartMs;
    const batch2StartMs = Date.now();
    // Fork: a server asks its own memory below whether it is still putting the task's last run away. Here it asks for every other server.
    const settlingElsewhere = issueId ? await predecessorSettlingElsewhere(db, run, issueId) : null;
    if (settlingElsewhere) {
      logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, issueId,
        reason: "predecessor_settling_on_another_server", predecessorRunId: settlingElsewhere.id },
      "claimQueuedRun: queued run declined at the issue execution claim");
      return null;
    }
    const reusePrefetchedIssueReads = Boolean(issueId && issueId === initialIssueId);
    const prefetchedIssueGatesClear = Boolean(
      reusePrefetchedIssueReads &&
      prefetchedCleanupChecked &&
      prefetchedPauseHoldChecked &&
      prefetchedSettlingOwnerResult.status === "fulfilled" &&
      !prefetchedSettlingOwnerResult.value &&
      prefetchedCleanupBlockResult.status === "fulfilled" &&
      !prefetchedCleanupBlockResult.value &&
      prefetchedActivePauseHoldResult.status === "fulfilled" &&
      !prefetchedActivePauseHoldResult.value &&
      prefetchedDependencyReadinessResult.status === "fulfilled" &&
      (prefetchedDependencyReadinessResult.value?.get(issueId!)?.unresolvedBlockerCount ?? 0) === 0 &&
      prefetchedIssueContextResult.status === "fulfilled",
    );
    const runRecordAttempt = () =>
      budgets.recordRunAttempt
        ? budgets.recordRunAttempt(run.companyId, {
            agentId: run.agentId,
            projectId,
            heartbeatRunId: run.id,
            triggerKind: classifyRunAttemptTrigger({
              invocationSource: run.invocationSource,
              triggerDetail: run.triggerDetail,
              isRetry: run.status === "scheduled_retry" || Boolean(context.retryOfRunId),
            }),
          })
        : Promise.resolve(null);
    let batch2Ms: number;
    let blockersWent = false;
    let stalenessMs: number;
    let stalenessResult: PromiseSettledResult<Awaited<ReturnType<typeof runDispatch.cancelStaleQueuedRun>> | null>;
    let responsibleUserIdResult: PromiseSettledResult<string>;
    if (prefetchedIssueGatesClear) {
      const prefetchedIssueContext = prefetchedIssueContextResult.status === "fulfilled"
        ? prefetchedIssueContextResult.value
        : null;
      const [attemptResultOutcome, overlappedStalenessResult, overlappedResponsibleUserIdResult] =
        await Promise.allSettled([
          runRecordAttempt(),
          issueId
            ? runDispatch.cancelStaleQueuedRun({
                runId: run.id,
                companyId: run.companyId,
                expectedStatus: "queued",
                issueId,
                loaded: prefetched?.loaded,
              })
            : Promise.resolve(null),
          resolveResponsibleUserIdForRun({
            run,
            contextSnapshot: context,
            issueContext: prefetchedIssueContext,
            routineEnvContext: {
              routineId: null,
              env: null,
              responsibleUserId: null,
            },
          }),
        ]);
      batch2Ms = 0;
      stalenessMs = Date.now() - batch2StartMs;
      const settleCommittedStaleness = async () => {
        if (
          overlappedStalenessResult.status !== "fulfilled" ||
          !overlappedStalenessResult.value ||
          (overlappedStalenessResult.value.outcome !== "cancelled" &&
            overlappedStalenessResult.value.outcome !== "deferred")
        ) {
          return false;
        }
        applyRunDispatchPostCommitEffects(overlappedStalenessResult.value.postCommitEffects);
        if (
          overlappedStalenessResult.value.outcome === "cancelled" &&
          overlappedStalenessResult.value.errorCode !== "execution_reconciliation_required"
        ) {
          await releaseIssueExecutionAndPromote(run, { suppressImmediateRecovery: true, deferredPostCommitEffects }).catch((err) => {
            logger.warn({ err, runId: run.id, issueId }, "claimQueuedRun: new owner's wake will be promoted by recovery");
          });
        }
        return true;
      };
      if (attemptResultOutcome.status === "rejected") {
        await settleCommittedStaleness();
        throw attemptResultOutcome.reason;
      }
      const attemptResult = attemptResultOutcome.value;
      if (attemptResult && !attemptResult.allowed && attemptResult.block) {
        if (await settleCommittedStaleness()) {
          return null;
        }
        await cancelRunInternal(run.id, attemptResult.block.reason, {
          resultJson: {
            budgetAdmissionStop: {
              scopeType: attemptResult.block.scopeType,
              scopeId: attemptResult.block.scopeId,
              reason: attemptResult.block.reason.slice(0, 512),
            },
          },
        });
        return null;
      }
      stalenessResult = overlappedStalenessResult;
      responsibleUserIdResult = overlappedResponsibleUserIdResult;
    } else {
      const [
        attemptResultOutcome,
        settlingOwnerOutcome,
        cleanupBlockOutcome,
        activePauseHoldOutcome,
        dependencyReadinessOutcome,
        issueContextOutcome,
      ] = await Promise.allSettled([
        runRecordAttempt(),
        reusePrefetchedIssueReads
          ? (prefetchedSettlingOwnerResult.status === "fulfilled"
              ? Promise.resolve(prefetchedSettlingOwnerResult.value)
              : Promise.reject(prefetchedSettlingOwnerResult.reason))
          : issueId && activeRunExecutions.size > 0
            ? db
                .select({ id: heartbeatRuns.id })
                .from(heartbeatRuns)
                .where(
                  and(
                    eq(heartbeatRuns.companyId, run.companyId),
                    or(
                      eq(heartbeatRuns.agentId, run.agentId),
                      inArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES]),
                    ),
                    eq(heartbeatRuns.runtimeMode, "native"),
                    inArray(heartbeatRuns.id, [...activeRunExecutions]),
                    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
                  ),
                )
                .limit(1)
                .then((rows) => rows[0] ?? null)
            : Promise.resolve(null),
        reusePrefetchedIssueReads && prefetchedCleanupChecked
          ? (prefetchedCleanupBlockResult.status === "fulfilled"
              ? Promise.resolve(prefetchedCleanupBlockResult.value)
              : Promise.reject(prefetchedCleanupBlockResult.reason))
          : issueId && !run.startedAt && agent.adapterType === "paperclip_runner"
            ? nativeCleanupHoldsAdmission(db, { companyId: run.companyId, issueId })
            : Promise.resolve(null),
        reusePrefetchedIssueReads && prefetchedPauseHoldChecked
          ? (prefetchedActivePauseHoldResult.status === "fulfilled"
              ? Promise.resolve(prefetchedActivePauseHoldResult.value)
              : Promise.reject(prefetchedActivePauseHoldResult.reason))
          : issueId ? treeControlSvc.getActivePauseHoldGate(run.companyId, issueId) : Promise.resolve(null),
        reusePrefetchedIssueReads
          ? (prefetchedDependencyReadinessResult.status === "fulfilled"
              ? Promise.resolve(prefetchedDependencyReadinessResult.value)
              : Promise.reject(prefetchedDependencyReadinessResult.reason))
          : issueId ? issuesSvc.listDependencyReadiness(run.companyId, [issueId]) : Promise.resolve(null),
        reusePrefetchedIssueReads
          ? (prefetchedIssueContextResult.status === "fulfilled"
              ? Promise.resolve(prefetchedIssueContextResult.value)
              : Promise.reject(prefetchedIssueContextResult.reason))
          : issueId ? getIssueExecutionContext(run.companyId, issueId) : Promise.resolve(null),
      ]);

      if (attemptResultOutcome.status === "rejected") throw attemptResultOutcome.reason;
      const attemptResult = attemptResultOutcome.value;
      if (attemptResult && !attemptResult.allowed && attemptResult.block) {
        await cancelRunInternal(run.id, attemptResult.block.reason, {
          resultJson: {
            budgetAdmissionStop: {
              scopeType: attemptResult.block.scopeType,
              scopeId: attemptResult.block.scopeId,
              reason: attemptResult.block.reason.slice(0, 512),
            },
          },
        });
        return null;
      }

      if (settlingOwnerOutcome.status === "rejected") throw settlingOwnerOutcome.reason;
      if (cleanupBlockOutcome.status === "rejected") throw cleanupBlockOutcome.reason;
      if (activePauseHoldOutcome.status === "rejected") throw activePauseHoldOutcome.reason;
      if (dependencyReadinessOutcome.status === "rejected") throw dependencyReadinessOutcome.reason;
      if (issueContextOutcome.status === "rejected") throw issueContextOutcome.reason;
      const settlingOwner = settlingOwnerOutcome.value;
      const cleanupBlock = cleanupBlockOutcome.value;
      const activePauseHold = activePauseHoldOutcome.value;
      const dependencyReadiness = dependencyReadinessOutcome.value;
      const issueContext = issueContextOutcome.value;

      if (settlingOwner) {
        logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, issueId,
          reason: "predecessor_settling_in_process", predecessorRunId: settlingOwner.id },
        "claimQueuedRun: queued run declined at the issue execution claim");
        return null;
      }
      if (cleanupBlock) {
        logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, issueId,
          reason: "native_session_cleanup_settling", cleanupBlock },
        "claimQueuedRun: queued run kept queued while the task's previous session finishes cleanup");
        return null;
      }
      if (issueId) {
        const treeHoldInteractionWake =
          activePauseHold &&
          (await isVerifiedIssueTreeControlInteractionWake(db, {
            companyId: run.companyId,
            issueId,
            agentId: run.agentId,
            runId: run.id,
            wakeupRequestId: run.wakeupRequestId,
            contextSnapshot: context,
          }));
        if (activePauseHold && !treeHoldInteractionWake) {
          const refuse = async () => {
            await budgets.markRunAttemptPreLeaseFailed?.(run.companyId, {
              agentId: run.agentId,
              projectId,
              heartbeatRunId: run.id,
              triggerKind: "pre_lease_failed",
            });
            await cancelRunInternal(
              run.id,
              "Cancelled because issue is held by an active subtree pause hold",
              { errorCode: ISSUE_PAUSED_ERROR_CODE, resultJson: pauseSuppressionResult(activePauseHold) },
            );
            await logActivity(db, {
              companyId: run.companyId,
              actorType: "system",
              actorId: "system",
              agentId: run.agentId,
              runId: run.id,
              action: "issue.tree_hold_run_interrupted",
              entityType: "heartbeat_run",
              entityId: run.id,
              issueId: issueId,
              details: {
                issueId,
                holdId: activePauseHold.holdId,
                rootIssueId: activePauseHold.rootIssueId,
                source: "heartbeat.claim_queued_run",
                securityPrinciples: [
                  "Complete Mediation",
                  "Fail Securely",
                  "Secure Defaults",
                ],
              },
            });
            await resumeIfPauseAlreadyReleased(db, { companyId: run.companyId, issueId,
              holdId: activePauseHold.holdId, wakeup: (agentId, opts) => trackWakeup(agentId, opts) });
          };
          if (deferredCancellations) deferredCancellations.push(refuse);
          else await refuse();
          return null;
        }

        const readiness = dependencyReadiness?.get(issueId);
        const unresolvedBlockerCount = readiness?.unresolvedBlockerCount ?? 0;
        const blockerStallVerified = unresolvedBlockerCount > 0 && await verifyBlockerStallWake(db, {
          companyId: run.companyId, issueId, contextSnapshot: context,
          requestedByActorType: run.wakeupRequestId
            ? (await db.select({ actor: agentWakeupRequests.requestedByActorType }).from(agentWakeupRequests)
              .where(eq(agentWakeupRequests.id, run.wakeupRequestId)).then(rows => rows[0]?.actor ?? null))
            : null,
        });
        const monitorWakeVerified = unresolvedBlockerCount > 0 && await verifyIssueMonitorWake(db, {
          companyId: run.companyId,
          issueId,
          agentId: run.agentId,
          contextSnapshot: context,
          wakeupRequestId: run.wakeupRequestId,
        });
        if (
          unresolvedBlockerCount > 0 &&
          !(automaticCrashResume(context) && answersBlockedTask(context)) &&
          !allowsDependencyBlockedWake(
            context,
            ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
            blockerStallVerified,
            await isVerifiedDependencyInteractionResponse(db, { companyId: run.companyId,
              issueId, agentId: run.agentId, context }),
            monitorWakeVerified,
          ) &&
          // A removal restores a new wait at the locked claim instead of dropping the run.
          !savedDecision(run) && !await removalForRun(db, run)
        ) {
          const cancelled = await cancelQueuedRunForBlockedDependencies(
            run,
            issueId,
            readiness?.unresolvedBlockerIssueIds ?? [],
          );
          // Fork: the last blocker went while this claim was under way. The run goes on with its own input, and the claim asks
          // once more when it holds the task, because somebody can put a blocker back until then.
          if (cancelled === "ready") blockersWent = true;
          else {
            logger.info(
              { runId: run.id, issueId, unresolvedBlockerCount },
              "claimQueuedRun: cancelled blocked queued run",
            );
            return null;
          }
        }
      }

      batch2Ms = Date.now() - batch2StartMs;
      const stalenessStartMs = Date.now();
      [stalenessResult, responsibleUserIdResult] = await Promise.allSettled([
        issueId
          ? runDispatch.cancelStaleQueuedRun({
              runId: run.id,
              companyId: run.companyId,
              expectedStatus: "queued",
              issueId,
              loaded: prefetched?.loaded,
            })
          : Promise.resolve(null),
        resolveResponsibleUserIdForRun({
          run,
          contextSnapshot: context,
          issueContext,
          routineEnvContext: {
            routineId: null,
            env: null,
            responsibleUserId: null,
          },
        }),
      ]);
      stalenessMs = Date.now() - stalenessStartMs;
    }
    if (stalenessResult.status === "rejected") throw stalenessResult.reason;
    const staleness = stalenessResult.value;
    if (staleness && (staleness.outcome === "cancelled" || staleness.outcome === "deferred")) {
      applyRunDispatchPostCommitEffects(staleness.postCommitEffects);
      if (staleness.outcome === "cancelled" && staleness.errorCode !== "execution_reconciliation_required") {
        if (issueId && !run.startedAt && staleness.errorCode === "issue_not_in_progress" && automaticCrashResume(context)) {
          await returnJoinedRestoreMessages(run, issueId).catch(err => {
            logger.warn({ err, runId: run.id, issueId }, "could not return messages joined to the cancelled restore");
          });
        }
        await releaseIssueExecutionAndPromote(run, { suppressImmediateRecovery: true, deferredPostCommitEffects }).catch((err) => {
          logger.warn({ err, runId: run.id, issueId }, "claimQueuedRun: new owner's wake will be promoted by recovery");
        });
      }
      logger.info(
        {
          runId: run.id,
          issueId,
          outcome: staleness.outcome,
          errorCode: staleness.outcome === "cancelled" ? staleness.errorCode : undefined,
        },
        "claimQueuedRun: withheld queued run at the execution gate",
      );
      return null;
    }
    if (responsibleUserIdResult.status === "rejected") throw responsibleUserIdResult.reason;
    const responsibleUserId = responsibleUserIdResult.value;
    const claimedAt = new Date();
    let hadPredecessorExecutionRun = false;
    let savedClaimRefused = false;
    const blockersBack = { ids: null as string[] | null };
    /** Fork: asked in the transaction of the claim, which holds the task. Only a run whose blockers have just gone asks. */
    async function blockedAgain(tx: Db) {
      if (!blockersWent || !issueId) return false;
      const readiness = (await issuesSvc.listDependencyReadiness(run.companyId, [issueId], tx)).get(issueId);
      blockersBack.ids = readiness?.unresolvedBlockerCount ? readiness.unresolvedBlockerIssueIds : null;
      return blockersBack.ids !== null;
    }
    // All ordinary and comment claims use the same company-scoped issue
    // lock. A batch may claim several runs before executeRun tracks any owner.
    async function lockIssueExecutionClaim(
      tx: Db,
      prefetchedOwner?: {
        assigneeAgentId: string | null;
        conversationAgentId: string | null;
        statusVersion: number;
        executionRunId: string | null;
        checkoutRunId: string | null;
        workspacePendingSelection?: typeof issues.$inferSelect["workspacePendingSelection"];
      },
    ) {
      const owner = prefetchedOwner
        ? prefetchedOwner
        : issueId
          ? (
              await tx
                .select({
                  assigneeAgentId: issues.assigneeAgentId,
                  conversationAgentId: issues.conversationAgentId,
                  statusVersion: issues.statusVersion,
                  executionRunId: issues.executionRunId,
                  checkoutRunId: issues.checkoutRunId,
                  workspacePendingSelection: issues.workspacePendingSelection,
                })
                .from(issues)
                .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId)))
                .for("update")
            )[0]
          : undefined;
      const ownsIssue = owner?.assigneeAgentId === run.agentId &&
        context.wakeReason !== "source_scoped_recovery_action";
      const declined = (reason: string, predecessorRunId?: string) => {
        logger.info({ runId: run.id, agentId: run.agentId, companyId: run.companyId, issueId, reason,
          ...(predecessorRunId ? { predecessorRunId } : {}) }, "claimQueuedRun: queued run declined at the issue execution claim");
        return { ownsIssue, blocked: true };
      };
      if (context.wakeReason === "issue_monitor_due" && !await monitorCanStart(tx, run.id)) {
        slots?.offered?.add(run.id);
        return declined("monitor_offered");
      }
      // A retry or an older controller can have queued this run outside fresh admission.
      if (issueId && owner?.conversationAgentId && await steeredReleaseHoldsChat(tx, run.companyId, issueId)) {
        return declined("steered_release_pending");
      }
      if (issueId && savedDecision(run) && !await savedRunCurrent(tx, run, "claim")) {
        savedClaimRefused = true;
        return declined("saved_request_changed");
      }
      if (await blockedAgain(tx)) return declined("issue_dependencies_blocked");
      // An approval can be linked between the staleness gate and this claim.
      if (issueId && context.workspaceWaitIssueId === issueId && await hasPendingLinkedApproval(tx, run.companyId, issueId)) {
        return declined("issue_waiting_for_response");
      }
      if (ownsIssue && ["native_safe_replacement", "native_provider_overloaded"].includes(run.scheduledRetryReason ?? "") &&
          owner.checkoutRunId && owner.checkoutRunId !== run.id) {
        return declined("issue_checked_out_by_another_run", owner.checkoutRunId);
      }
      if (run.scheduledRetryReason === "native_provider_overloaded" && owner?.executionRunId &&
          owner.executionRunId !== run.id && owner.executionRunId !== run.retryOfRunId) {
        return declined("issue_execution_owned_by_another_run", owner.executionRunId);
      }
      if (ownsIssue && issueId && await taskChatRetrySourceCleanupPending(tx, run, issueId)) {
        return declined("task_chat_retry_source_cleanup_pending");
      }
      const executionOwnerId = run.scheduledRetryReason === "native_provider_overloaded"
        ? run.retryOfRunId : ownsIssue ? owner?.executionRunId : null;
      for (const previousRunId of new Set([executionOwnerId, ownsIssue ? run.retryOfRunId : null])) {
        if (!previousRunId || previousRunId === run.id) continue;
        hadPredecessorExecutionRun = true;
        const [previous] = await tx.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
          issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId,
          supersededByFreshContinuation: sql<boolean>`${heartbeatRuns.resultJson} ? 'freshContinuationSupersededAt'`,
          contextIssueId: sql<unknown>`coalesce(${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId')`,
        })
          .from(heartbeatRuns).where(and(
            eq(heartbeatRuns.id, previousRunId),
            eq(heartbeatRuns.companyId, run.companyId),
          ));
        if (previousRunId !== executionOwnerId && (previous?.agentId !== run.agentId ||
            (previous.nativeIssueId ?? previous.issueId ?? previous.contextIssueId) !== issueId)) continue;
        // A terminal result can precede workspace/lease cleanup on this or
        // another controller. Local absence alone is not a release receipt.
        if (!isHeartbeatRunTerminalStatus(previous?.status) ||
            liveRunExecutions.has(previousRunId)) {
          return declined("predecessor_still_executing", previousRunId);
        }
        // A fresh continuation replaced the predecessor: its writes are revoked
        // and it shares no workspace with this run (a fenced remote epoch or a
        // new isolated workspace), so its cleanup continues without holding it.
        // A succeeded run named only as this run's source (a continuation of a
        // finished turn, not the task's execution owner) is not an attempt
        // this run replaces. A reusable sandbox lease it kept as `retained` is
        // a box this run can take over, so that lease alone does not hold it.
        // An `active` lease still holds: this run never takes over another
        // run's active lease, and the source's own settlement releases it.
        // The source's finalization and any lease cleanup that is pending,
        // failed or in flight hold this run as they hold any other.
        const continuesFinishedTurn = previousRunId !== executionOwnerId && previous?.status === "succeeded";
        if (!previous?.supersededByFreshContinuation && await hasPendingRunCleanup(tx, run.companyId, previousRunId,
          { ignoreHeldReusableLease: continuesFinishedTurn,
            // Fork: a failed turn that no close can save. This run gets another sandbox while the stop isn't confirmed, like any message.
            ignoreUnconfirmedStop: await failedTurnStaysUnsaved(tx, { companyId: run.companyId, issueId, heartbeatRunId: previousRunId }) })) {
          return declined("predecessor_cleanup_pending", previousRunId);
        }
      }
      // Regardless of the predecessor's error code, fresh-continuation
      // supersession, or whether `executionRunId` was already cleared,
      // `acquireRunLease` still blocks a replacement plugin task on
      // `(companyId, issueId, agentId)` while a retryable `pending_cleanup`
      // plugin lease without `portableTaskSuccessor` remains unsettled.
      if (issueId) {
        const pendingPluginCleanup = await findPendingPluginTaskLeaseCleanup(tx, run.companyId, issueId, run.agentId);
        if (pendingPluginCleanup) {
          return declined("predecessor_cleanup_pending", pendingPluginCleanup.heartbeatRunId ?? undefined);
        }
      }
      if (
        issueId &&
        owner?.workspacePendingSelection != null &&
        canApplyTaskWorkspaceSelectionAtAdmission({
          admittedInput: parseObject(run.runnerProfileJson).nativeExecutionInput,
          restarting: false,
          hasLeaseOwner: false,
        })
      ) {
        const selectionHold = await inspectPendingTaskWorkspaceSelectionHold(
          tx,
          { companyId: run.companyId, issueId, excludeRunId: run.id },
        );
        if (selectionHold.blocked && selectionHold.settling) {
          return declined(
            `pending_workspace_selection_${selectionHold.reason ?? "recovery_settling"}`,
          );
        }
      }
      // A finished run of this task still holds its sandbox to close the warm session it
      // owes (the previous turn saves only on that close). Leave this run queued, shown as
      // waiting for the previous run, until that release stops and keeps the sandbox; its
      // acquisition then resumes the sandbox with the saved session, not a new one.
      if (issueId) {
        const owing = await runOwingWarmClose(tx, { companyId: run.companyId, agentId: run.agentId, issueId, runId: run.id });
        if (owing) return declined("predecessor_cleanup_pending", owing);
      }
      // The source turn can finish, and its reply land, between the answer before
      // this claim and this lock. Leave the run queued: the next pass asks again.
      if (sourceTurnSeen !== null && issueId) {
        const owes = await finishedChatTurnOwes(run, issueId, tx);
        if (owes === false || (owes && !sourceTurnSeen)) return declined("recovery_source_turn_finished", run.retryOfRunId ?? undefined);
      }
      // Ours: likewise a failed turn can end and hand its messages back in between.
      if (!handedBack && await retryOfHandedBackTurn(tx, run)) return declined("failed_turn_handed_back", run.retryOfRunId ?? undefined);
      return { ownsIssue, blocked: false };
    }
    let issueExecutionBoundInClaimTx = false;
    let wakeupAlreadyClaimedInTx = false;
    async function bindClaimedIssueExecution(tx: Db, ownsIssue: boolean, claimedRun: typeof heartbeatRuns.$inferSelect | null | undefined) {
      if (!claimedRun || !issueId || !ownsIssue) return;
      // Release and the bounded scheduler can insert a retry directly, without wakeup().
      // Bind that retry at its first claim, before preparation can replace a saved session.
      if (!run.startedAt && agent.adapterType === "paperclip_runner") await takeCancelledCrashStart(tx, claimedRun, issueId);
      const inherited = claimedRun.contextSnapshot?.preTurnRetrySession;
      const binding = { companyId: run.companyId, agentId: run.agentId, issueId, runId: claimedRun.id };
      // Fork: the next receiver must prove the whole Retry before session preparation.
      const replacement = !run.startedAt && claimedRun.retryOfRunId && agent.adapterType === "paperclip_runner" &&
        parseObject(inherited).receivingRunId !== claimedRun.id && claimedRun.contextSnapshot?.forceFreshSession !== true &&
        claimedRun.contextSnapshot?.requireSameSession !== true &&
        (claimedRun.scheduledRetryReason === "agent_directory_busy" || claimedRun.contextSnapshot?.wakeReason === "issue_continuation_needed")
        ? await replacementRetryPin(tx, binding, claimedRun.retryOfRunId, claimedRun.id) : null;
      if (replacement) claimedRun.contextSnapshot = { ...claimedRun.contextSnapshot, preTurnRetrySession: replacement };
      if (!run.startedAt && claimedRun.contextSnapshot && (await checkPreTurnOpening(tx, binding,
        claimedRun.responsibleUserId, claimedRun.contextSnapshot) || replacement)) {
        await tx.update(heartbeatRuns).set({ contextSnapshot: claimedRun.contextSnapshot })
          .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, claimedRun.id)));
      } else if (!run.startedAt && parseObject(inherited).receivingRunId !== claimedRun.id) {
        const saved = claimedRun.retryOfRunId && agent.adapterType === "paperclip_runner"
          && claimedRun.contextSnapshot?.forceFreshSession !== true && claimedRun.contextSnapshot?.requireSameSession !== true
          ? await preTurnRetrySession(tx, { companyId: run.companyId, agentId: run.agentId, issueId, runId: claimedRun.retryOfRunId }, true,
            claimedRun.scheduledRetryReason != null)
          : null;
        if (saved || inherited != null) {
          const context = { ...claimedRun.contextSnapshot };
          delete context.preTurnRetrySession;
          if (saved) context.preTurnRetrySession = { ...saved, receivingRunId: claimedRun.id };
          claimedRun.contextSnapshot = context;
          await tx.update(heartbeatRuns).set({ contextSnapshot: context })
            .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, claimedRun.id)));
        }
      }
      await notifyStatusCardIssueChange(tx, run.companyId);
      await tx.update(issues).set({
        executionRunId: claimedRun.id,
        executionAgentNameKey: normalizeAgentNameKey(agent.name),
        executionLockedAt: claimedAt,
        updatedAt: claimedAt,
      }).where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).catch((error: unknown) => {
        // Another open task of the same routine holds its execution slot, for
        // example a failed run that waits for its scheduled resume. Roll back
        // this claim and keep the run queued until that slot is released.
        if (isUniqueViolation(error, "issues_open_routine_execution_uq")) {
          throw conflict("Another execution for this routine is already in progress");
        }
        throw error;
      });
      issueExecutionBoundInClaimTx = true;
    }
    const nativeReviewContext = readNativeReviewAssignmentContext(context);
    const queuedCommentIds = queuedCommentIdsFromRunContext(context);
    if (
      issueId &&
      run.invocationSource === "automation" &&
      queuedCommentIds.length > 0
    )
      await options.beforeChatControlRecoveryCheck?.({
        runId: run.id,
        issueId,
        stage: "claim",
      });
    const claimTxStartMs = Date.now();
    class StaleClaimRollback extends Error {}
    const queuedCommentClaim =
      !nativeReviewContext && issueId && run.wakeupRequestId && queuedCommentIds.length > 0
        ? await db
            .transaction(async (tx) => {
              const issueClaim = await lockIssueExecutionClaim(tx as unknown as Db);
              if (issueClaim.blocked) return { kind: "stale" as const, run: null };
              const [wakeRows, lockedRunRows, prefetchedCommentRows] = await Promise.all([
                tx
                  .select()
                  .from(agentWakeupRequests)
                  .where(
                    and(
                      eq(agentWakeupRequests.id, run.wakeupRequestId!),
                      eq(agentWakeupRequests.companyId, run.companyId),
                      eq(agentWakeupRequests.agentId, run.agentId),
                    ),
                  )
                  .for("update")
                  .limit(1),
                tx
                  .select()
                  .from(heartbeatRuns)
                  .where(
                    and(
                      eq(heartbeatRuns.id, run.id),
                      eq(heartbeatRuns.companyId, run.companyId),
                      eq(heartbeatRuns.agentId, run.agentId),
                    ),
                  )
                  .for("update")
                  .limit(1),
                tx
                  .select({
                    id: issueComments.id,
                    deletedAt: issueComments.deletedAt,
                    createdAt: issueComments.createdAt,
                  })
                  .from(issueComments)
                  .where(
                    and(
                      eq(issueComments.companyId, run.companyId),
                      eq(issueComments.issueId, issueId),
                      inArray(issueComments.id, queuedCommentIds),
                    ),
                  ),
              ]);
              const wake = wakeRows[0] ?? null;
              const lockedRun = lockedRunRows[0] ?? null;
              if (
                !wake ||
                (wake.status !== "queued" && !(wake.status === "claimed" &&
                  parseObject(lockedRun?.resultJson?.configurationSupersession).state === "ready")) ||
                wake.runId !== run.id ||
                !lockedRun ||
                lockedRun.status !== "queued" ||
                lockedRun.wakeupRequestId !== wake.id
              ) {
                return { kind: "stale" as const, run: null };
              }
              // A supersession requeue can also have coalesced comments on its claimed wake.
              const authoritativeIds = queuedCommentIdsFromWakePayload(wake.payload);
              const prefetchedCommentIdSet = new Set(queuedCommentIds);
              const missingAuthoritativeIds = authoritativeIds.filter((id) => !prefetchedCommentIdSet.has(id));
              const commentRows =
                missingAuthoritativeIds.length > 0
                  ? [
                      ...prefetchedCommentRows,
                      ...(await tx
                        .select({
                          id: issueComments.id,
                          deletedAt: issueComments.deletedAt,
                          createdAt: issueComments.createdAt,
                        })
                        .from(issueComments)
                        .where(
                          and(
                            eq(issueComments.companyId, run.companyId),
                            eq(issueComments.issueId, issueId),
                            inArray(issueComments.id, missingAuthoritativeIds),
                          ),
                        )),
                    ]
                  : prefetchedCommentRows;

              // Both Pause sweeps may have finished since the dispatcher read a ready agent.
              // The issue is already locked. Don't wait behind a lifecycle writer with the
              // run lock held: leave the receipt queued for the next ready pass instead.
              let closed: { status: string; at: Date | null } | undefined;
              const kept = lockedRun.resultJson?.manualPauseKept === true;
              if (!lockedRun.startedAt && (kept || typeof wake.payload?.promotedAfterPersonStopRunId === "string")) {
                const [current] = await tx.select({ status: agents.status, lifecycle: agents.lifecycleState,
                  taskStatus: issues.status, cancelledAt: issues.cancelledAt, completedAt: issues.completedAt })
                  .from(agents).innerJoin(issues, and(eq(issues.companyId, agents.companyId), eq(issues.id, issueId)))
                  .where(and(eq(agents.companyId, run.companyId), eq(agents.id, run.agentId)))
                  .for("share", { of: agents, skipLocked: true });
                if (!current || current.lifecycle !== "ready" || !isAgentStatusInvokable(current.status)) {
                  return { kind: "stale" as const, run: null };
                }
                // Only an open task can have been kept. A comment sent after it closed
                // still has the ordinary right to reopen it; the older message does not.
                if (kept && (current.taskStatus === "done" || current.taskStatus === "cancelled")) {
                  closed = { status: current.taskStatus, at: current.taskStatus === "done" ? current.completedAt : current.cancelledAt };
                }
              }

              let chatControlProfilePatch: Record<string, unknown> = {};
              if (lockedRun.invocationSource === "automation") {
                const admission = readChatControlRecoveryAdmission(lockedRun);
                if (admission === "invalid")
                  return { kind: "stale" as const, run: null };
                const proof = await readChatControlRecoveryStop(
                  tx as unknown as Db,
                  {
                    companyId: lockedRun.companyId,
                    issueId,
                    agentId: lockedRun.agentId,
                    sourceRunId: lockedRun.id,
                  },
                  true,
                  { lockedInTransaction: true, run: lockedRun, wake },
                );
                if (proof.kind === "unresolved")
                  return { kind: "stale" as const, run: null };
                if (proof.kind === "stopped") {
                  const error =
                    "Automatic continuation stopped by the committed chat conversation close. Send a fresh request in chat or on the task.";
                  await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId });
                  await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
                  await notifyExternalAgentSettlement(tx, { companyId: run.companyId, runId: run.id });
                  await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
                  await notifyExecutionRunWork(tx, { companyId: run.companyId, agentId: run.agentId, runId: run.id });
                  await notifyUnsafeWorkspaceExportRunChange(tx, run);
                  const [cancelled] = await tx
                    .update(heartbeatRuns)
                    .set({
                      status: "cancelled",
                      errorCode: CHAT_CONTROL_RECOVERY_STOP_CODE,
                      error,
                      finishedAt: claimedAt,
                      resultJson: {
                        ...parseObject(lockedRun.resultJson),
                        automaticRecovery: {
                          code: CHAT_CONTROL_RECOVERY_STOP_CODE,
                          providerDispatched: false,
                          sourceRunId: proof.sourceRunId,
                          conversationId: proof.conversationId,
                          publicationId: proof.publicationId,
                        },
                      },
                      updatedAt: claimedAt,
                    })
                    .where(
                      and(
                        eq(heartbeatRuns.id, lockedRun.id),
                        eq(heartbeatRuns.status, "queued"),
                      ),
                    )
                    .returning();
                  if (!cancelled) return { kind: "stale" as const, run: null };
                  await tx
                    .update(agentWakeupRequests)
                    .set({
                      status: "skipped",
                      error,
                      finishedAt: claimedAt,
                      updatedAt: claimedAt,
                    })
                    .where(eq(agentWakeupRequests.id, wake.id));
                  await tx
                    .update(issues)
                    .set({
                      executionRunId: null,
                      executionAgentNameKey: null,
                      executionLockedAt: null,
                      updatedAt: claimedAt,
                    })
                    .where(
                      and(
                        eq(issues.id, issueId),
                        eq(issues.companyId, run.companyId),
                        eq(issues.executionRunId, run.id),
                      ),
                    );
                  return { kind: "cancelled" as const, run: cancelled };
                }
                chatControlProfilePatch = {
                  [CHAT_CONTROL_RECOVERY_ADMISSION_KEY]:
                    chatControlRecoveryAdmission(
                      lockedRun,
                      admission === "admitted" ? "admitted" : "required",
                    ),
                };
              }
              const claimProfilePatchJson = JSON.stringify({
                ...chatControlProfilePatch,
                adapterDispatch: { adapterType: agent.adapterType },
              });
              if (authoritativeIds.length === 0 && !closed) {
                await withExternalAdmissionGuard(tx, run.companyId, run.agentId, async () => {
                  takesPlace(slots, await assertNoExternalOverlapAndRunSlotFree(tx, run, slots?.atWork));
                });
                await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId });
                const [claimedRun] = await tx
                  .update(heartbeatRuns)
                  .set({
                    status: "running",
                    runnerProfileJson: sql`(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object' then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) || ${claimProfilePatchJson}::jsonb`,
                    ...legacyControllerClaim(run.runtimeMode),
                    responsibleUserId,
                    startedAt: lockedRun.startedAt ?? claimedAt,
                    updatedAt: claimedAt,
                  })
                  .where(
                    and(
                      eq(heartbeatRuns.id, lockedRun.id),
                      eq(heartbeatRuns.status, "queued"),
                    ),
                  )
                  .returning();
                await bindClaimedIssueExecution(tx as unknown as Db, issueClaim.ownsIssue, claimedRun);
                // Ours: the first claim's read-tracking stamp, in this claim's transaction, from the locked row.
                if (claimedRun && !lockedRun.startedAt) await stampReadTrackedRun(tx as unknown as Db, { companyId: run.companyId, runId: run.id });
                if (claimedRun) await offerWaitingMonitors(tx as unknown as Db, claimedRun, slots?.offered);
                if (localDispatch && claimedRun) await confirmSharedAdmission(tx);
                confirmRunAdmissionStillOpen(claimedRun, run.agentId);
                return claimedRun
                  ? { kind: "claimed" as const, run: claimedRun }
                  : { kind: "stale" as const, run: null };
              }
              const liveIds = authoritativeIds.filter((commentId) => {
                const comment = commentRows.find((row) => row.id === commentId);
                return Boolean(comment && !comment.deletedAt && (!closed || (closed.at && comment.createdAt > closed.at)));
              });
              if (liveIds.length === 0) {
                const reason = closed ? `The task was ${closed.status} after the agent was paused` : "Queued messages were discarded before dispatch";
                await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId });
                await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
                await notifyExternalAgentSettlement(tx, { companyId: run.companyId, runId: run.id });
                await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
                await notifyExecutionRunWork(tx, { companyId: run.companyId, agentId: run.agentId, runId: run.id });
                await notifyUnsafeWorkspaceExportRunChange(tx, run);
                const [cancelled] = await tx
                  .update(heartbeatRuns)
                  .set({
                    status: "cancelled",
                    finishedAt: claimedAt,
                    error: reason,
                    errorCode: closed ? "issue_terminal_status" : "queued_comment_discarded",
                    updatedAt: claimedAt,
                  })
                  .where(
                    and(
                      eq(heartbeatRuns.id, lockedRun.id),
                      eq(heartbeatRuns.status, "queued"),
                    ),
                  )
                  .returning();
                await tx
                  .update(agentWakeupRequests)
                  .set({
                    status: "cancelled",
                    finishedAt: claimedAt,
                    error: reason,
                    updatedAt: claimedAt,
                  })
                  .where(eq(agentWakeupRequests.id, wake.id));
                await tx
                  .update(issues)
                  .set({
                    executionRunId: null,
                    executionAgentNameKey: null,
                    executionLockedAt: null,
                    updatedAt: claimedAt,
                  })
                  .where(
                    and(
                      eq(issues.id, issueId),
                      eq(issues.companyId, run.companyId),
                      eq(issues.executionRunId, run.id),
                    ),
                  );
                return {
                  kind: "cancelled" as const,
                  run: cancelled ?? lockedRun,
                };
              }

              await withExternalAdmissionGuard(tx, run.companyId, run.agentId, async () => {
                takesPlace(slots, await assertNoExternalOverlapAndRunSlotFree(tx, run, slots?.atWork));
              });
              // For a configuration supersession, leave the wake to the dispatch fence.
              const claimsWakeupInTx = parseObject(lockedRun.resultJson?.configurationSupersession).state !== "ready";
              const bindIssueExecution = Boolean(issueId && issueClaim.ownsIssue);
              await Promise.all([
                notifyChatRunMilestones(tx, { companyId: run.companyId, issueId }),
                bindIssueExecution ? notifyStatusCardIssueChange(tx, run.companyId) : Promise.resolve(),
              ]);
              const [, [claimedRun]] = await Promise.all([
                claimsWakeupInTx
                  ? tx
                    .update(agentWakeupRequests)
                    .set({
                      status: "claimed",
                      claimedAt,
                      payload: withQueuedCommentIdsInWakePayload(
                        wake.payload,
                        liveIds,
                      ),
                      updatedAt: claimedAt,
                    })
                    .where(eq(agentWakeupRequests.id, wake.id))
                  : Promise.resolve(),
                tx
                  .update(heartbeatRuns)
                  .set({
                    status: "running",
                    runnerProfileJson: sql`(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object' then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) || ${claimProfilePatchJson}::jsonb`,
                      ...legacyControllerClaim(run.runtimeMode),
                    responsibleUserId,
                    startedAt: lockedRun.startedAt ?? claimedAt,
                    contextSnapshot: withQueuedCommentIdsInRunContext(
                      lockedRun.contextSnapshot,
                      liveIds,
                    ),
                    updatedAt: claimedAt,
                  })
                  .where(
                    and(
                      eq(heartbeatRuns.id, lockedRun.id),
                      eq(heartbeatRuns.status, "queued"),
                    ),
                  )
                  .returning(),
                bindIssueExecution
                  ? tx.update(issues).set({
                      executionRunId: lockedRun.id,
                      executionAgentNameKey: normalizeAgentNameKey(agent.name),
                      executionLockedAt: claimedAt,
                      updatedAt: claimedAt,
                    }).where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).catch((error: unknown) => {
                      if (isUniqueViolation(error, "issues_open_routine_execution_uq")) {
                        throw conflict("Another execution for this routine is already in progress");
                      }
                      throw error;
                    })
                  : Promise.resolve(),
              ]);
              if (!claimedRun) throw new StaleClaimRollback();
              if (claimsWakeupInTx) wakeupAlreadyClaimedInTx = true;
              if (bindIssueExecution) issueExecutionBoundInClaimTx = true;
              if (!lockedRun.startedAt) await stampReadTrackedRun(tx as unknown as Db, { companyId: run.companyId, runId: run.id });
              await offerWaitingMonitors(tx as unknown as Db, claimedRun, slots?.offered);
              if (localDispatch) await confirmSharedAdmission(tx);
              confirmRunAdmissionStillOpen(claimedRun, run.agentId);
              return { kind: "claimed" as const, run: claimedRun };
            })
            .catch((error) => {
              if (error instanceof StaleClaimRollback || isExternalChatWaitAuthorizationContention(error) || error instanceof RunAdmissionClosedDuringClaim)
                return { kind: "stale" as const, run: null };
              if (error instanceof AgentRunSlotsFull || error instanceof ServerRunSlotsFull) {
                if (slots) slots.refused = error instanceof AgentRunSlotsFull ? "agent" : error instanceof ModelRunSlotsFull ? "model" : "server";
                return { kind: "stale" as const, run: null };
              }
              throw error;
            })
        : null;
    if (queuedCommentClaim?.kind === "cancelled") {
      await appendRunEvent(queuedCommentClaim.run, {
        eventType: "lifecycle",
        stream: "system",
        level: "warn",
        message:
          queuedCommentClaim.run.error ??
          "Queued messages were discarded before dispatch",
      });
      publishLiveEvent({
        companyId: queuedCommentClaim.run.companyId,
        type: "heartbeat.run.status",
        payload: {
          runId: queuedCommentClaim.run.id,
          agentId: queuedCommentClaim.run.agentId,
          status: queuedCommentClaim.run.status,
          invocationSource: queuedCommentClaim.run.invocationSource,
          triggerDetail: queuedCommentClaim.run.triggerDetail,
          error: queuedCommentClaim.run.error ?? null,
          errorCode: queuedCommentClaim.run.errorCode ?? null,
          startedAt: queuedCommentClaim.run.startedAt
            ? new Date(queuedCommentClaim.run.startedAt).toISOString()
            : null,
          finishedAt: queuedCommentClaim.run.finishedAt
            ? new Date(queuedCommentClaim.run.finishedAt).toISOString()
            : null,
        },
      });
      publishRunLifecyclePluginEvent(queuedCommentClaim.run);
      // Fire-and-forget: nothing else in this path depends on the emission,
      // so it must not delay the return.
      void emitAgentTaskRun(db, queuedCommentClaim.run);
      return null;
    }
    const claimed = queuedCommentClaim
      ? queuedCommentClaim.run
      : await withChatControlRecoveryGate(
          run,
          "claim",
          async (tx, gateContext) => {
            const ordinaryProfilePatchJson = JSON.stringify({
              ...(gateContext?.chatControlProfilePatch ?? {}),
              adapterDispatch: { adapterType: agent.adapterType },
            });
            const claimValues = {
              status: "running",
              runnerProfileJson: sql`(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object' then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) || ${ordinaryProfilePatchJson}::jsonb`,
              ...legacyControllerClaim(run.runtimeMode),
              responsibleUserId,
              startedAt: run.startedAt ?? claimedAt,
              updatedAt: claimedAt,
            };
            if (nativeReviewContext) {
              if (run.scheduledRetryReason === "native_provider_overloaded") {
                const predecessor = await lockIssueExecutionClaim(tx, gateContext?.issueOwner);
                if (predecessor.blocked) return null;
              }
              const runReviewClaim = async (reviewTx: Db) => {
                if (blockersWent && issueId) {
                  await reviewTx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("update");
                  if (await blockedAgain(reviewTx)) return null;
                }
                const reviewClaim = await claimQueuedNativeReviewRun(reviewTx, {
                  run, claimedAt, claimValues,
                  agentNameKey: normalizeAgentNameKey(agent.name),
                  takesPlace: place => takesPlace(slots, place),
                });
                if (localDispatch && reviewClaim) await confirmSharedAdmission(reviewTx);
                confirmRunAdmissionStillOpen(reviewClaim, run.agentId);
                return reviewClaim;
              };
              return gateContext?.inTransaction
                ? runReviewClaim(tx)
                : tx.transaction(async (reviewTx) => runReviewClaim(reviewTx as unknown as Db));
            }
            const runOrdinaryClaim = async (claimTx: Parameters<Parameters<Db["transaction"]>[0]>[0]) => {
              const claimDb = claimTx as unknown as Db;
              const issueClaim = await lockIssueExecutionClaim(claimDb, gateContext?.issueOwner);
              if (issueClaim.blocked) return null;
              const lockedRun = gateContext?.lockedRun
                ? gateContext.lockedRun
                : (
                    await Promise.all([
                      run.wakeupRequestId
                        ? claimTx
                            .select({ id: agentWakeupRequests.id })
                            .from(agentWakeupRequests)
                            .where(
                              and(
                                eq(agentWakeupRequests.id, run.wakeupRequestId),
                                eq(agentWakeupRequests.companyId, run.companyId),
                                eq(agentWakeupRequests.agentId, run.agentId),
                              ),
                            )
                            .for("update")
                        : Promise.resolve([]),
                      // Only what the claim reads; the row's large columns stay in the database.
                      claimTx
                        .select({
                          status: heartbeatRuns.status,
                          startedAt: heartbeatRuns.startedAt,
                          resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["configurationSupersession"]),
                        })
                        .from(heartbeatRuns)
                        .where(
                          and(
                            eq(heartbeatRuns.id, run.id),
                            eq(heartbeatRuns.companyId, run.companyId),
                            eq(heartbeatRuns.agentId, run.agentId),
                          ),
                        )
                        .for("update"),
                    ])
                  )[1][0] ?? null;
              if (!lockedRun || lockedRun.status !== "queued") return null;
              await withExternalAdmissionGuard(claimTx, run.companyId, run.agentId, async () => {
                takesPlace(slots, await assertNoExternalOverlapAndRunSlotFree(claimTx, run, slots?.atWork));
              });
              const claimWakeId = parseObject(lockedRun.resultJson?.configurationSupersession).state === "ready"
                ? null : run.wakeupRequestId;
              await Promise.all([
                notifyChatRunMilestones(claimTx, { companyId: run.companyId, runId: run.id, issueId: issueId ?? undefined }),
                claimWakeId
                  ? notifyExternalConversationSettlement(claimTx, {
                      companyId: run.companyId,
                      issueId: issueId ?? undefined,
                      runId: run.id,
                    })
                  : Promise.resolve(),
                claimWakeId
                  ? notifyStrandedAgentStatus(claimTx, { companyId: run.companyId, agentId: run.agentId })
                  : Promise.resolve(),
              ]);
              const [, [claimedRun]] = await Promise.all([
                claimWakeId
                  ? claimTx
                      .update(agentWakeupRequests)
                      .set({ status: "claimed", claimedAt, updatedAt: claimedAt })
                      .where(
                        and(
                          eq(agentWakeupRequests.id, claimWakeId),
                          eq(agentWakeupRequests.companyId, run.companyId),
                          eq(agentWakeupRequests.agentId, run.agentId),
                          ne(agentWakeupRequests.status, "cancelled"),
                        ),
                      )
                  : Promise.resolve(),
                claimTx
                  .update(heartbeatRuns)
                  .set(claimValues)
                  .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "queued")))
                  .returning(),
              ]);
              if (!claimedRun) throw new StaleClaimRollback();
              if (claimWakeId) wakeupAlreadyClaimedInTx = true;
              // Fork: this also pins the saved session for the server's own retry, so it needs the claimed row.
              await bindClaimedIssueExecution(claimDb, issueClaim.ownsIssue, claimedRun);
              await offerWaitingMonitors(claimDb, claimedRun, slots?.offered);
              if (!lockedRun.startedAt) await stampReadTrackedRun(claimDb, { companyId: run.companyId, runId: run.id });
              if (localDispatch) await confirmSharedAdmission(claimTx);
              confirmRunAdmissionStillOpen(claimedRun, run.agentId);
              return claimedRun;
            };
            return gateContext?.inTransaction
              ? runOrdinaryClaim(tx as unknown as Parameters<Parameters<Db["transaction"]>[0]>[0])
              : tx.transaction((claimTx) => runOrdinaryClaim(claimTx));
          },
          false,
          { deferClaimProfilePatch: !nativeReviewContext, loaded: prefetched?.loaded },
        ).catch((error: unknown) => {
          if (error instanceof StaleClaimRollback || error instanceof RunAdmissionClosedDuringClaim) return null;
          if (error instanceof AgentRunSlotsFull || error instanceof ServerRunSlotsFull) {
            if (slots) slots.refused = error instanceof AgentRunSlotsFull ? "agent" : error instanceof ModelRunSlotsFull ? "model" : "server";
            return null;
          }
          throw error;
        });
    if (savedClaimRefused) {
      // Re-enter the cancellation owner after releasing the claim locks. A
      // concurrent Stop or another claimant still wins its normal CAS.
      const result = await runDispatch.cancelStaleQueuedRun({ runId: run.id, companyId: run.companyId, expectedStatus: "queued" });
      if (result.outcome === "cancelled") applyRunDispatchPostCommitEffects(result.postCommitEffects);
    }
    // Fork: cancelled as if the claim had seen that blocker first. If it has gone again meanwhile, the run stays queued for the next pass.
    if (!claimed && blockersBack.ids && issueId) await cancelQueuedRunForBlockedDependencies(run, issueId, blockersBack.ids);
    if (!claimed) return null;
    const claimTxMs = Date.now() - claimTxStartMs;
    logger.info(
      {
        runId: claimed.id,
        companyId: claimed.companyId,
        agentId: claimed.agentId,
        issueId: issueId ?? null,
        claimPath: queuedCommentClaim ? "queued_comment" : nativeReviewContext ? "native_review" : "ordinary",
        hadPredecessorExecutionRun,
        queueWaitBeforeClaimMs,
        runAgeBeforeClaimMs,
        batch1Ms,
        batch2Ms,
        stalenessMs,
        claimTxMs,
        totalClaimMs: Date.now() - claimStartMs,
      },
      "claimQueuedRun timing",
    );

    publishLiveEvent({
      companyId: claimed.companyId,
      type: "heartbeat.run.status",
      payload: {
        runId: claimed.id,
        agentId: claimed.agentId,
        status: claimed.status,
        invocationSource: claimed.invocationSource,
        triggerDetail: claimed.triggerDetail,
        error: claimed.error ?? null,
        errorCode: claimed.errorCode ?? null,
        startedAt: claimed.startedAt
          ? new Date(claimed.startedAt).toISOString()
          : null,
        finishedAt: claimed.finishedAt
          ? new Date(claimed.finishedAt).toISOString()
          : null,
      },
    });
    if (!synchronizePluginWorkers) publishRunLifecyclePluginEvent(claimed);
    else deferRunStartPluginEvent(claimed);

    if (!nativeReviewContext && parseObject(claimed.resultJson?.configurationSupersession).state !== "ready") {
      crashPoint("wake.claim.after_run_running_before_wakeup_claimed");
      if (!wakeupAlreadyClaimedInTx) {
        await setWakeupStatus(claimed.wakeupRequestId, "claimed", { claimedAt });
      }
    }

    // Fix A (lazy locking): stamp executionRunId now that the run is actually running,
    // not at queue time. When bindClaimedIssueExecution already bound the issue
    // execution lock inside the claim transaction, avoid a redundant agent lookup
    // and duplicate issue update on the hot path.
    const claimedContext = parseObject(claimed.contextSnapshot);
    const claimedIssueId = readNonEmptyString(claimedContext.issueId);
    const claimedWakeReason = readNonEmptyString(claimedContext.wakeReason);
    if (
      !issueExecutionBoundInClaimTx &&
      !nativeReviewContext && claimedIssueId &&
      claimedWakeReason !== "source_scoped_recovery_action"
    ) {
      await db
        .update(issues)
        .set({
          executionRunId: claimed.id,
          executionAgentNameKey: normalizeAgentNameKey(agent.name),
          executionLockedAt: claimedAt,
          updatedAt: claimedAt,
        })
        .where(
          and(
            eq(issues.id, claimedIssueId),
            eq(issues.companyId, claimed.companyId),
            // Mention/context runs can touch an issue, but only the current assignee
            // owns the issue execution lock shown as the active run.
            eq(issues.assigneeAgentId, claimed.agentId),
            ["native_safe_replacement", "native_provider_overloaded"].includes(claimed.scheduledRetryReason ?? "")
              ? or(
                  isNull(issues.checkoutRunId),
                  eq(issues.checkoutRunId, claimed.id),
                )
              : undefined,
            or(
              isNull(issues.executionRunId),
              eq(issues.executionRunId, claimed.id),
            ),
          ),
        );
    }

    return claimed;
  }

  // startNextQueuedRunForAgent checks admission suppression once, then claims
  // runs (sets status "running"), then dispatches each to executeRun, which
  // checks suppression again before it does any work. Suppression (task
  // drain, worktree mode, a database restore) can start in the gap between
  // those two checks. When executeRun's check catches that, the run is
  // already claimed — release it back to "queued" so it does not keep a
  // running execution lock that nothing will ever process. This runs inside
  // the same promise startNextQueuedRunForAgent already tracks in
  // activeRunExecutionPromises, so getTaskDrainStatus() keeps reporting the
  // run as active until the release finishes.
  //
  // The run row, the wakeup request, and the issue execution lock all guard
  // the same claim, so one transaction commits all three writes together. A
  // partial write (for example the run flips to "queued" but the wakeup or
  // issue update then fails) would let the execution promise clear from
  // activeRunExecutionPromises while the wakeup stayed "claimed" or the
  // issue stayed locked to a queued run — task-drain status would then read
  // quiescent while the database still held part of the old claim.
  async function releaseRunClaimedJustBeforeSuppression(runId: string, owned?: HeartbeatRun, ownerBootId?: string) {
    const now = new Date();
    return db.transaction(async (tx) => {
      // With no claim to name, the run must still belong to this boot: its legacy controller, or a native run's
      // coordinator. The coordinator is locked first (coordinator, then run) and both are named in the release.
      if (ownerBootId) await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.controllerBootId, ownerBootId))).for("share");
      const bootOwned = ownerBootId ? or(
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.controllerBootId, ownerBootId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), sql`exists (select 1 from ${nativeRunFinalizations}
          where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id} and ${nativeRunFinalizations.controllerBootId} = ${ownerBootId})`))
        : undefined;
      const [candidate] = await tx.select({ companyId: heartbeatRuns.companyId, contextSnapshot: heartbeatRuns.contextSnapshot,
        issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId })
        .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"), owned
          ? and(eq(heartbeatRuns.companyId, owned.companyId),
            owned.controllerBootId ? eq(heartbeatRuns.controllerBootId, owned.controllerBootId) : isNull(heartbeatRuns.controllerBootId),
            owned.startedAt ? eq(heartbeatRuns.startedAt, owned.startedAt) : isNull(heartbeatRuns.startedAt),
            or(eq(heartbeatRuns.executionStage, "preparing"), isNull(heartbeatRuns.executionStage)))
          : undefined, bootOwned)).for("update");
      if (!candidate) return;
      // A released claim is queued again without a start. Wake its dispatch now
      // instead of leaving it for the queued-run liveness scan, whether or not
      // another process owns the claim.
      await notifyQueuedRunDispatch(tx, { companyId: candidate.companyId, runId });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      const snapshot = parseObject(candidate.contextSnapshot);
      const rawBoundIssueId =
        candidate.nativeIssueId ??
        candidate.issueId ??
        readNonEmptyString(snapshot.issueId) ??
        readNonEmptyString(snapshot.taskId) ??
        undefined;
      const boundIssueId = rawBoundIssueId && isUuidLike(rawBoundIssueId)
        ? rawBoundIssueId
        : undefined;
      await notifyChatRunMilestones(tx, { companyId: candidate.companyId, runId,
        issueId: boundIssueId });
      const released = await tx
        .update(heartbeatRuns)
        .set({
          status: "queued",
          startedAt: null,
          responsibleUserId: null,
          ...(owned ? { controllerBootId: null, controllerProcess: null, controllerLeaseExpiresAt: null, executionStage: null } : {}),
          updatedAt: now,
        })
        .where(
          and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"), bootOwned),
        )
        .returning()
        .then((rows) => rows[0] ?? null);
      if (!released) return;

      if (released.wakeupRequestId) {
        await tx
          .update(agentWakeupRequests)
          .set({ status: "queued", claimedAt: null, updatedAt: now })
          .where(and(eq(agentWakeupRequests.id, released.wakeupRequestId), ne(agentWakeupRequests.status, "cancelled")));
      }

      const context = parseObject(released.contextSnapshot);
      const issueId = readNonEmptyString(context.issueId);
      if (issueId) {
        await tx
          .update(issues)
          .set({
            executionRunId: null,
            executionAgentNameKey: null,
            executionLockedAt: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(issues.id, issueId),
              eq(issues.companyId, released.companyId),
              eq(issues.executionRunId, released.id),
            ),
          );
      }
      // This is not a terminal transition: the same run ID can be claimed
      // again. Drop its old offers before that claim can see it as running.
      if (context.wakeReason === "issue_monitor_due") {
        await tx.update(heartbeatRuns).set({
          resultJson: sql`${heartbeatRuns.resultJson} - 'monitorOfferBy'`,
        }).where(and(eq(heartbeatRuns.companyId, released.companyId), eq(heartbeatRuns.agentId, released.agentId),
          eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.resultJson}->>'monitorOfferBy' = ${released.id}`));
      }
      return released;
    });
  }

  async function cancelQueuedRunForBlockedDependencies(
    run: typeof heartbeatRuns.$inferSelect,
    issueId: string,
    unresolvedBlockerIssueIds: string[],
  ) {
    const now = new Date();
    const reason =
      "Cancelled because issue dependencies are still blocked; Paperclip will wake the assignee when blockers resolve";
    let ready = false;
    const cancelled = await cancelRunIfStillQueued(run.id, {
      finishedAt: now,
      error: reason,
      errorCode: "issue_dependencies_blocked",
      resultJson: {
        ...parseObject(run.resultJson),
        stopReason: "issue_dependencies_blocked",
        effectiveTimeoutSec: 0,
        timeoutConfigured: false,
        timeoutSource: "dependency_gate",
        timeoutFired: false,
      },
    }, undefined, async tx => {
      // Fork: the caller read the blockers before it waited for the task. Whoever takes a blocker off holds the task, and the
      // wake for a finished blocker takes it too, so the answer under this lock holds until the run is cancelled.
      await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("no key update");
      const readiness = (await issuesSvc.listDependencyReadiness(run.companyId, [issueId], tx)).get(issueId);
      ready = (readiness?.unresolvedBlockerCount ?? 0) === 0;
      unresolvedBlockerIssueIds = readiness?.unresolvedBlockerIssueIds ?? [];
      return !ready;
    });
    if (ready) return "ready" as const;
    if (!cancelled) return null;

    await setWakeupStatus(run.wakeupRequestId, "skipped", {
      finishedAt: now,
      error: reason,
    });

    await db.transaction(async tx => {
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: run.companyId, issueId });
      await notifyNativeStatusReassessment(tx, { companyId: run.companyId, issueId });
      await tx
      .update(issues)
      .set({
        executionRunId: null,
        executionAgentNameKey: null,
        executionLockedAt: null,
        updatedAt: now,
      })
      .where(
        and(
          eq(issues.companyId, run.companyId),
          eq(issues.id, issueId),
          eq(issues.executionRunId, run.id),
        ),
      );
    });

    await appendRunEvent(cancelled, {
      eventType: "lifecycle",
      stream: "system",
      level: "warn",
      message: reason,
      payload: {
        issueId,
        unresolvedBlockerIssueIds,
      },
    });

    return cancelled;
  }

  async function resumeDeferredExecutionReceipts(scope: DeferredReceiptRecoveryOptions = {}) {
    if ((await getSchedulingSuppression()).suppressed) return;
    // Do not depend on finding a deferred receipt, or on the marked turn still being the newest.
    const cutoff = await getWorktreeExecutionCutoff();
    const noted = await pendingSteeredWakeReleases(db, scope, cutoff);
    for (const run of noted) {
      try {
        await releaseIssueExecutionAndPromote(run, { suppressImmediateRecovery: true, resumeStrandedQueue: true });
        if ((scope.steeredRunId || scope.requestId) && (await pendingSteeredWakeReleases(db, scope, cutoff)).length) {
          scope.onDeferredDeadline?.(Date.now() + 10_000);
        }
      } catch (err) {
        scope.onError?.(err);
        logger.warn({ err, runId: run.id }, "failed to resume a pending steered wake release");
      }
    }
    if (scope.steeredRunId) return;
    const usePrepared = supportsPreparedStatements(db);
    let scopedProbe: {
      status: string;
      reason: string | null;
      requestedByActorType: string | null;
      idempotencyKey: string | null;
      hasExecutionWait: boolean;
      hasQueuedCommentInterrupt: boolean;
      hasTaskRetryChat: boolean;
    } | null = null;
    if (scope.requestId) {
      const [row] = usePrepared
        ? await deferredScopedProbeStatements(db, scope.companyId ? "company_request" : "request").execute({
            requestId: scope.requestId,
            ...(scope.companyId ? { companyId: scope.companyId } : {}),
          })
        : await db
            .select({
              status: agentWakeupRequests.status,
              reason: agentWakeupRequests.reason,
              requestedByActorType: agentWakeupRequests.requestedByActorType,
              idempotencyKey: agentWakeupRequests.idempotencyKey,
              hasExecutionWait: sql<boolean>`${agentWakeupRequests.payload}->'executionWait' is not null`,
              hasQueuedCommentInterrupt: sql<boolean>`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
              hasTaskRetryChat: sql<boolean>`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}' is not null or ${agentWakeupRequests.payload}#>>'{taskRetry,queuedChatRequestId}' is not null`,
            })
            .from(agentWakeupRequests)
            .where(and(
              eq(agentWakeupRequests.id, scope.requestId),
              scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
            ))
            .limit(1);
      if (!row || row.status !== "deferred_issue_execution") return;
      scopedProbe = row;
    }
    const needsExecutionWaitComments = !scopedProbe
      || scopedProbe.reason === "task_retry"
      // Fork: also a person's message without a wait on it. An empty startup Stop can leave one that no other pass starts.
      || (!scopedProbe.hasQueuedCommentInterrupt && scopedProbe.requestedByActorType === "user");
    if (needsExecutionWaitComments) {
      await resumeExecutionWaitComments(scope);
    }
    const scopeShape = deferredScopeShape(scope.companyId, scope.requestId, cutoff);
    const scopeNoCutoffShape = deferredScopeNoCutoffShape(scope.companyId, scope.requestId);
    const scopeParams = {
      ...(scope.companyId ? { companyId: scope.companyId } : {}),
      ...(scope.requestId ? { requestId: scope.requestId } : {}),
      ...(cutoff ? { cutoff } : {}),
    };
    const staleBefore = new Date(Date.now() - 30_000);
    const pendingInterrupts: Array<{ id: string; companyId: string }> = scopedProbe && !scopedProbe.hasQueuedCommentInterrupt
      ? []
      : usePrepared
        ? await deferredPendingInterruptsStatements(db, scopeShape).execute({ ...scopeParams, staleBefore })
        : await db.select({ id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId })
            .from(agentWakeupRequests).innerJoin(companies, eq(companies.id, agentWakeupRequests.companyId))
            .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
              scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
              sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
              eq(companies.status, "active"),
              sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
              lte(agentWakeupRequests.updatedAt, staleBefore),
              cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
            .orderBy(asc(agentWakeupRequests.updatedAt)).limit(50);
    for (const wake of pendingInterrupts) {
      const touchNow = new Date();
      if (usePrepared) {
        await touchDeferredWakeupStatement(db).execute({ id: wake.id, now: touchNow });
      } else {
        await db.update(agentWakeupRequests).set({ updatedAt: touchNow }).where(and(
          eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        ));
      }
      await resumeQueuedCommentInterrupt(wake.companyId, wake.id).catch(err => {
        scope.onError?.(err);
        logger.warn({ err, queueId: wake.id }, "failed to resume interrupted comment queue");
      });
    }
    // Work-intent outbox: a message refused by a pause waits for the pause to
    // lift, not behind the run. Lifting the pause is the operator's explicit
    // authorization to send what the pause refused, as Send is after a Stop:
    // when the pause stopped the task's run, the release drain never promotes
    // queued work behind that acknowledged stop, so the lifted pause issues the
    // task's next explicit wake here. It reconsiders the exact saved receipt
    // through normal admission (a refusal rewrites the receipt in place) and
    // adopts it atomically, so it is delivered once. It runs before the
    // stranded-queue pass, which touches each saved wake.
    const skipPauseLifted = scopedProbe !== null && (
      !scopedProbe.hasExecutionWait
      || scopedProbe.requestedByActorType !== "user"
      || Boolean(scopedProbe.idempotencyKey?.startsWith("chat-inbound:"))
    );
    const pauseLifted: Array<{ wake: typeof agentWakeupRequests.$inferSelect }> = skipPauseLifted
      ? []
      : usePrepared
        ? await deferredPauseLiftedStatements(db, scopeShape).execute(scopeParams)
        : await db.select({ wake: agentWakeupRequests })
            .from(agentWakeupRequests)
            .innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId),
              sql`${issues.id} = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL}`,
              eq(issues.assigneeAgentId, agentWakeupRequests.agentId), isNull(issues.executionRunId),
              notInArray(issues.status, ["done", "cancelled"])))
            .innerJoin(companies, and(eq(companies.id, agentWakeupRequests.companyId), eq(companies.status, "active")))
            .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
              scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
              sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
              // Only messages the pause path saved (never a chat-inbound receipt,
              // which resumes through its own live authorization), and only pauses
              // this query can see lifted. A refusal by any other gate rewrites the
              // receipt's reason, so it never retries in a loop here.
              // A message the reconciler saved after its wake was lost waits on no
              // hold, so the same explicit wake sends it.
              pauseResumeTrigger,
              sql`(${agentWakeupRequests.payload}->'executionWait'->>'reason' in ('company.inactive', 'agent.not_invokable', 'wake_lost') or coalesce(${agentWakeupRequests.payload}->'executionWait'->'savedAtPauseStop' = 'true'::jsonb, false))`,
              eq(agentWakeupRequests.requestedByActorType, "user"),
              sql`(${issues.conversationAgentId} is null or ${issues.conversationUserId} = ${agentWakeupRequests.requestedByActorId} or coalesce(${agentWakeupRequests.payload}->>'mutation', '') <> 'annotation_reaction')`,
              sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
              sql`exists (select 1 from agents pause_agent where pause_agent.id = ${agentWakeupRequests.agentId}
                and pause_agent.status not in ('paused', 'terminated', 'pending_approval'))`,
              sql`NOT EXISTS (SELECT 1 FROM heartbeat_runs live_issue_run
                WHERE live_issue_run.company_id = ${issues.companyId}
                  AND (live_issue_run.context_snapshot->>'issueId' = ${issues.id}::text
                    OR live_issue_run.native_issue_id = ${issues.id})
                  AND live_issue_run.status IN ('queued', 'running', 'scheduled_retry'))`,
              cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
            .orderBy(asc(agentWakeupRequests.updatedAt)).limit(50);
    const pauseLiftedIssues = new Set<string>();
    for (const { wake: due } of pauseLifted) {
      // A cut turn gives several messages back at once (steered-wake-release.ts). They keep the order of their requests: those that
      // joined it as they were sent, then the turn's own opening.
      const cutRunId = due.payload?.steeredWakeReleasedFromRun;
      const wake = cutRunId ? pauseLifted.map(row => row.wake).filter(other => other.agentId === due.agentId
        && other.payload?.steeredWakeReleasedFromRun === cutRunId).sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime())[0]! : due;
      const issueKey = `${wake.companyId}:${String(wake.payload?.issueId)}`;
      if (pauseLiftedIssues.has(issueKey)) continue;
      pauseLiftedIssues.add(issueKey);
      // Consumption is per comment. The wake adopts every saved message of
      // the task for this agent, so each receipt drops the comments a
      // completed run already received; a receipt left empty is consumed.
      const issueKeyId = String(wake.payload?.issueId);
      const saved: Array<{ id: string; payload: typeof agentWakeupRequests.$inferSelect["payload"] }> = usePrepared
        ? await deferredSavedIssueWakesStatement(db).execute({
            companyId: wake.companyId, agentId: wake.agentId, issueId: issueKeyId,
          })
        : await db.select().from(agentWakeupRequests).where(and(
            eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
            eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
            sql`${agentWakeupRequests.payload}->>'issueId' = ${issueKeyId}`));
      for (const receipt of saved) {
        // An answer's receipt names the delivered comment that prompted its question; delivering that comment
        // is not delivering the answer, so only message receipts are consumed here.
        if (parseObject(receipt.payload).mutation === "interaction" && !returnedWakeCardClose(parseObject(receipt.payload))) continue;
        const commentIds = queuedCommentIdsFromWakePayload(receipt.payload);
        const delivered = await deliveredQueuedCommentIds(db, { companyId: wake.companyId, issueId: issueKeyId,
          agentId: wake.agentId, commentIds: commentIds.filter(isUuidLike) });
        if (delivered.size === 0) continue;
        const remaining = commentIds.filter(commentId => !delivered.has(commentId));
        const now = new Date();
        await db.update(agentWakeupRequests).set(remaining.length === 0
          ? { status: "cancelled", finishedAt: now, updatedAt: now, error: QUEUED_MESSAGES_DELIVERED_REASON }
          : { payload: withQueuedCommentIdsInWakePayload(parseObject(receipt.payload), remaining), updatedAt: now })
          .where(and(eq(agentWakeupRequests.id, receipt.id), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      }
      const [current] = usePrepared
        ? await deferredCurrentWakePayloadStatement(db).execute({ id: wake.id })
        : await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, wake.id),
            eq(agentWakeupRequests.status, "deferred_issue_execution")));
      if (!current) continue;
      wake.payload = current.payload;
      if (await stillHeldByRecovery(db, wake, issueKeyId)) continue;
      const context = parseObject(parseObject(wake.payload)[DEFERRED_WAKE_CONTEXT_KEY]);
      const { executionWait: _wait, [DEFERRED_WAKE_CONTEXT_KEY]: _context, ...payload } = parseObject(wake.payload);
      await enqueueWakeup(wake.agentId, {
        source: wake.source as WakeupOptions["source"], triggerDetail: wake.triggerDetail as WakeupOptions["triggerDetail"],
        reason: wake.reason ?? undefined, payload, contextSnapshot: context,
        requestedByActorType: wake.requestedByActorType as WakeupOptions["requestedByActorType"],
        requestedByActorId: wake.requestedByActorId ?? undefined,
        ...(payload.mutation === "annotation_reaction" ? { allowRunCoalescing: false } : {}),
      }, wake.id, wake.payload?.interactionOrigin).catch(err => {
        if (err instanceof PersistedExecutionWaitRefusal) return;
        scope.onError?.(err);
        logger.warn({ err, requestId: wake.id }, "a message saved during a pause could not resume");
      });
    }

    // Existing durable work also repairs the one waiting-agent notice after
    // restart. Actor selection and run admission below remain unchanged.
    const parkedAgentTasks = usePrepared
      ? await parkedAgentTasksStatements(db, scopeNoCutoffShape).execute(scopeParams)
      : await parkedAgentTasksQuery(db, scope);
    for (const task of parkedAgentTasks) {
      await upsertParkedAgentMessageNotice(db, task).catch(err => {
        scope.onError?.(err);
        logger.warn({ err, ...task }, "waiting-agent notice could not be refreshed");
      });
    }

    // Resolution (including direct SQL settlement) releases saved input through
    // normal admission, not the cancelled source run's deliberately inert drain.
    const resolvedWaits = usePrepared
      ? await resolvedHoldHintsStatements(db, scopeShape).execute(scopeParams)
      : await resolvedHoldHintsQuery(db, scope, cutoff);
    const resolvedPersonQueues = new Set<string>();
    for (const { wake: hinted, action } of resolvedWaits) {
      const issueId = action.sourceIssueId;
      const key = `${hinted.companyId}:${issueId}:${hinted.agentId}`;
      if (resolvedPersonQueues.has(key)) continue;
      // Fork: a message that was written after a Stop and refused once waits in silence while the stopped run is ending. When nothing
      // of that goes on any more, it is tried once again here, and its person is told. Any other message with such a wait is left alone.
      const waitReason = readNonEmptyString(parseObject(hinted.payload?.executionWait).reason) ?? "execution_recovery";
      const inSilence = WAITS_FOR_ITS_END.includes(waitReason) && !(action.outcome === "false_positive"
        && ["execution_settling", "remote_cleanup"].includes(waitReason));
      if (inSilence && (stoppedRunStillEnds(action) || Date.now() < hinted.requestedAt.getTime() + PUT_AWAY_MS)) continue;
      const pick = await resolvedHoldPersonPick(hinted, action);
      const [task] = await db.select({ status: issues.status }).from(issues)
        .where(and(eq(issues.companyId, hinted.companyId), eq(issues.id, issueId)));
      // Fork: behind a save, a hint for a later message can find an earlier act, or a task that the saved result has closed. Admission starts
      // neither. The drains below know both, and pass over what is named here.
      if (pick && (isSavedAct(pick.wake) || task?.status === "done") && NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.some(cause => cause === action.cause)) continue;
      if (inSilence && (!pick?.followsStop || pick.wake.id !== hinted.id)) continue;
      resolvedPersonQueues.add(key);
      if (!pick) continue;
      const { wake, predatesStop, followsStop, runnerRun, messageAt } = pick;
      if (action.outcome === "cancelled" && parseObject(wake.payload?.executionWait).reason === CRASH_START_WAIT
        && !await mayStartAfterStoppedStart(db, { companyId: hinted.companyId, issueId, runId: action.evidence.runId }, wake)) continue;
      try {
        // Fork: a person's later Blocked holds a message whose wait names no hold. Nothing else would ask, and the page says so.
        const wait = parseObject(wake.payload?.executionWait);
        const unconfirmedStop = action.outcome === "false_positive" && action.cause === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED;
        // So does one behind somebody else's Stop of a turn that never ended, also when its wait names the hold: the person decided after that Stop.
        const endedRunId = action.evidence.runId ?? action.evidence.sourceRunId;
        // Behind such a turn the query finds a message whose wait names no hold, and the person's decision is then written into it with that name. An
        // earlier message can have been picked in place of the one that was found: that it names no hold says nothing.
        // A decision that was written into a wait which named its hold holds the message itself: the hold is over, and its name says nothing more.
        const named = typeof wait.recoveryActionId === "string" && wait.reason !== PERSON_BLOCK_WAIT.reason;
        const decided = typeof wait.recoveryActionId === "string" && !named;
        const foundBehindIt = decided || typeof wait.recoveryActionId !== "string" && hinted.id === wake.id;
        const endlessTurn = action.outcome === "blocked" && (foundBehindIt
          || typeof endedRunId === "string" && isUuidLike(endedRunId) && await stoppedTurnNeverEnded(db, { companyId: hinted.companyId, runId: endedRunId }));
        const checkDecision = (unconfirmedStop || endlessTurn || !named);
        if (!predatesStop && checkDecision && (task?.status === "blocked" || task?.status === "backlog")) {
          const decision = await messageWaitForPersonDecision(db, { companyId: hinted.companyId, issueId }, messageAt);
          if (decision) {
            if (wait.message !== decision.message) await writeDeferredExecutionWait(db, { companyId: hinted.companyId, requestId: wake.id },
              { ...decision, ...(endlessTurn ? { recoveryActionId: action.id } : {}) });
            continue;
          }
        }
        // Fork: a message whose wait names a hold is checked again under the task's lock. One that names none is checked in the same way by its guard:
        // whoever took the task over or closed it since has the last word. An unconfirmed Stop left the task open: if it is blocked or in the backlog
        // now, somebody put it there after that, and the message waits, also when its wait names that hold. This pass comes by for as long as that lasts, so it looks here first, without
        // the lock, and asks the queue only when the message could start. A stopped turn that never ended had worked on the task, so a backlog came after that too.
        const startsOn = unconfirmedStop ? ["todo", "in_progress", "in_review"] : named && !endlessTurn ? null
          : ["todo", "in_progress", "in_review", ...(task?.status === "blocked" ? ["blocked"] : [])];
        if (!predatesStop && startsOn && !startsOn.includes(task?.status ?? "")) continue;
        if (!predatesStop) await enqueueWakeup(wake.agentId, {
          source: wake.source as WakeupOptions["source"], triggerDetail: wake.triggerDetail as WakeupOptions["triggerDetail"],
          reason: wake.reason ?? undefined, payload: wake.payload ?? undefined,
          contextSnapshot: parseObject(wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY]),
          requestedByActorType: "user", requestedByActorId: wake.requestedByActorId ?? undefined,
          idempotencyKey: wake.idempotencyKey ?? undefined, allowRunCoalescing: false,
          queuedCommentRequestId: wake.id,
          ...(startsOn ? { issueStateGuard: { assigneeAgentId: wake.agentId, statuses: startsOn } } : {}),
          ...(checkDecision ? { savedMessage: { at: messageAt } } : {}),
        }, wake.id, wake.payload?.interactionOrigin).catch(err => {
          if (!(err instanceof PersistedExecutionWaitRefusal)) throw err;
        });
        // Refusal is a saved head, never permission to launch a later receipt.
        await db.transaction(async tx => {
          const [issue] = await tx.select({ id: issues.id, conversationAgentId: issues.conversationAgentId }).from(issues).where(and(
            eq(issues.companyId, hinted.companyId), eq(issues.id, issueId))).for("update");
          if (!issue) return;
          const [current] = await tx.select().from(issueRecoveryActions).where(and(
            eq(issueRecoveryActions.companyId, hinted.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
            eq(issueRecoveryActions.id, action.id), eq(issueRecoveryActions.status, "resolved"))).for("update");
          if (!current || current.evidence.savedPersonWakeNoticeCommentId) return;
          const blocker = await getExecutionBlocker(tx as unknown as Db, hinted.companyId, issueId);
          if (!blocker) return;
          // A message a Pause saved is sent once its hold clears. While this hold's saved-work
          // recovery may still clear it, the person is not told to press Retry until it settles.
          // Fork: the files can have been saved since the message was refused above. It has not been tried on them yet: the next pass does that.
          if (parseObject(wake.payload?.executionWait).savedAtPauseStop === true && (holdRecoveryInFlight(current) || holdRecoveryInFlight(action))) return;
          // Fork: nor is one who wrote after a Stop, while the stopped run may still be ending.
          // Only a Runner's run has a sandbox and a session to put away after its files are saved. Any other person is told at once.
          if (followsStop && (runnerRun && stoppedRunStillEnds(current) || holdRecoveryInFlight(current) || holdRecoveryInFlight(action))) return;
          const [pending] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
            eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, hinted.companyId),
            eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)));
          // Fork: refused for something else by now, such as a question that is open, it has other words of its own.
          if (!pending || inSilence && !WAITS_FOR_ITS_END.includes(String(parseObject(pending.payload?.executionWait).reason))) return;
          const retryRefused = issue.conversationAgentId && blocker.recoveryActionId === current.id && blocker.runStatus === "cancelled"
            && blocker.canRetry !== true;
          const [notice] = await insertIssueComment(tx, { companyId: hinted.companyId, issueId,
            body: "Couldn't answer your message because execution recovery is still holding this task. Your message is saved"
              + (retryRefused ? "." : blocker.canRetry && blocker.workspaceRepairRequired && blocker.runStatus === "cancelled"
                ? `. ${blocker.nextAction}` : "; press Retry to continue."),
            presentation: systemNoticePresentation({ tone: "warning", title: "Couldn't answer your message" }) });
          await tx.update(issueRecoveryActions).set({ evidence: {
            ...current.evidence, savedPersonWakeNoticeCommentId: notice!.id,
          } }).where(and(eq(issueRecoveryActions.companyId, hinted.companyId), eq(issueRecoveryActions.id, current.id)));
        });
      } catch (err) {
        scope.onError?.(err);
        logger.warn({ err, requestId: wake.id }, "saved person message could not resume after recovery resolution");
      }
    }

    // Fork: a person can close or park the task after an act that waited for a save. Then nothing below starts it, and the task says so.
    await settleKeptActs(db, scope, cutoff).catch(err => {
      scope.onError?.(err);
      logger.warn({ failure: err instanceof Error ? err.name : "unknown" }, "an act that the task's state keeps back could not be settled");
    });

    // A hold that settles (resolved or cancelled) releases, once, the other saved wakes that waited behind it:
    // another agent's comment (its wait names the hold) and the task owner's own failed-turn retry (deferred behind
    // the run whose release then opened the hold). The stranded-queue drain never took them: the held run's
    // finalization did not commit. The settled hold's run is released again through the drain's own rules. On a
    // done or cancelled task the drain's rule applies directly: the wake no longer applies and is closed out,
    // recorded and not run.
    const settledWakes = usePrepared
      ? await settledHoldWakesStatements(db, scopeShape).execute(scopeParams)
      : await settledHoldWakesQuery(db, scope, cutoff);
    await releaseSettledHoldWakes(scope, cutoff, resolvedPersonQueues, settledWakes);

    // A server restart or a message/cleanup race can leave a deferred wake
    // after its owner has released the issue lock. Revisit it through the same
    // release admission, so recovery holds and operator Stops still apply.
    const orphanedChatWakes: Array<{ id: string; companyId: string; issueId: string | null }> = scopedProbe && !scopedProbe.idempotencyKey?.startsWith("chat-inbound:")
      ? []
      : usePrepared
        ? await deferredOrphanedChatWakesStatements(db, scopeNoCutoffShape).execute({
            ...(scope.companyId ? { companyId: scope.companyId } : {}),
            ...(scope.requestId ? { requestId: scope.requestId } : {}),
          })
        : await db.select({
            id: agentWakeupRequests.id,
            companyId: agentWakeupRequests.companyId,
            issueId: sql<string | null>`${agentWakeupRequests.payload}->>'issueId'`,
          }).from(agentWakeupRequests)
            .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
              scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
              sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
              sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
              sql`EXISTS (SELECT 1 FROM chat_actions chat_wake_source WHERE chat_wake_source.company_id = ${agentWakeupRequests.companyId}
                AND chat_wake_source.id = ${agentWakeupRequests.id} AND chat_wake_source.kind = 'inbound_wakeup')`,
              sql`NOT EXISTS (SELECT 1 FROM issues chat_wake_issue WHERE chat_wake_issue.company_id = ${agentWakeupRequests.companyId}
                AND chat_wake_issue.id = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL})`))
            .limit(50);
    for (const wake of orphanedChatWakes) {
      await recordDeferredChatWakeDecline(db, { companyId: wake.companyId, issueId: String(wake.issueId),
        requestId: wake.id }, { settle: "task_missing" }).then(recorded => {
        if (recorded) logger.warn({ requestId: wake.id, reason: recorded.reason, outcome: recorded.outcome, attempts: recorded.attempts },
          "saved chat source could not resume after recovery");
      }).catch(err => {
        scope.onError?.(err);
        logger.warn({ err, requestId: wake.id }, "saved chat source could not record its resume outcome");
      });
    }
    const strandedQueues: Array<{ wake: typeof agentWakeupRequests.$inferSelect }> = scopedProbe && scopedProbe.hasQueuedCommentInterrupt
      ? []
      : usePrepared
        ? await deferredStrandedQueuesStatements(db, scopeShape).execute(scopeParams)
        : await db.select({ wake: agentWakeupRequests })
            .from(agentWakeupRequests)
            .innerJoin(issues, and(eq(issues.companyId, agentWakeupRequests.companyId),
              sql`${issues.id} = ${WAKEUP_PAYLOAD_ISSUE_UUID_SQL}`,
              or(eq(issues.assigneeAgentId, agentWakeupRequests.agentId),
                sql`${agentWakeupRequests.payload} #>> '{_paperclipWakeContext,wakeReason}' = 'issue_comment_mentioned'`)))
            .innerJoin(companies, and(eq(companies.id, issues.companyId), eq(companies.status, "active")))
            .where(and(scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
              scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
              sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, wakeOfNoUnknownAnswer,
              isNull(issues.executionRunId),
              sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
              or(and(
                sql`jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'`,
                sql`${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb`,
              ), sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
              sql`${agentWakeupRequests.payload}->>'mutation' = 'annotation_reaction'`,
              dependencyResolvedWakePayloadSql, assignmentWakePayloadSql, savedActSql, systemWaitSql),
              sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
              scope.requestId ? undefined : sql`coalesce((${agentWakeupRequests.payload} #>> ${`{${DEFERRED_CHAT_WAKE_RETRY_KEY},nextAttemptAt}`})::timestamptz <= now(), true)`,
              noActiveRunOnDeferredTask(scope.companyId),
              cutoff ? gte(agentWakeupRequests.requestedAt, cutoff) : undefined))
            .orderBy(asc(agentWakeupRequests.updatedAt), asc(agentWakeupRequests.id)).limit(50);
    const releasedNativeSources = new Set<string>();
    for (const { wake } of strandedQueues) {
      if (!wake.idempotencyKey?.startsWith("chat-inbound:") &&
          resolvedPersonQueues.has(`${wake.companyId}:${String(wake.payload?.issueId)}:${wake.agentId}`)) continue;
      // A wake that gave held messages back after their card was cancelled or withdrawn keeps the card's close when the person discards its last
      // message: it owns that close, which is no answer the response reader names.
      const ownerWake = parseObject(wake.payload?.executionWait).personAct === true || (wake.requestedByActorType === "system" && [CHAT_COMPLETION_WAKE_REASON, "issue_monitor_due"]
        .includes(String(parseObject(wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY]).wakeReason)))
        || isDependencyResolvedWakePayload(wake.payload) || isAssignmentWakePayload(wake.payload)
        || wake.payload?.mutation === "annotation_reaction" || returnedWakeCardClose(wake.payload) !== null;
      if (!ownerWake && !queuedCommentIdsFromWakePayload(wake.payload).length &&
          !await readQueuedInteractionResponse(db, wake.companyId, String(wake.payload?.issueId), wake.payload)) continue;
      const issueIdStr = String(wake.payload?.issueId);
      const [latest] = usePrepared
        ? await deferredLatestIssueRunStatement(db).execute({ companyId: wake.companyId, issueId: issueIdStr })
        : await deferredLatestIssueRunQuery(db, wake.companyId, issueIdStr);
      if (!wake.idempotencyKey?.startsWith("chat-inbound:")) {
        const touchNow = new Date();
        if (usePrepared) {
          await touchDeferredWakeupStatement(db).execute({ id: wake.id, now: touchNow });
        } else {
          await db.update(agentWakeupRequests).set({ updatedAt: touchNow }).where(and(
            eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
          ));
        }
      }
      if (!latest || !latest.finishedAt || !isHeartbeatRunTerminalStatus(latest.status)) continue;
      if (latest.runtimeMode !== "legacy" && latest.runtimeMode !== "native") continue;
      // Fork: a chat's turn has ended, and its reply is being written down. Its own end releases what waits, once it is known what that reply answers.
      const replyDue = latest.runtimeMode === "native" && !wake.idempotencyKey?.startsWith("chat-inbound:") ? await chatReplyDueUntil(db, latest) : null;
      if (replyDue) { scope.onDeferredDeadline?.(replyDue); continue; }
      if (wake.idempotencyKey?.startsWith("chat-inbound:")) {
        const chatScope = { companyId: wake.companyId, issueId: issueIdStr, requestId: wake.id };
        await resumeDeferredChatWake(db, { ...chatScope, agentId: wake.agentId, recoverySweep: true })
          .then(decline => decline ?? null, err => err instanceof PersistedExecutionWaitRefusal ? null : deferredChatWakeDeclineForError(err))
          .then(async decline => {
            if (!decline) {
              if (wake.payload?.[DEFERRED_CHAT_WAKE_RETRY_KEY]) await clearDeferredChatWakeRetry(db, chatScope);
              return;
            }
            const recorded = await recordDeferredChatWakeDecline(db, chatScope, decline);
            if (!recorded) return;
            logger.warn({ requestId: wake.id, reason: recorded.reason, outcome: recorded.outcome, attempts: recorded.attempts,
              silent: "silent" in recorded ? recorded.silent : undefined }, "saved chat source could not resume after recovery");
            if (recorded.outcome === "retry") scope.onDeferredDeadline?.(recorded.nextAttemptAt);
          }).catch(err => {
            scope.onError?.(err);
            logger.warn({ err, requestId: wake.id }, "saved chat source could not record its resume outcome");
          });
        continue;
      }
      // Fork: a parked answer can outlive the result it waited for.
      if (wake.payload?.mutation === "interaction" && await (await import("../superseded-preserved-result.fork.js"))
        .resumeEarlierSavedAnswer(db, issueIdStr, wake, enqueueWakeup)) continue;
      // Fork: messages that a question held and gave back go out like a message of the person, also past the recovery of a fallen turn. Without this
      // they waited for a Retry, and every later message behind them.
      if (latest.runtimeMode === "native" && typeof wake.payload?.restoredFromCard === "string" && wake.requestedByActorType === "user"
          && parseObject(wake.payload.executionWait).reason !== "message_predates_stop" && await getExecutionBlocker(db, wake.companyId, issueIdStr)) {
        await resumeSavedPersonWake(wake).catch(err => {
          if (err instanceof PersistedExecutionWaitRefusal) return;
          scope.onError?.(err);
          logger.warn({ err, requestId: wake.id }, "messages given back by a closed question could not resume");
        });
        continue;
      }
      const releaseSource = `${latest.companyId}:${issueIdStr}:${latest.id}:${latest.sourceVersion}`;
      if (noted.some(run => run.id === latest.id)) continue;
      if (latest.runtimeMode === "native" && releasedNativeSources.has(releaseSource)) continue;
      if (latest.runtimeMode === "legacy") {
        const cancelledAdmission = latest.status === "cancelled" && !latest.startedAt &&
          latest.errorCode === "execution_reconciliation_required";
        if ((latest.status !== "cancelled" || cancelledAdmission) && await getExecutionBlocker(db, wake.companyId, issueIdStr)) {
          await resumeSavedLegacyComments(wake.companyId, wake.id).catch(err => {
            scope.onError?.(err);
            logger.warn({ err, queueId: wake.id }, "failed to deliver saved legacy comment after recovery stopped");
          });
        }
      }
      await releaseIssueExecutionAndPromote(latest, { suppressImmediateRecovery: true, resumeStrandedQueue: true,
        strandedCommentRequestId: latest.runtimeMode === "legacy" && latest.status === "cancelled" &&
          wake.requestedByActorType === "user" && wake.payload?.mutation === "comment" ? wake.id : undefined,
      }).then(() => {
        if (latest.runtimeMode === "native") releasedNativeSources.add(releaseSource);
      }).catch(err => {
        scope.onError?.(err);
        logger.warn({ err, queueId: wake.id }, "failed to promote stranded comments");
      });
    }

    // The cancellation marker is durable intent. Retry while its exact queue
    // is still deferred, including after a failed cleanup promotion or restart.
    // Normal admission still checks process ownership, leases, pauses, and scope.
    const interruptedQueues: Array<{ id: string; companyId: string }> = usePrepared
      ? await deferredInterruptedQueuesStatements(db, scopeShape).execute(scopeParams)
      : await db
          .select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId })
          .from(agentWakeupRequests)
          .innerJoin(heartbeatRuns, and(
            sql`${heartbeatRuns.resultJson}->>'queuedCommentInterruptQueueId' = ${agentWakeupRequests.id}::text`,
            eq(heartbeatRuns.companyId, agentWakeupRequests.companyId),
            eq(heartbeatRuns.agentId, agentWakeupRequests.agentId),
          ))
          .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
          .where(and(
            scope.companyId ? eq(agentWakeupRequests.companyId, scope.companyId) : undefined,
            scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
            sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
            sql`${heartbeatRuns.status} = 'cancelled'`,
            sql`${heartbeatRuns.runtimeMode} = 'legacy'`,
            eq(companies.status, "active"),
            cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined,
          ));
    for (const run of interruptedQueues) {
      await releaseIssueExecutionAndPromote(run, { suppressImmediateRecovery: true }).catch((err) => {
        scope.onError?.(err);
        logger.error({ err, runId: run.id }, "failed to retry interrupted comment queue");
      });
    }

  }

  /** Sends one saved request of a person through normal admission, with its own context. */
  function resumeSavedPersonWake(wake: typeof agentWakeupRequests.$inferSelect) {
    return enqueueWakeup(wake.agentId, {
      source: wake.source as WakeupOptions["source"], triggerDetail: wake.triggerDetail as WakeupOptions["triggerDetail"],
      reason: wake.reason ?? undefined, payload: wake.payload ?? undefined, contextSnapshot: parseObject(wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY]),
      requestedByActorType: "user", requestedByActorId: wake.requestedByActorId ?? undefined,
      allowRunCoalescing: false, idempotencyKey: wake.idempotencyKey ?? undefined,
    }, wake.id, wake.payload?.interactionOrigin);
  }

  /** The resolved-hold resumer's choice for one hint, or null when it sends nothing: the owner's oldest saved person
   * request on the task with undelivered input, and whether it is older than a person's Stop of the hint hold's run. */
  async function resolvedHoldPersonPick(hinted: typeof agentWakeupRequests.$inferSelect, action: typeof issueRecoveryActions.$inferSelect) {
    const issueId = action.sourceIssueId;
    // An agent that cannot be invoked (paused again, for example) refuses every admission here,
    // and each refusal rewrote the receipt's wait. Its saved messages wait for the Resume, which
    // the pause-lifted pass owns; no Retry notice is posted while it is paused.
    const [owner] = await db.select({ status: agents.status }).from(agents)
      .where(and(eq(agents.companyId, hinted.companyId), eq(agents.id, hinted.agentId)));
    if (!owner || ["paused", "terminated", "pending_approval"].includes(owner.status)) return null;
    // A later request hint is not permission to overtake an earlier person.
    // A Stop-held answer is not itself a request to resume after recovery.
    const waiting = await db.select().from(agentWakeupRequests).where(and(wakeOfNoUnknownAnswer,
      notStopHeldAnswer,
      eq(agentWakeupRequests.companyId, hinted.companyId), eq(agentWakeupRequests.agentId, hinted.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
      .orderBy(...wakeDispatchOrder);
    // Fork: nor does an act that the task's state keeps back hold up what was written after it.
    const [task] = waiting.some(isSavedAct) ? await db.select().from(issues).where(and(eq(issues.companyId, hinted.companyId), eq(issues.id, issueId))) : [];
    const saved: typeof waiting = [];
    for (const receipt of waiting) if (!task || !(await actDuringSave(db, task, receipt))?.keptBy) saved.push(receipt);
    const undelivered = new Set(await undeliveredLegacyUserCommentIds(db, hinted.companyId, issueId,
      hinted.agentId, saved.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))));
    const owed = saved.filter(receipt => !queuedCommentIdsFromWakePayload(receipt.payload).length ||
      queuedCommentIdsFromWakePayload(receipt.payload).some(id => undelivered.has(id)));
    // Once a false-positive hold disappears, admission no longer sees its
    // source. Retain that source's Stop boundary; old input cannot undo Stop.
    const [source] = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, hinted.companyId),
      sql`${heartbeatRuns.id}::text = ${String(action.evidence.runId ?? action.evidence.sourceRunId ?? "")}`,
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    // Fork: a message whose wait names no hold has no admission that compares it with a Stop during the end of the run. One from before that
    // Stop is not sent by itself, and doesn't keep back what the person wrote after it.
    const pressedAt = source ? personStopPressedAt(source) : null; // Anybody's. What holds a message back is its own author's, below.
    // What was said before the Stop counts, not when its request was saved: the newest message that is still owed.
    const saidAt = new Map(!undelivered.size ? [] : (await db.select({ id: issueComments.id, at: issueComments.createdAt }).from(issueComments)
      .where(and(eq(issueComments.companyId, hinted.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, [...undelivered])))).map(comment => [comment.id, comment.at.getTime()]));
    const askedAt = (receipt: (typeof saved)[number]) => {
      const times = queuedCommentIdsFromWakePayload(receipt.payload).flatMap(id => saidAt.get(id) ?? []);
      return times.length ? Math.max(...times) : receipt.requestedAt.getTime();
    };
    // Fork: once the stopped run's files are given up, the task goes on with the first message written after the Stop. What came before the Stop, or
    // was only saved after it, does not keep that one back.
    const stopAt = source && recordedUserStop(source) && userStopBoundaryAt(source);
    const written = stopAt && action.evidence.retainedSourceFallback && undelivered.size ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, hinted.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, [...undelivered].filter(isUuidLike)),
      eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId), sql`${issueComments.createdAt} > ${stopAt.toISOString()}::timestamptz`)) : [];
    const later = written.length ? saved.find(receipt => !receipt.idempotencyKey?.startsWith("chat-inbound:")
      && queuedCommentIdsFromWakePayload(receipt.payload).some(id => written.some(comment => comment.id === id))) : undefined;
    if (later) return { wake: later, messageAt: new Date(askedAt(later)), predatesStop: false, followsStop: true, runnerRun: source?.runtimeMode === "native" };
    const beforePress = (receipt: (typeof saved)[number]) => {
      const own = source ? personStopPressedAt(source, receipt.requestedByActorId) : null;
      return own !== null && !(askedAt(receipt) > own)
        && !receipt.idempotencyKey?.startsWith("chat-inbound:") && receipt.payload?.queuedCommentInterrupt == null
        && (typeof parseObject(receipt.payload?.executionWait).recoveryActionId !== "string" || parseObject(receipt.payload?.executionWait).reason === CRASH_START_WAIT);
    };
    let wake: (typeof saved)[number] | undefined;
    // A receipt with words of several people stays as a whole when those of the one who pressed Stop stand in it.
    for (const receipt of owed) if (!beforePress(receipt) && !(pressedAt !== null && await stoppersWordsAmong(db, { id: source!.id, companyId: hinted.companyId },
      issueId, receipt.requestedByActorId, queuedCommentIdsFromWakePayload(receipt.payload)))) { wake = receipt; break; }
    if (!wake) return owed[0] ? { wake: owed[0], predatesStop: true, messageAt: new Date(askedAt(owed[0])) } : null;
    if (wake.idempotencyKey?.startsWith("chat-inbound:")) return null;
    // Fork: the author's own press counts, and somebody else's Stop doesn't hold it back.
    const stop = source && recordedUserStop(source), own = source ? personStopPressedAt(source, wake.requestedByActorId) : null;
    const stoppedAt = stop && (own !== null && Number.isFinite(own) ? new Date(own)
      : stop.initiator.id && stop.initiator.id !== wake.requestedByActorId ? null : userStopBoundaryAt(source));
    const messageAt = new Date(askedAt(wake));
    const saidBefore = Boolean(stopAt && action.evidence.retainedSourceFallback && queuedCommentIdsFromWakePayload(wake.payload).length);
    if (!stoppedAt || (messageAt > stoppedAt && !saidBefore)) return { wake, messageAt, predatesStop: false, followsStop: Boolean(stop), runnerRun: source?.runtimeMode === "native" };
    // A Retry can be newer than the source Stop. This is only a hint;
    // admission verifies the same evidence again under the task lock.
    const retry = await returnedPersonRetry(db, issueId, wake);
    return { wake, messageAt, predatesStop: !retry || new Date(retry.explicitRetryAt) <= stoppedAt, followsStop: false };
  }

  async function releaseSettledHoldWakes(scope: DeferredReceiptRecoveryOptions, cutoff: Date | null,
    personQueues: ReadonlySet<string>, rows: Awaited<ReturnType<typeof settledHoldWakesQuery>>) {
    const seen = new Set<string>(), released = new Set<string>();
    for (const { wake, issue, holdId, holdRunId } of rows) {
      // A wake may match more than one settled hold: an open task needs one that names its run.
      if (seen.has(wake.id) || (issue.status !== "done" && issue.status !== "cancelled" && (!holdRunId || !isUuidLike(holdRunId)))) continue;
      seen.add(wake.id);
      const key = `${wake.companyId}:${issue.id}:${wake.agentId}`;
      try {
        // The settled hold's run releases the task's queue once, through the release drain's own rules: order,
        // adoption, Stop boundaries, blockers (including recovery that has not really settled yet), a later run
        // owning the next turn, and on a done or cancelled task the drain's own reopen-or-close rule.
        // It starts a run only where ordinary admission would: while the owner's on-demand wakes are off (turned off
        // after the wake was saved), nothing starts, and the wake stays saved until they are on again.
        const [owner] = holdRunId && isUuidLike(holdRunId) && wake.agentId && !released.has(key) && !personQueues.has(key)
          ? await db.select({ runtimeConfig: agents.runtimeConfig }).from(agents)
            .where(and(eq(agents.companyId, wake.companyId), eq(agents.id, wake.agentId))) : [];
        if (holdRunId && owner && isHeartbeatWakeOnDemandEnabled(owner)) {
          released.add(key);
          // A person's earlier request that a resumer still takes goes first, through ordinary admission; the release waits.
          // Never on a done or cancelled task: there the drain and the close-out decide.
          if (issue.status !== "done" && issue.status !== "cancelled"
            && await admitPassedOverPersonRequests(wake.companyId, issue.id, wake.agentId!, holdRunId, cutoff)) continue;
          // Each pass visits the least recently tried saved wake first, as the stranded-queue drain does.
          await db.update(agentWakeupRequests).set({ updatedAt: new Date() }).where(and(eq(agentWakeupRequests.id, wake.id),
            eq(agentWakeupRequests.status, "deferred_issue_execution")));
          await releaseIssueExecutionAndPromote({ id: holdRunId, companyId: wake.companyId },
            { suppressImmediateRecovery: true, resumeStrandedQueue: true, settledRecoveryHoldId: holdId });
        }
        // A wake on a done or cancelled task that the drain left (a person's Stop of that run, a pending cleanup, a hold
        // that names no run) is closed out once recovery has really settled, but only when the drain's own rule could
        // never run it: anything it may still deliver waits for it.
        if ((issue.status === "done" || issue.status === "cancelled") && await closeOutSettledHoldWake(wake, issue.id, holdId))
          await upsertParkedAgentMessageNotice(db, { companyId: wake.companyId, issueId: issue.id });
      } catch (err) {
        scope.onError?.(err);
        logger.warn({ err, requestId: wake.id }, "a saved wake could not be released after its hold settled");
      }
    }
  }

  /**
   * The release passes over the owner's saved person requests that wait as "owner changed" (the hold of another agent's
   * run refused them). One that a resumer still takes is a barrier, not passed over: a request saved by a Pause (the
   * pause-lifted pass sends it), and the request the resolved-hold resumer would send now (its own hint, pick and Stop
   * boundary, shared). Before the release, those are sent through ordinary admission, in order, exactly as their resumer
   * sends them; one older than a person's Stop of the releasing hold's run is not either. Only on an open task of the same owner: admission re-checks the task's
   * status and owner under the task lock, so a task closed meanwhile starts nothing. Returns whether one was admitted: it
   * goes first, and the release waits behind it. A refusal leaves the request saved, and the release passes over it.
   */
  async function admitPassedOverPersonRequests(companyId: string, issueId: string, agentId: string, holdRunId: string,
    cutoff: Date | null) {
    const people = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
      .orderBy(...wakeDispatchOrder);
    const passedOver = (wake: (typeof people)[number]) => parseObject(wake.payload?.executionWait).reason === "source_unavailable"
      && !wake.idempotencyKey?.startsWith("chat-inbound:") && wake.reason !== "task_retry" && wake.payload?.queuedCommentInterrupt == null;
    if (!people.some(passedOver)) return false;
    const undelivered = new Set(await undeliveredLegacyUserCommentIds(db, companyId, issueId, agentId,
      people.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))));
    const owed = (wake: (typeof people)[number]) => !queuedCommentIdsFromWakePayload(wake.payload).length
      || queuedCommentIdsFromWakePayload(wake.payload).some(id => undelivered.has(id));
    // Exactly the resolved-hold resumer's choice: its first hint for this owner and task, its pick, its Stop boundary.
    const [hint] = await resolvedHoldHintsQuery(db, { companyId, issueId, agentId }, cutoff);
    const pick = hint ? await resolvedHoldPersonPick(hint.wake, hint.action) : null;
    const resumerPick = pick && !pick.predatesStop ? pick.wake : undefined;
    const pauseOwned = (wake: (typeof people)[number]) => {
      const wait = parseObject(wake.payload?.executionWait);
      return wait.savedAtPauseStop === true && ["pause_lifted", "tree_hold_released", "reconciler_backstop"].includes(String(wait.trigger));
    };
    const barriers = people.filter(wake => passedOver(wake) && owed(wake) && (pauseOwned(wake) || wake.id === resumerPick?.id));
    if (!barriers.length) return false;
    const [task] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!task || task.status === "done" || task.status === "cancelled" || task.assigneeAgentId !== agentId) return false;
    const [source] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.id}::text = ${holdRunId}`));
    for (const wake of barriers) {
      if (source && recordedUserStop(source) && wake.requestedAt <= userStopBoundaryAt(source)!) continue;
      await enqueueWakeup(wake.agentId, {
        source: wake.source as WakeupOptions["source"], triggerDetail: wake.triggerDetail as WakeupOptions["triggerDetail"],
        reason: wake.reason ?? undefined, payload: wake.payload ?? undefined,
        contextSnapshot: parseObject(wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY]),
        requestedByActorType: "user", requestedByActorId: wake.requestedByActorId ?? undefined,
        idempotencyKey: wake.idempotencyKey ?? undefined, allowRunCoalescing: false,
        queuedCommentRequestId: wake.id,
        issueStateGuard: { statuses: [task.status], assigneeAgentId: agentId },
      }, wake.id, wake.payload?.interactionOrigin).catch(err => {
        if (!(err instanceof PersistedExecutionWaitRefusal)) throw err;
      });
      const [after] = await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
        .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
      if (!after || after.status !== "deferred_issue_execution" || after.runId) return true;
    }
    return false;
  }

  /** Under the task lock: the task is still done or cancelled and the wake agent's, the exact receipt still waits,
   * its hold is still settled, no hold is open and nothing (such as a copy-back still in progress) blocks execution, and
   * the wake carries no person's message (a person's message is never closed out here: its own path owns it).
   * On a done task the drain may still deliver a wake: a comment may reopen the task or be read after completion,
   * a comment may reopen it explicitly, and an onboarding task's completed hand-over reports its result. Those
   * depend on the run that finished, so they wait for the drain's own decision; only a wake with none of them is
   * closed out. On a cancelled task the drain closes out every such wake itself. */
  async function closeOutSettledHoldWake(wake: typeof agentWakeupRequests.$inferSelect, issueId: string, holdId: string) {
    return db.transaction(async tx => {
      const [task] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, originKind: issues.originKind })
        .from(issues).where(and(eq(issues.companyId, wake.companyId), eq(issues.id, issueId))).for("update");
      if (!task || !["done", "cancelled"].includes(task.status) || task.assigneeAgentId !== wake.agentId) return false;
      const [receipt] = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, wake.companyId),
        eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId))).for("update");
      if (!receipt || receipt.requestedByActorType === "user") return false;
      if (task.status === "done") {
        const context = parseObject(receipt.payload?.[DEFERRED_WAKE_CONTEXT_KEY]);
        if (queuedCommentIdsFromWakePayload(receipt.payload).length || task.originKind === "onboarding_first_task"
          || [receipt.reason, context.wakeReason].includes("issue_reopened_via_comment")) return false;
      }
      const holds = await tx.select({ id: issueRecoveryActions.id, status: issueRecoveryActions.status }).from(issueRecoveryActions)
        .where(and(eq(issueRecoveryActions.companyId, wake.companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
      if (!holds.some(hold => hold.id === holdId && ["resolved", "cancelled"].includes(hold.status))
        || holds.some(hold => ["active", "escalated"].includes(hold.status))) return false;
      if (await getExecutionBlocker(tx as unknown as Db, wake.companyId, issueId)) return false;
      const commentIds = queuedCommentIdsFromWakePayload(receipt.payload).filter(isUuidLike);
      const [personMessage] = commentIds.length ? await tx.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, wake.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, commentIds),
        isNull(issueComments.deletedAt), isNotNull(issueComments.authorUserId), isNull(issueComments.createdByRunId),
        isNull(issueComments.authorAgentId), isNull(issueComments.derivedAuthorAgentId),
        sql`coalesce(${issueComments.authorType}, 'user') = 'user'`)).limit(1) : [];
      if (personMessage) return false;
      const now = new Date();
      const closed = await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, updatedAt: now,
        error: TERMINAL_TASK_DEFERRED_WAKE_REASON }).where(and(eq(agentWakeupRequests.companyId, wake.companyId),
        eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId))).returning({ id: agentWakeupRequests.id });
      return closed.length > 0;
    });
  }

  async function resumeQueuedRuns() {
    if (isRunAdmissionClosed()) return;
    await resumeDeferredExecutionReceipts();
    await resumeQueuedRunsAfterDrain();
  }

  // Release admission promptly without first scanning unrelated recovery work.
  // Every run still passes the ordinary per-agent claim and dispatch gates.
  async function resumeQueuedRunsAfterDrain(scope?: RunDispatchScope) {
    const refreshing = refreshRunAdmission();
    if (refreshing) await refreshing;
    if (isRunAdmissionClosed() || (await getSchedulingSuppression()).suppressed) return;
    if (runSlotShare() !== null) return scope?.agentId ? askForRunSlot(scope.agentId, true, true)
      : lookAtRunSlots({ agentIds: new Set(), all: true, attachSetupRequest: true, retryRefused: true });
    const limit = serverRunLimit();
    const cutoff = await getWorktreeExecutionCutoff();
    // Under a run limit, reserved runs first (a member's own agent's, a person's own chat's: reservedRunSql), then
    // the oldest. Without one, every run starts as it comes, as before.
    const limited = limit !== null || localDispatch?.capped === true;
    const inLine = limited && runsWaitInLine(); // Fork
    // Fork: reserved places (reservedPlaceFreeSql) pass only the server's limit, so without one nobody reads them.
    const placeFree = () => limit === null ? sql<boolean>`false` : reservedPlaceFreeSql();
    const query = db
      .select({ agentId: heartbeatRuns.agentId, reserved: limited ? reservedRunSql() : sql<boolean>`false`,
        placeFree: placeFree(), companyId: heartbeatRuns.companyId, // Fork: for agentsInLine.
        contextSnapshot: inLine ? sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId',
          'wakeReason', ${heartbeatRuns.contextSnapshot}->'wakeReason', 'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds',
          'wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId', 'commentId', ${heartbeatRuns.contextSnapshot}->'commentId')`
          : sql<Record<string, unknown>>`'{}'::jsonb`,
        id: heartbeatRuns.id, issueId: limited ? sql<string | null>`${heartbeatRuns.contextSnapshot}->>'issueId'` : sql<null>`null`,
        beforeLine: inLine ? sql<boolean>`(${heartbeatRuns.retryOfRunId} is not null or ${heartbeatRuns.continuationAttempt} > 0
          or exists (select 1 from ${issues} where ${issues.id} = ${heartbeatRuns.issueId} and ${issues.companyId} = ${heartbeatRuns.companyId}
            and ${issues.priority} = 'critical'))` : sql<boolean>`false`,
        critical: inLine ? sql<boolean>`exists (select 1 from ${issues} where ${issues.id} = ${heartbeatRuns.issueId} and ${issues.companyId} = ${heartbeatRuns.companyId}
          and ${issues.priority} = 'critical')` : sql<boolean>`false`, asked: inLine ? askedInTask() : sql<boolean>`false` })
      .from(heartbeatRuns)
      .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
      .where(
        and(
          sql`${heartbeatRuns.status} = 'queued'`,
          // The uncorrelated capacity check runs once for the drain, not once per
          // candidate. Admission still takes a fresh snapshot after the server lock.
          limit === null ? undefined : or(serverRunHasRoomSql(limit), reservedRunSql(), placeFree()),
          scope ? eq(heartbeatRuns.companyId, scope.companyId) : undefined,
          localDispatch && scope?.agentId ? eq(heartbeatRuns.agentId, scope.agentId) : undefined,
          localDispatch && scope?.runId ? eq(heartbeatRuns.id, scope.runId) : undefined,
          eq(companies.status, "active"),
          cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined,
        ),
      )
      .$dynamic();
    const queuedRuns = await (limited ? query.orderBy(inLine ? ageInLineSql() : heartbeatRuns.createdAt, heartbeatRuns.id) : query);

    // The reserved runs first, and only those: an agent's other runs do not come ahead with its reserved run. Then the
    // other runs, each agent in the order of its oldest such run (Fork: or of its place, agentsInLine). An agent with only reserved
    // runs needs no second pass.
    // Fork: a free reserved place takes one of the agent's runs, not each, so its runs are in the second pass as well.
    // Fork: under a run limit a run behind open blockers does not count there, unless its agent has nothing else: then its oldest run
    // counts, because the claim lets some of them begin, for example a person's message, and new runs of others would pass it for ever.
    const agentsOf = (runs: typeof queuedRuns) => new Set(runs.map(run => run.agentId));
    if (!limited) {
      await mapWithConcurrency([...agentsOf(queuedRuns)], QUEUED_RUN_RESUME_AGENT_CONCURRENCY, agentId =>
        startNextQueuedRunForAgent(agentId, true, true));
      return;
    }
    for (const agentId of agentsOf(queuedRuns.filter(run => run.reserved || run.placeFree))) {
      await startNextQueuedRunForAgent(agentId, true, true, undefined, { reservedOnly: true });
    }
    const others = queuedRuns.filter(run => !run.reserved);
    // Fork: a pass for one agent only was not asked by the line. When the server is full the rest of the line has nothing to ask for.
    const askedByLine = !(localDispatch && scope?.agentId);
    // Fork: before the line come the runs of critical tasks, the runs that carry a broken-off one on, and the runs that a person asked
    // for in the task, if they can start: the oldest first and each alone, whatever its agent's place. A comment starts its run also
    // while the task waits for another one.
    // A person's come first among them, then the critical ones, then what carries a broken-off run on. Together they get every second place at most while somebody waits in the line: there is no end
    // to what may go before it.
    // Without the setting the order is the one from before: an agent whose oldest run waits for another task gives its place to the others.
    const waiting = limited && !inLine ? await runsBehindOpenBlockers(others) : new Set<string>(), canStart = agentsOf(others.filter(run => !waiting.has(run.id)));
    const early = inLine ? others.filter(run => run.beforeLine || run.asked) : [], ready = new Set(await thatCanStart(early));
    // The rows are in age order. Priority can move a different task ahead, even for the same person,
    // but a later message on one task cannot outrank its predecessor. Equal ranks keep their order.
    const lastRank = new Map<string, number>(), orderedAgents = new Set<string>();
    const before = early.filter(run => ready.has(run) || allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS))
      .map(run => {
        let rank = (run.asked ? 0 : 2) + (run.critical ? 0 : 1);
        const issueId = readNonEmptyString(run.contextSnapshot.issueId);
        if (issueId) {
          const key = `${run.companyId}:${issueId}`, earlier = lastRank.get(key);
          if (earlier !== undefined) { orderedAgents.add(run.agentId); rank = Math.max(rank, earlier); }
          lastRank.set(key, rank);
        }
        return { id: run.id, agentId: run.agentId, rank };
      }).sort((a, b) => a.rank - b.rank);
    const exceptRunIds = new Set(before.map(run => run.id)), isEarly = new Set(early);
    // One whose task still waits goes last in the line: the claim closes it, or starts it when that has changed.
    const line: AgentInLine[] = inLine ? await agentsInLine(others.filter(run => !isEarly.has(run) || exceptRunIds.has(run.id)), exceptRunIds) : [...agentsOf(others.filter(run => !waiting.has(run.id) || !canStart.has(run.agentId)))].map(agentId => ({ agentId, running: 0, places: [] }));
    const inTheLine = new Set(line.map(({ agentId }) => agentId));
    if (inLine) for (const agentId of agentsOf(early.filter(run => !exceptRunIds.has(run.id)))) if (!inTheLine.has(agentId)) line.push({ agentId, running: Infinity, places: [] });
    const cannotStart = new Set<string>();
    while (before.length + line.length > 0) {
      // One answer is enough for all the runs of an agent that has no free place: each question reads its whole queue.
      if (before.length > 0 && cannotStart.has(before[0]!.agentId)) { before.shift(); continue; }
      if (inLine && await serverRunAtCapacity(db)) break;
      const run = lineIsNext && line.length > 0 ? undefined : before.shift(), turn = run ? undefined : line.shift()!, agentId = run?.agentId ?? turn!.agentId;
      // The place of the line is not for a run that goes before it, unless its agent has nothing else that can start, and while anybody else waits it is one place.
      // A run or an agent that can't be read or claimed holds nobody behind it up. It is passed over now and keeps its place for the next pass.
      const failed = (err: unknown): Array<typeof heartbeatRuns.$inferSelect> => {
        if (!inLine) throw err;
        logger.error({ ...boundedErrorFields(err), agentId, runId: run?.id }, "an agent in the line of waiting runs was passed over: its start failed");
        return [];
      };
      // On its ordinary turn an agent with only priority work must not sort these requests again by task priority.
      const onlyRunId = run?.id ?? (turn?.onlyEarly && orderedAgents.has(agentId) ? before.find(next => next.agentId === agentId)?.id : undefined);
      const started = await startNextQueuedRunForAgent(agentId, true, true, undefined, { inLine: askedByLine, onlyRunId, cannotStart,
        exceptRunIds: turn && !turn.onlyEarly && before.length > 0 ? exceptRunIds : undefined, onePlace: inLine && before.length + line.length > 0,
        turn: inLine && line.length > 0 ? turn : undefined }).catch(failed);
      // Another server has started a run of it since the line was read. It waits behind those that have less.
      if (turn?.again) { turn.again = false; line.push(turn); line.sort(inTheOrderOfPlaces); continue; }
      if (!inLine || !started.length) continue;
      lineIsNext = Boolean(run);
      for (const { id } of turn ? started : []) { const at = before.findIndex(waits => waits.id === id); if (at >= 0) before.splice(at, 1); }
      // It has one more at work now, and waits behind those that have less.
      const its = turn ?? line.find(waits => waits.agentId === agentId);
      if (its) its.running += started.length;
      if (turn) { turn.places.splice(0, started.length); if (turn.places.length > 0) line.push(turn); }
      line.sort(inTheOrderOfPlaces);
    }
  }

  const inTheOrderOfPlaces = (a: AgentInLine, b: AgentInLine) => a.running === b.running ? (a.places[0] ?? Infinity) - (b.places[0] ?? Infinity) || 0 : a.running - b.running;

  /** Fork: the last place that this process gave went before the line. */
  let lineIsNext = false;

  /**
   * Fork: a person asked for this run and waits for it: by writing in the task, by pressing Retry, or by making the task, until one of
   * its runs is at work or has succeeded. A person is an active member who has an agent of their own (memberWithOwnAgentSql); an
   * account that only sets things up has none. A message from outside (a chat channel, a review request) is not one of them, nor is a
   * task that a person's agent made.
   */
  function askedInTask() {
    const reasons = sql.join([...ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, "task_retry"].map(reason => sql`${reason}`), sql`, `);
    const byPerson = sql`from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${heartbeatRuns.companyId} and ${agentWakeupRequests.requestedByActorType} = 'user'
      and ${memberWithOwnAgentSql(agentWakeupRequests.companyId, agentWakeupRequests.requestedByActorId)}`;
    // The same task, as the index of its runs reads it (heartbeat_runs_attention_resumed_idx).
    const madeByPerson = sql`exists (select 1 from ${issues} where ${issues.id} = ${heartbeatRuns.issueId} and ${issues.companyId} = ${heartbeatRuns.companyId}
        and ${issues.originKind} = 'manual' and ${issues.createdByAgentId} is null and ${memberWithOwnAgentSql(issues.companyId, issues.createdByUserId)})
      and not exists (select 1 from ${heartbeatRuns} as begun where begun.company_id = ${heartbeatRuns.companyId} and begun.status in ('running', 'succeeded')
        and coalesce(begun.issue_id::text, begun.native_issue_id::text, begun.context_snapshot->>'issueId', begun.context_snapshot->>'taskId') = ${heartbeatRuns.issueId}::text)`;
    return sql<boolean>`${madeByPerson} or case when ${heartbeatRuns.contextSnapshot} ->> 'wakeReason' in (${reasons})
      then exists (select 1 ${byPerson} and ${agentWakeupRequests.id} = ${heartbeatRuns.wakeupRequestId})
        or exists (select 1 ${byPerson} and ${agentWakeupRequests.runId} = ${heartbeatRuns.id}) else false end
      or case when ${keptPlaceSql("reason")} in (${reasons})
      then exists (select 1 ${byPerson} and ${agentWakeupRequests.id} = ${keptPlaceSql("wake")}::uuid)
        or exists (select 1 ${byPerson} and ${agentWakeupRequests.runId} = ${keptPlaceSql("first")}::uuid) else false end`;
  }

  /** Fork: of these runs, the ones whose task waits for no other task. */
  async function thatCanStart<T extends Pick<HeartbeatRun, "companyId" | "contextSnapshot">>(runs: T[]) {
    const waiting = new Set<T>();
    for (const companyId of new Set(runs.map(run => run.companyId))) {
      const asked = runs.filter(run => run.companyId === companyId), readiness = await listQueuedRunDependencyReadiness(companyId, asked);
      for (const run of asked) if (readiness.get(readNonEmptyString(parseObject(run.contextSnapshot).issueId) ?? "")?.isDependencyReady === false) waiting.add(run);
    }
    return runs.filter(run => !waiting.has(run));
  }

  /** Fork: under a run limit, the common one or this process's own, whether a run of another agent has waited longer than one that this agent could start now. */
  async function anotherAgentWaitsLonger(agent: { id: string; companyId: string }, own: QueuedRunCandidate[]) {
    if (!runsWaitInLine() || (serverRunLimit() === null && localDispatch?.capped !== true) || !own.length) return false;
    const ready = await thatCanStart(own);
    // Its youngest one: the agent's own order can put that first, and so keep the place for ever from the runs that wait between.
    const place = new Date(Math.max(...(ready.length ? ready : own).map(run => run.createdAt.getTime())));
    // With work already, or with more than one run to start, it could take a second place: then whoever waits comes first.
    const takesMore = own.length > 1 || await countRunningRunsForAgent(agent.id) > 0;
    const [other] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
      .where(and(sql`${heartbeatRuns.status} = 'queued'`, eq(companies.status, "active"), ne(heartbeatRuns.agentId, agent.id),
        takesMore ? undefined : sql`${ageInLineSql()} < ${place.toISOString()}::timestamptz`)).limit(1);
    return Boolean(other);
  }

  /**
   * Fork: the agents of these runs (oldest first) in the order of their places under a run limit. The one with the fewest running
   * runs comes first, so an agent with a long queue has no second place while one with nothing running waits. Among equals an
   * agent's place is its oldest run whose task waits for no other task. A run whose task does wait goes last within its agent, so while the agent has newer
   * runs that can start, it must not hold a place for them ahead of other agents. It holds the place only when the agent has
   * nothing else: a comment may have woken it, and then it can start. The question is the one that orders an agent's own runs. It
   * is asked for each agent's oldest run, and for the others only where that one waits. `early`: runs that go before the line and can
   * start. They have its other half; here they count for an agent that has nothing else to start.
   */
  async function agentsInLine(runs: Array<Pick<HeartbeatRun, "id" | "agentId" | "companyId" | "contextSnapshot">>, early: ReadonlySet<string>): Promise<AgentInLine[]> {
    const byAgent = new Map<string, Array<{ run: (typeof runs)[number]; at: number }>>();
    runs.forEach((run, at) => { const own = byAgent.get(run.agentId); if (own) own.push({ run, at }); else byAgent.set(run.agentId, [{ run, at }]); });
    const several = byAgent.size > 1 ? [...byAgent.values()].map(own => own.length > 1 ? own.filter(entry => !early.has(entry.run.id)) : []).filter(own => own.length > 0) : [];
    const waiting = new Set<number>();
    const ask = async (entries: Array<{ run: (typeof runs)[number]; at: number }>) => {
      const ready = new Set(await thatCanStart(entries.map(entry => entry.run)));
      for (const { run, at } of entries) if (!ready.has(run)) waiting.add(at);
    };
    await ask(several.map(own => own[0]!));
    await ask(several.filter(own => waiting.has(own[0]!.at)).flatMap(own => own.slice(1)));
    const running = new Map(byAgent.size > 1 ? (await db.select({ agentId: heartbeatRuns.agentId, count: sql<number>`count(*)::int` }).from(heartbeatRuns)
      .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
      .where(and(inArray(heartbeatRuns.agentId, [...byAgent.keys()]), sql`${heartbeatRuns.status} = 'running'`)).groupBy(heartbeatRuns.companyId, heartbeatRuns.agentId)).map(row => [row.agentId, row.count]) : []);
    const rank = (entry: { run: { id: string }; at: number }) => waiting.has(entry.at) ? 2 : early.has(entry.run.id) ? 1 : 0;
    return [...byAgent].map(([agentId, own]) => { const inOrder = own.toSorted((a, b) => rank(a) - rank(b) || a.at - b.at);
      return { agentId, running: running.get(agentId) ?? 0, places: inOrder.map(entry => entry.at), onlyEarly: rank(inOrder[0]!) === 1 }; }).sort(inTheOrderOfPlaces);
  }

  // Startup fast path: start queued turns that never executed, on agents with
  // no run left `running` by the previous process and no queued retry or
  // continuation. Those agents' runs depend on restart recovery and wait for
  // the full queued-run pass. Every run still passes the ordinary per-agent
  // claim and dispatch gates, exactly as a new wakeup during startup would.
  async function resumeFreshQueuedRunsAtStartup() {
    if (isRunAdmissionClosed() || (await getSchedulingSuppression()).suppressed) return { agents: 0 };
    const cutoff = await getWorktreeExecutionCutoff();
    const rows = await db
      .selectDistinct({ agentId: heartbeatRuns.agentId })
      .from(heartbeatRuns)
      .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
      .where(
        and(
          eq(heartbeatRuns.status, "queued"),
          eq(companies.status, "active"),
          cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined,
          sql`not exists (
            select 1 from heartbeat_runs prior
            where prior.agent_id = ${heartbeatRuns.agentId}
              and (prior.status = 'running' or (prior.status = 'queued' and (
                prior.started_at is not null or prior.retry_of_run_id is not null
                or coalesce(prior.process_loss_retry_count, 0) > 0
                or coalesce(prior.continuation_attempt, 0) > 0)))
          )`,
        ),
      );
    if (rows.length > 0 && runSlotShare() !== null) {
      await lookAtRunSlots({ agentIds: new Set(), all: true, among: new Set(rows.map(row => row.agentId)), attachSetupRequest: true, retryRefused: false });
      return { agents: rows.length };
    }
    for (const { agentId } of rows) {
      await startNextQueuedRunForAgent(agentId, true);
    }
    return { agents: rows.length };
  }

  // An agent's turn ended, or it got a new run. Its reserved runs (a person's own chat) don't wait for the line, and what a
  // person asked of it doesn't either: she gets a free place at once, whatever start the line waits for. The pass goes without
  // one, too: it settles the runs of an agent that may not work any more.
  async function askForRunSlot(agentId: string, attachSetupRequest: boolean, retryRefused: boolean) {
    const r = heartbeatRuns, memory = runSlotMemory(db);
    const own = await db.select({ id: r.id, reserved: reservedRunSql() }).from(r).innerJoin(companies, eq(companies.id, r.companyId))
      .where(and(eq(r.agentId, agentId), sql`${r.status} = 'queued'`, or(reservedRunSql(), askedByPersonSql(sql`${r.companyId}`, sql`${r.id}`))));
    const startOwn = async () => {
      // One that somebody holds is left to the line, which asks for it again.
      const direct = new Map<string, (typeof own)[number]>(), until = Date.now() + RUN_SLOT_ANSWER_MS;
      for (const run of own) if (run.reserved || await readRunForSlot(db, run.id) === "free") direct.set(run.id, run);
      for (;;) {
        const claimed = await requestQueuedDispatch(agentId, { attachSetupRequest, retryRefused, continuesChain: false, triedRunIds: new Set(), reservedOnly: false, inLine: false,
          onlyRunIds: new Set(direct.keys()) });
        // Her place is one of those between two for the longest wait.
        for (const start of claimed) if (direct.get(start.id)?.reserved === false && !guaranteedStarts.has(start)) memory.given.add(start.id);
        if (claimed !== NOT_ASKED || direct.size === 0) return;
        // Another server looks at this agent, perhaps for another run.
        if (Date.now() >= until) return comeBackToRunSlots();
        await sleep(50);
      }
    };
    await Promise.all([startOwn(), lookAtRunSlots({ agentIds: new Set([agentId]), all: false, attachSetupRequest, retryRefused })]);
  }

  // Somebody was held, or a start hangs: nothing else would tell when that is over.
  function comeBackToRunSlots() {
    const memory = runSlotMemory(db);
    memory.again ??= setTimeout(() => {
      memory.again = undefined;
      lookAtRunSlots({ agentIds: new Set(), all: true, attachSetupRequest: false, retryRefused: false })
        .catch(err => { logger.warn({ err }, "could not look again at the runs that wait for a free slot"); });
    }, RUN_SLOT_ANSWER_MS).unref();
  }

  // One look at the line at a time: who asks meanwhile shares the next one.
  function lookAtRunSlots(asks: RunSlotAsks): Promise<void> {
    const memory = runSlotMemory(db), waits = memory.next;
    if (waits) {
      waits.asks = joinAsks(waits.asks, asks);
      return waits.done;
    }
    const next = memory.next = { asks, done: Promise.resolve() };
    next.done = memory.looking.then(() => { memory.next = undefined; return giveRunSlots(next.asks); })
      .finally(() => { if (memory.missed || memory.open.size > 0) comeBackToRunSlots(); });
    // A look that never ends holds the next one up for a minute, as a dispatch pass does.
    memory.looking = Promise.race([next.done.catch(() => undefined), sleep(60_000, undefined, { ref: false })]);
    return next.done;
  }

  // Gives each free place to the first run in the one line of all waiting runs, until no place is free. A run that cannot
  // start is passed over at once, and rests for some seconds unless its own agent asks.
  async function giveRunSlots(asks: RunSlotAsks) {
    const memory = runSlotMemory(db), share = runSlotShare(), startedOf = new Map<string, number>();
    memory.missed = false;
    const refreshing = refreshRunAdmission();
    if (refreshing) await refreshing;
    if (share === null || isRunAdmissionClosed() || (await getSchedulingSuppression()).suppressed) return;
    let unanswered = 0, refused = 0, blocked = 0;
    // A start that hangs keeps its own place, never the line: the next one gets its place after a short while, a very short one once two don't answer. A run that
    // another transaction holds, or whose agent another server looks at, is asked again meanwhile, so that no lesser one goes first.
    const offer = async (to: string, onlyRunIds?: ReadonlySet<string>, answered?: (claimed: typeof NOT_ASKED) => void) => {
      const until = Date.now() + (memory.slow.has(to) || unanswered >= 2 ? RUN_SLOT_ANSWER_MS / 10 : RUN_SLOT_ANSWER_MS);
      const ask = async () => {
        for (;;) {
          const [only] = onlyRunIds?.size === 1 ? onlyRunIds : [];
          const state = only ? await readRunForSlot(db, only) : "free";
          if (state === "gone") return GONE;
          if (state === "held" && memory.slow.has(to)) return NOT_ASKED;
          const claimed = state === "held" ? NOT_ASKED : await requestQueuedDispatch(to, { attachSetupRequest: asks.attachSetupRequest,
            retryRefused: onlyRunIds !== undefined || asks.retryRefused, continuesChain: false, triedRunIds: new Set(), reservedOnly: false, inLine: false, onlyRunIds });
          if (claimed !== NOT_ASKED) memory.slow.delete(to);
          if (claimed !== NOT_ASKED || Date.now() >= until) return claimed;
          await sleep(50);
        }
      };
      const answer = async () => {
        memory.open.add(to);
        const claimed = await ask().catch(err => {
          logger.warn({ err, agentId: to }, "a waiting run could not take its free run slot");
          return [];
        });
        memory.open.delete(to);
        answered?.(claimed);
        return claimed;
      };
      // An agent whose last start hangs is not asked: the next one would only wait behind it.
      const claimed = memory.open.has(to) ? NOT_ASKED : await Promise.race([sleep(until - Date.now(), NOT_ASKED, { ref: false }), answer()]);
      if (claimed === NOT_ASKED) memory.missed = true;
      if (claimed === NOT_ASKED && !memory.slow.has(to)) { memory.slow.add(to); unanswered += 1; }
      startedOf.set(to, (startedOf.get(to) ?? 0) + claimed.length);
      return claimed;
    };
    const waiting = (await readRunsWaitingForSlot(db, { reserved: asks.all, cutoff: await getWorktreeExecutionCutoff() }))
      .filter(run => !asks.among || asks.among.has(run.agentId));
    const companiesWithCoders = new Set(waiting.filter(run => run.codingGroup && !run.person && !run.reserved).map(run => run.companyId));
    const coders = companiesWithCoders.size ? await readCoders(db, [...companiesWithCoders]) : null;
    const now = Date.now(), canStart = waiting.filter(run => (run.agentRoom > 0 ||
      (run.codingGroup && !run.person && !run.reserved && coders?.has(run.agentId)))
      && (asks.agentIds.has(run.agentId) || (memory.resting.get(run.id)?.until ?? 0) <= now));
    // Reserved runs pass a full server, so they take no turn in the line. Those of an agent that asks are on their way.
    const reserved = asks.all ? canStart.filter(run => run.reserved) : [];
    for (const id of new Set(reserved.map(run => run.agentId)))
      await offer(id, new Set(reserved.filter(run => run.agentId === id).map(run => run.id)));
    const line = lineUpForSlots(canStart.filter(run => !run.reserved), asks.agentIds);
    // The spare-place pass may retry resting runs. Keep movable ones behind the main
    // line, but give them the same provider choice and single-run claim even there.
    const others = new Map<string, Set<string>>(), spare: typeof canStart = [];
    if (asks.all) {
      const included = new Set(canStart);
      for (const run of waiting) {
        if (included.has(run)) continue;
        if (run.codingGroup && !run.person && !run.reserved && coders?.has(run.agentId)) {
          spare.push(run);
          continue;
        }
        const ids = others.get(run.agentId) ?? new Set<string>();
        ids.add(run.id);
        others.set(run.agentId, ids);
      }
    }
    for (const [key, rest] of memory.codingRefusals) if (rest.until < now - 120_000) memory.codingRefusals.delete(key);
    const startedByMaker: ModelSlots = {};
    // Once the server is full only an agent with a free guaranteed place (`reservedRuns`) still gets one. The claim counts both again.
    let full = false;
    const onlyGuaranteed = () => {
      full = true;
      for (const runs of [line, spare]) for (let at = runs.length - 1; at >= 0; at--) if (!runs[at]!.placeFree) runs.splice(at, 1);
    };
    // A look can begin on a full server: then a guaranteed start is none of the line's places either.
    if ([...line, ...spare].some(run => run.placeFree) && await serverRunAtCapacity(db)) onlyGuaranteed();
    while ((line.length || spare.length) && !isRunAdmissionClosed() && memory.open.size < RUN_SLOT_OPEN_STARTS) {
      if (!line.length) line.push(...lineUpForSlots(spare.splice(0), asks.agentIds));
      // After a refusal the next one is first asked whether its budget lets it start, a small part of a whole try; the more
      // of them it stops, the more are asked at once.
      const next = refused > 0 && !line[0]!.checked ? line.slice(0, Math.min(1 + blocked, 4))
        .filter(run => !run.codingGroup) : [];
      const blocks = await Promise.all(next.map(run => Promise.race([sleep(RUN_SLOT_ANSWER_MS, null, { ref: false }), budgets.getInvocationBlock(run.companyId,
        run.agentId, { issueId: run.issueId, projectId: run.projectId, runId: run.id }).catch(() => null)])));
      next.forEach((run, at) => { run.checked = true; if (blocks[at]) { blocked += 1; line.splice(line.indexOf(run), 1); passOver(memory, run); } });
      if (blocks.some(Boolean)) continue;
      const run = takeNextForSlot(line, memory, share);
      if (run.codingGroup && !run.person && coders) {
        const choice = await chooseCodingProvider(db, run, coders, startedByMaker, startedOf, isRunAdmissionClosed, memory.codingRefusals);
        if (choice === "held") memory.missed = true;
        if (choice !== "ready") continue;
      }
      if (isRunAdmissionClosed(run.agentId) || (startedOf.get(run.agentId) ?? 0) >= run.agentRoom) continue;
      // A start that answers late has its place, too.
      const isRun = ({ id }: { id: string }) => id === run.id;
      const claimed = await offer(run.agentId, new Set([run.id]), answer => {
        const start = answer.find(isRun);
        if (!start) return;
        // A guaranteed place is none of those that the line gives.
        if (guaranteedStarts.has(start)) memory.resting.delete(run.id);
        else gaveSlot(memory, run);
      });
      if (claimed === NO_PLACE) {
        // The server is full, and so are this agent's guaranteed places.
        onlyGuaranteed();
        for (const runs of [line, spare]) for (let at = runs.length - 1; at >= 0; at--) if (runs[at]!.agentId === run.agentId) runs.splice(at, 1);
        continue;
      }
      const started = claimed.some(isRun);
      if (started || claimed === MODEL_FULL) usedModelSlot(line, startedByMaker, run, claimed === MODEL_FULL);
      if (claimed === MODEL_FULL) continue;
      if (started) refused = 0;
      if (!full && await serverRunAtCapacity(db)) onlyGuaranteed();
      if ((await getSchedulingSuppression()).suppressed) return;
      // Somebody asked meanwhile, perhaps a person with a new request: the next place goes by the line as it is now.
      if (started && memory.next) {
        void lookAtRunSlots(asks);
        return;
      }
      // A run that another look at the line has just started was not refused.
      if (started || claimed === NOT_ASKED || claimed === GONE || await readRunForSlot(db, run.id) === "gone") continue;
      passOver(memory, run);
      // Twenty refusals before one place: it goes to the next priority now. The others keep their rank for the next place. What
      // persons asked for never goes behind.
      if (++refused % 20 === 0 && !run.person) line.sort((a, b) => Number(a.rank === run.rank) - Number(b.rank === run.rank));
    }
    // An unrestricted pass for a coder could also pick up a held or refused transfer.
    if (full || isRunAdmissionClosed() || memory.open.size >= RUN_SLOT_OPEN_STARTS) return;
    for (const [id, ids] of others) if (await offer(id, coders?.has(id) ? ids : undefined) === NO_PLACE) return;
  }

  // A 403 from claimQueuedRun comes from the run's own persisted identity
  // (an unverifiable interrupt receipt, a manual wake with no user). Those rows
  // do not change, so the claim fails the same way on every pass and restart.
  function isPermanentClaimRejection(err: unknown): err is HttpError {
    return err instanceof HttpError && err.status === 403;
  }

  // Other 4xx rejections can clear later (a responsible user gets assigned, a
  // conflicting claim finishes). Keep the run queued, but do not let it stop
  // the rest of the queue or startup recovery.
  function isDeferrableClaimRejection(err: unknown): err is HttpError {
    return err instanceof HttpError && err.status >= 400 && err.status < 500;
  }

  // Settle runs that can never be claimed. Letting the error escape stalls the
  // agent's queue and, during startup recovery, stops the server from booting.
  async function cancelRejectedQueuedRuns(
    rejected: Array<{ run: typeof heartbeatRuns.$inferSelect; err: HttpError }>,
  ) {
    for (const { run, err } of rejected) {
      logger.warn(
        { err, runId: run.id, agentId: run.agentId, companyId: run.companyId },
        "cancelling queued heartbeat run whose claim was rejected",
      );
      try {
        await cancelRunInternal(
          run.id,
          `Cancelled because the queued run cannot be claimed: ${err.message}`,
          { errorCode: "queued_run_claim_rejected" },
        );
      } catch (cancelErr) {
        logger.error(
          { err: cancelErr, runId: run.id },
          "failed to cancel queued heartbeat run whose claim was rejected; it stays queued for the next recovery pass",
        );
      }
    }
  }

  async function attachQueuedSetupRequest(agent: typeof agents.$inferSelect) {
    if (isAgentAwaitingSetup(agent)) await connectionIntentService(db)
      .requestForQueuedAgentSetup(agent.companyId, agent.id)
      .catch(() => logger.warn({ agentId: agent.id }, "Could not attach queued agent setup connection request"));
  }

  const declinedAgedClaimAt = new Map<string, number>();

  function noteDeclinedAgedClaim(run: QueuedRunCandidate, reason: string) {
    const now = Date.now();
    if (!hasQueuedRunAged(run, new Date(now))) return;
    declinedAgedClaimAt.set(run.id, now);
    logger.warn({ runId: run.id, agentId: run.agentId, companyId: run.companyId, reason,
      queuedForMs: now - run.createdAt.getTime() },
    "long-queued heartbeat run was offered a free slot but could not be claimed; it stays queued and the next oldest run takes its turn");
  }

  const claimBackoffs = new Map<string, { agentId: string; issueId: string | null; attempts: number; until: number;
    taskStamp: string | null }>();
  // A failed claim leaves the run queued. Wake dispatch once for that run; if
  // the redrive also fails, the existing redrive schedule owns the next try
  // instead of the failure notifying itself in a loop.
  const redrivenClaimFailures = new Map<string, string>();

  function claimBackedOff(runId: string, now: Date, taskStamp: string | null) {
    const backoff = claimBackoffs.get(runId);
    return Boolean(backoff && backoff.until > now.getTime() && backoff.taskStamp === taskStamp);
  }

  function backOffClaim(run: QueuedRunCandidate, personRun: boolean, taskStamp: string | null) {
    if (!hasQueuedRunAged(run, new Date())) return;
    const attempts = (claimBackoffs.get(run.id)?.attempts ?? 0) + 1;
    const delayMs = personRun ? QUEUED_PERSON_RUN_CLAIM_BACKOFF_MS
      : Math.min(QUEUED_RUN_CLAIM_BACKOFF_BASE_MS * 2 ** (attempts - 1), QUEUED_RUN_CLAIM_BACKOFF_MAX_MS);
    claimBackoffs.set(run.id, { agentId: run.agentId, issueId: readNonEmptyString(parseObject(run.contextSnapshot).issueId),
      attempts, until: Date.now() + delayMs, taskStamp });
  }

  function releaseClaimBackoffsForTask(run: Pick<HeartbeatRun, "issueId" | "contextSnapshot">) {
    const issueId = run.issueId ?? readNonEmptyString(parseObject(run.contextSnapshot).issueId);
    if (!issueId) return;
    for (const [runId, backoff] of claimBackoffs) {
      if (backoff.issueId === issueId) claimBackoffs.delete(runId);
    }
    const { resting } = runSlotMemory(db);
    for (const [runId, rest] of resting) if (rest.issueId === issueId) resting.delete(runId);
  }

  function queuedRunTaskStamp(run: QueuedRunCandidate,
    issueById: Map<string, { status: string; updatedAt: Date; executionRunId: string | null }>) {
    const issueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
    const issue = issueId ? issueById.get(issueId) : null;
    return issue ? `${issue.status}:${issue.updatedAt.getTime()}:${issue.executionRunId ?? ""}` : null;
  }

  function forgetSettledClaimBackoffs(agentId: string, queuedRuns: QueuedRunCandidate[]) {
    const queued = new Set(queuedRuns.map(run => run.id));
    for (const [runId, backoff] of claimBackoffs) {
      if (backoff.agentId === agentId && !queued.has(runId)) claimBackoffs.delete(runId);
    }
    for (const [runId, failedAgentId] of redrivenClaimFailures) {
      if (failedAgentId === agentId && !queued.has(runId)) redrivenClaimFailures.delete(runId);
    }
  }

  function pruneDeclinedAgedClaims(now: Date) {
    for (const [id, at] of declinedAgedClaimAt) {
      if (now.getTime() - at >= QUEUED_RUN_AGING_MS) declinedAgedClaimAt.delete(id);
    }
  }

  const askedAgain = new Set<string>();

  // Nothing tells the queue when somebody lets go of an agent's row.
  function askAgainSoon(agentId: string) {
    if (askedAgain.has(agentId)) return;
    askedAgain.add(agentId);
    outsideAgentDispatch(() => setTimeout(() => {
      askedAgain.delete(agentId);
      startNextQueuedRunForAgent(agentId).catch(err => logger.warn({ err, agentId }, "could not ask again for an agent's waiting run"));
    }, HELD_AGENT_RETRY_MS).unref());
  }

  async function queuedRunDispatcherForAgent(
    agent: typeof agents.$inferSelect,
    queuedRuns: QueuedRunCandidate[],
    dependencyReadiness: Map<string, { isDependencyReady: boolean }>,
    issueById: Map<string, { status: string; priority: string | null; updatedAt: Date; executionRunId: string | null;
      createdByUserId: string | null }>,
  ) {
    const now = new Date();
    pruneDeclinedAgedClaims(now);
    const runById = new Map(queuedRuns.map(run => [run.id, run]));
    const { facts, dispatchInput, personOriginChecked } = await queuedRunDispatchFacts(db, {
      agent, queuedRuns, dependencyReadiness, issueById, now,
      shareDeferred: runId => declinedAgedClaimAt.has(runId) || claimBackedOff(runId, now, queuedRunTaskStamp(runById.get(runId)!, issueById)) });
    const dispatcher = createQueuedRunDispatcher(facts, dispatchInput);
    const byRun = new Map(facts.map(entry => [entry.run, entry]));
    return {
      next: () => dispatcher.next()?.run ?? null,
      claimed: (run: QueuedRunCandidate) => { const entry = byRun.get(run); if (entry) dispatcher.claimed(entry); },
      personRun: (run: QueuedRunCandidate) => {
        const entry = byRun.get(run);
        return Boolean(entry && queuedRunDispatchClass(entry, now) === "person" && isPersonRequestedRun(entry));
      },
      personOrigin: (run: QueuedRunCandidate) => personOriginChecked ? byRun.get(run)?.requestedByUser ?? false : undefined,
    };
  }

  function startClaimedRun(
    claimedRun: typeof heartbeatRuns.$inferSelect,
    claimedAgent: typeof agents.$inferSelect,
  ) {
    onClaimedRunPrefetch?.(claimedRun, claimedAgent);
    const execution = outsideAgentDispatch(() => crossProcessWorkEnabled()
      ? executeRun(claimedRun.id, { claim: claimedRun }) : executeRun(claimedRun.id)).catch((err) => {
      logger.error(
        { err, runId: claimedRun.id },
        "queued heartbeat execution failed",
      );
    });
    activeRunExecutionPromises.add(execution);
    void execution.finally(() => {
      activeRunExecutionPromises.delete(execution);
    });
  }

  function startNextQueuedRunForAgent(
    agentId: string,
    attachSetupRequest = false,
    retryRefused = false,
    directHint?: DirectClaimHint,
    { reservedOnly = false, inLine = false, onlyRunId, exceptRunIds, onePlace, turn, cannotStart }: Partial<Pick<QueuedDispatchRequest, "reservedOnly" | "inLine" | "onlyRunId" | "exceptRunIds" | "onePlace" | "turn" | "cannotStart">> = {},
  ): Promise<Array<typeof heartbeatRuns.$inferSelect>> {
    // A more important waiting run goes first. Not awaited, because the call may come out of a dispatch pass of an agent that
    // the line gives a place to.
    if (runSlotShare() !== null) {
      const given = outsideAgentDispatch(() => askForRunSlot(agentId, attachSetupRequest, retryRefused))
        .catch(err => { logger.warn({ err, agentId }, "could not give a free run slot by priority; the next drain does"); });
      activeRunExecutionPromises.add(given);
      void given.finally(() => activeRunExecutionPromises.delete(given));
      return Promise.resolve([]);
    }
    return requestQueuedDispatch(agentId, {
      attachSetupRequest,
      retryRefused,
      continuesChain: false,
      triedRunIds: new Set(),
      directHint,
      reservedOnly,
      inLine,
      onlyRunId,
      exceptRunIds,
      onePlace,
      turn,
      cannotStart,
    });
  }

  function requestQueuedDispatch(agentId: string, request: QueuedDispatchRequest) {
    return dispatchForAgent<QueuedDispatchRequest, Array<typeof heartbeatRuns.$inferSelect>>(agentId, {
      request,
      idle: NOT_ASKED,
      merge: (current, next) => ({
        attachSetupRequest: current.attachSetupRequest || next.attachSetupRequest,
        retryRefused: current.retryRefused || next.retryRefused,
        continuesChain: current.continuesChain && next.continuesChain,
        triedRunIds: current.continuesChain && next.continuesChain
          ? new Set([...current.triedRunIds, ...next.triedRunIds]) : new Set<string>(),
        directHint: undefined,
        reservedOnly: current.reservedOnly && next.reservedOnly,
        // The line's word for one run is no word for the agent's others, and its word for one turn none for a pass that asks for more.
        inLine: (current.inLine && !current.onlyRunId && !current.turn) || (next.inLine && !next.onlyRunId && !next.turn),
        onlyRunId: undefined,
        exceptRunIds: undefined,
        onePlace: current.onePlace || next.onePlace,
        turn: undefined,
        cannotStart: undefined,
        onlyRunIds: current.onlyRunIds && next.onlyRunIds ? new Set([...current.onlyRunIds, ...next.onlyRunIds]) : undefined,
      }),
      run: (request, signal) => runQueuedDispatchPass(agentId, request, signal),
      track: (pass) => {
        const tracked = pass.then(() => undefined);
        activeRunExecutionPromises.add(tracked);
        void tracked.finally(() => activeRunExecutionPromises.delete(tracked));
      },
    });
  }

  async function runQueuedDispatchPass(
    agentId: string,
    { attachSetupRequest, retryRefused, triedRunIds, directHint, reservedOnly, inLine, onlyRunId, exceptRunIds, onlyRunIds, onePlace, turn, cannotStart }: QueuedDispatchRequest,
    signal: AbortSignal,
  ) {
    // Cancelled after the pass ends: cancelRunInternal promotes the agent's
    // next queued run, which asks for another pass of this agent.
    const rejectedClaims: Array<{ run: typeof heartbeatRuns.$inferSelect; err: HttpError }> = [];
    const deferredPostCommitEffects: WakeQueuePostCommitEffect[] = [];
    const deferredCancellations: Array<() => Promise<void>> = [];
    let cancellationReason: string | undefined;
    const settle = async () => {
      // Dispatch promoted inputs after the pass has ended.
      try {
        await applyWakeQueuePostCommitEffects(deferredPostCommitEffects);
      } finally {
        if (cancellationReason) await cancelActiveForAgentInternal(agentId, cancellationReason);
        await cancelRejectedQueuedRuns(rejectedClaims);
        for (const cancel of deferredCancellations) {
          await cancel().catch((err) => logger.warn({ err, agentId },
            "queued heartbeat run refused by a pause hold could not be cancelled; the next claim retries it"));
        }
      }
    };
    try {
      return { value: await claimQueuedRunsForAgent(), settle };
    } catch (err) {
      await settle();
      throw err;
    }

    async function claimQueuedRunsForAgent(): Promise<Array<typeof heartbeatRuns.$inferSelect>> {
      const refreshing = refreshRunAdmission();
      if (refreshing) await refreshing;
      if (isRunAdmissionClosed(agentId)) return [];

      const hintedAgent = directHint && directHint.agent.id === agentId ? directHint.agent : null;
      let cutoff: Date | null;
      let agent: typeof agents.$inferSelect | null;
      let runningCountResult: PromiseSettledResult<number>;
      let companyAgentsResult: PromiseSettledResult<AgentOrgRow[]>;
      let queuedRunsResult: PromiseSettledResult<QueuedRunCandidate[]>;
      if (hintedAgent) {
        const [suppressionRes, cutoffRes, agentRes, runningRes, companyAgentsRes, queuedRunsRes] = await Promise.allSettled([
          getSchedulingSuppression(),
          getWorktreeExecutionCutoff(),
          getAgent(agentId),
          countRunningRunsForAgent(agentId),
          listCompanyAgentOrgRows(hintedAgent.companyId),
          listQueuedRunCandidates(agentId, null),
        ]);
        if (suppressionRes.status === "rejected") throw suppressionRes.reason;
        if (suppressionRes.value.suppressed) return [];
        if (cutoffRes.status === "rejected") throw cutoffRes.reason;
        if (agentRes.status === "rejected") throw agentRes.reason;
        cutoff = cutoffRes.value;
        agent = agentRes.value;
        if (!agent) return [];
        runningCountResult = runningRes;
        companyAgentsResult = agent.companyId === hintedAgent.companyId
          ? companyAgentsRes
          : await Promise.allSettled([listCompanyAgentOrgRows(agent.companyId)]).then(([res]) => res);
        queuedRunsResult = queuedRunsRes.status === "fulfilled" && cutoff
          ? { status: "fulfilled", value: queuedRunsRes.value.filter((run) => run.createdAt >= cutoff!) }
          : queuedRunsRes;
      } else {
        if ((await getSchedulingSuppression()).suppressed) return [];
        // Wave 1: independent agent-scoped pre-checks (cutoff, agent row, running count).
        const [cutoffResult, agentResult, runningRes] = await Promise.allSettled([
          getWorktreeExecutionCutoff(),
          getAgent(agentId),
          countRunningRunsForAgent(agentId),
        ]);
        if (cutoffResult.status === "rejected") throw cutoffResult.reason;
        if (agentResult.status === "rejected") throw agentResult.reason;
        cutoff = cutoffResult.value;
        agent = agentResult.value;
        if (!agent) return [];
        runningCountResult = runningRes;

        // Wave 2: overlap company org rows and queued candidate scan.
        // Keep canStartNewExternalBotWork conditional below so empty queues, saturated
        // agents, and already-started runs do not wait on external-bot reconciliation.
        [companyAgentsResult, queuedRunsResult] = await Promise.allSettled([
          listCompanyAgentOrgRows(agent.companyId),
          listQueuedRunCandidates(agentId, cutoff),
        ]);
      }
      if (companyAgentsResult.status === "rejected") throw companyAgentsResult.reason;
      const companyAgents = companyAgentsResult.value;
      const invokability = evaluateAgentInvokability(toAgentOrgRow(agent), companyAgents);
      if (!invokability.invokable) {
        cannotStart?.add(agentId); // Fork
        if (attachSetupRequest) await attachQueuedSetupRequest(agent);
        if (shouldCancelRunsForNonInvokableAgent(invokability)) {
          cancellationReason = `Cancelled because the agent is not invokable: ${invokability.reason}`;
        }
        return [];
      }
      if (runningCountResult.status === "rejected") throw runningCountResult.reason;
      const policy = parseHeartbeatPolicy(agent);
      const availableSlots = Math.max(0, policy.maxConcurrentRuns - runningCountResult.value);
      if (availableSlots <= 0) cannotStart?.add(agentId); // Fork
      if (availableSlots <= 0) return [];
      if (turn && runningCountResult.value > turn.running) { turn.running = runningCountResult.value; turn.again = true; return []; } // Fork

      if (queuedRunsResult.status === "rejected") throw queuedRunsResult.reason;
      const candidates = queuedRunsResult.value;
      let queuedRuns = pluginWorkerWaits ? candidates.filter(run => !pluginWorkerWaits.has(run.id)) : candidates;
      forgetSettledClaimBackoffs(agentId, queuedRuns);
      if (onlyRunId) queuedRuns = queuedRuns.filter(run => run.id === onlyRunId); // Fork
      if (exceptRunIds) queuedRuns = queuedRuns.filter(run => !exceptRunIds.has(run.id)); // Fork
      if (onlyRunIds) queuedRuns = queuedRuns.filter(run => onlyRunIds.has(run.id));
      if (queuedRuns.length === 0) return [];
      if (queuedRuns.every(run => !run.startedAt) && !(await canStartNewExternalBotWork(agent))) return [];

      const readPassReservedRunIds = () => readReservedRunIds(db, queuedRuns.map(run => run.id));
      let reservedRunIds: Set<string> | null = null;
      // Fork: the agent's free reserved places. The claim counts again under the server's admission lock.
      let reservedPlaces = serverRunLimit() === null ? 0 : readReservedRuns(agent) - runningCountResult.value;
      // Fork: an agent whose run has just ended, or that has just got a new run, asks here past the line. While a run of another agent
      // waits longer, only its reserved runs start now, and the line gives the place.
      const full = reservedOnly || await serverRunAtCapacity(db), leavesPlace = !full && !inLine && await anotherAgentWaitsLonger(agent, queuedRuns);
      if (leavesPlace) await db.transaction(tx => notifyQueuedRunDispatch(tx));
      if (full || leavesPlace) {
        const reservedIds = reservedRunIds = await readPassReservedRunIds();
        if (reservedPlaces <= 0) queuedRuns = queuedRuns.filter(run => reservedIds.has(run.id));
        if (queuedRuns.length === 0) return NO_PLACE;
      }

      // Single-candidate fast path: when only one run is queued and not in backoff,
      // multi-run dispatch sorting (dependency readiness, issue priority, and start-history
      // share counters) cannot change candidate order; authoritative checks run in claimQueuedRun.
      const singleFastPath = queuedRuns.length === 1 && !claimBackoffs.has(queuedRuns[0]!.id);
      let issueById = new Map<string, {
        id: string;
        status: string;
        priority: string | null;
        updatedAt: Date;
        executionRunId: string | null;
        createdByUserId: string | null;
      }>();
      let dispatcher: Awaited<ReturnType<typeof queuedRunDispatcherForAgent>>;
      if (singleFastPath) {
        const single = queuedRuns[0]!;
        let yielded = false;
        dispatcher = {
          next: () => {
            if (yielded) return null;
            yielded = true;
            return single;
          },
          claimed: () => {},
          personRun: (run) => isPersonRequestedRun({
            wakeReason: readNonEmptyString(parseObject(run.contextSnapshot).wakeReason),
            requestedByUser: false,
          }),
          personOrigin: () => undefined,
        };
      } else {
        const queuedIssueIds = [...new Set(queuedRuns.flatMap((run) => {
          const issueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
          return issueId ? [issueId] : [];
        }))];
        const [dependencyReadiness, issueRows] = await Promise.all([
          listQueuedRunDependencyReadiness(agent.companyId, queuedRuns),
          queuedIssueIds.length > 0
            ? db.select({ id: issues.id, status: issues.status, priority: issues.priority, updatedAt: issues.updatedAt,
              executionRunId: issues.executionRunId, createdByUserId: issues.createdByUserId }).from(issues)
              .where(and(eq(issues.companyId, agent.companyId), inArray(issues.id, queuedIssueIds)))
            : Promise.resolve([]),
        ]);
        issueById = new Map(issueRows.map((row) => [row.id, row]));
        dispatcher = await queuedRunDispatcherForAgent(agent, queuedRuns, dependencyReadiness, issueById);
      }

      const resolveBackoffTaskStamp = async (candidate: QueuedRunCandidate, currentStamp: string | null) => {
        if (currentStamp !== null || !singleFastPath) return currentStamp;
        const issueId = readNonEmptyString(parseObject(candidate.contextSnapshot).issueId);
        if (!issueId) return null;
        const [row] = await db.select({
          id: issues.id,
          status: issues.status,
          priority: issues.priority,
          updatedAt: issues.updatedAt,
          executionRunId: issues.executionRunId,
          createdByUserId: issues.createdByUserId,
        }).from(issues).where(and(eq(issues.companyId, agent.companyId), eq(issues.id, issueId))).limit(1);
        if (row) issueById.set(row.id, row);
        return queuedRunTaskStamp(candidate, issueById);
      };

      const claimedRuns: Array<typeof heartbeatRuns.$inferSelect> = [];
      const slots: NonNullable<Parameters<typeof claimQueuedRun>[4]> = { offered: new Set(), refused: null, atWork: turn && Number.isFinite(turn.running) ? turn.running : undefined };
      let claimAttempts = 0, serverFull = false, modelFull = false;
      const triedThisPass: string[] = [];
      for (let candidate = dispatcher.next(); candidate; candidate = dispatcher.next()) {
        if (claimedRuns.length >= availableSlots || isRunAdmissionClosed(agentId) || signal.aborted) break;
        if (reservedRunIds && !reservedRunIds.has(candidate.id) && reservedPlaces <= 0) continue;
        if (slots.offered?.has(candidate.id)) continue;
        const taskStamp = queuedRunTaskStamp(candidate, issueById);
        if (triedRunIds.has(candidate.id) || (!retryRefused && claimBackedOff(candidate.id, new Date(), taskStamp))) continue;
        if (claimAttempts >= QUEUED_RUN_CLAIM_ATTEMPTS_PER_PASS) {
          void requestQueuedDispatch(agentId, { attachSetupRequest: false, retryRefused, reservedOnly, inLine, exceptRunIds, onlyRunIds, onePlace,
            continuesChain: true, triedRunIds: new Set([...triedRunIds, ...triedThisPass]) });
          break;
        }
        const hintedRun = singleFastPath &&
          directHint?.run.id === candidate.id &&
          directHint.run.companyId === candidate.companyId &&
          directHint.run.status === "queued"
          ? directHint.run
          : null;
        const [startResult, queuedRunResult] = await Promise.allSettled([
          // This is the already-admitted SAME wake, not another automatic run
          // start to debit from a brake probe/release slot.
          candidate.configurationSupersessionReady
            ? Promise.resolve({ held: false as const, release: async () => {} })
            : reserveAutomaticRunStart(db, candidate, { personOrigin: dispatcher.personOrigin(candidate) }),
          hintedRun
            ? Promise.resolve([{ ...hintedRun, rowVersion: null }])
            : db.select(loadedRunColumns).from(heartbeatRuns).where(and(
                eq(heartbeatRuns.id, candidate.id), eq(heartbeatRuns.companyId, candidate.companyId), eq(heartbeatRuns.status, "queued"))),
        ]);
        if (startResult.status === "rejected") throw startResult.reason;
        const start = startResult.value;
        if (start.held) continue;
        if (queuedRunResult.status === "rejected") {
          await start.release();
          throw queuedRunResult.reason;
        }
        claimAttempts += 1;
        triedThisPass.push(candidate.id);
        const [queuedRow] = queuedRunResult.value;
        if (!queuedRow) {
          await start.release();
          continue;
        }
        const { rowVersion, ...queuedRun } = queuedRow;
        const loaded = rowVersion === null ? null : toLoadedRun({ ...queuedRun, rowVersion });
        let claimed: typeof heartbeatRuns.$inferSelect | null;
        slots.guaranteed = false;
        try {
          if (!localDispatch) {
            claimed = await claimQueuedRun(queuedRun, companyAgents, deferredPostCommitEffects, deferredCancellations, slots, { agent, loaded });
          } else {
            if (await localDispatch.deferToWarmOwner(queuedRun, agent.adapterType)) {
              await start.release();
              continue;
            }
            const admission = await localDispatch.claim(queuedRun, () => !isRunAdmissionClosed(agentId) && !signal.aborted,
              () => claimQueuedRun(queuedRun, companyAgents, deferredPostCommitEffects, deferredCancellations, slots, { agent, loaded }));
            if (admission.full) {
              serverFull = true;
              await start.release();
              // This process is full; a reserved run still passes, so keep looking for one (as for the server limit).
              reservedRunIds ??= await readPassReservedRunIds();
              reservedPlaces = 0; // Fork: a reserved place does not pass this process's own limit.
              if (reservedRunIds.size === 0) break;
              continue;
            }
            claimed = admission.result;
          }
        } catch (err) {
          await start.release();
          if (isPermanentClaimRejection(err)) {
            rejectedClaims.push({ run: queuedRun, err });
            continue;
          }
          if (!isDeferrableClaimRejection(err)) {
            if (!runsWaitInLine() || (serverRunLimit() === null && !localDispatch?.capped)) throw err;
            // Fork: the agent's next run gets its turn. This one stays where it is, and is tried again in the next pass.
            logger.error({ ...boundedErrorFields(err), runId: queuedRun.id, agentId: queuedRun.agentId }, "a waiting run was passed over: its claim failed");
            continue;
          }
          logger.warn(
            { err, runId: queuedRun.id, agentId: queuedRun.agentId, companyId: queuedRun.companyId },
            "queued heartbeat run claim was rejected; leaving it queued for the next recovery pass",
          );
          noteDeclinedAgedClaim(candidate, err.message);
          backOffClaim(candidate, dispatcher.personRun(candidate), await resolveBackoffTaskStamp(candidate, taskStamp));
          if (!redrivenClaimFailures.has(queuedRun.id)) {
            redrivenClaimFailures.set(queuedRun.id, queuedRun.agentId);
            await db.transaction(tx => notifyQueuedRunDispatch(tx, { companyId: queuedRun.companyId, runId: queuedRun.id }));
          }
          continue;
        }
        if (!claimed) {
          await start.release();
          if (slots.offered?.has(candidate.id)) continue;
          if (slots.refused === "agent" && turn) { turn.running += 1; turn.again = true; } // Fork
          if (slots.refused === "agent") {
            askAgainSoon(agentId);
            break;
          }
          if (slots.refused === "model") {
            // The place went to another server. Neither the task nor the agent should back off.
            slots.refused = null;
            modelFull = true;
            continue;
          }
          if (slots.refused === "server") {
            // A capacity miss is not a declined claim; keep looking for a reserved run.
            slots.refused = null;
            serverFull = true;
            reservedRunIds ??= await readPassReservedRunIds();
            reservedPlaces = 0; // Fork: the claim found the agent's reserved places taken too.
            if (reservedRunIds.size === 0) break;
            continue;
          }
          noteDeclinedAgedClaim(candidate, "claim_declined");
          backOffClaim(candidate, dispatcher.personRun(candidate), await resolveBackoffTaskStamp(candidate, taskStamp));
          continue;
        }
        claimedRuns.push(claimed);
        if (slots.guaranteed) guaranteedStarts.add(claimed);
        reservedPlaces--; // Fork
        dispatcher.claimed(candidate);
        declinedAgedClaimAt.delete(candidate.id);
        claimBackoffs.delete(candidate.id);
        redrivenClaimFailures.delete(candidate.id);
        // Start each run as soon as it is claimed. The claim committed a legacy
        // controller lease that only the run's own execution renews; waiting
        // for the rest of a slow batch to be claimed let that lease lapse.
        startClaimedRun(claimed, agent);
        if (exceptRunIds || onePlace) break; // Fork
      }
      if (!claimedRuns.length && serverFull) return NO_PLACE;
      return !claimedRuns.length && modelFull ? MODEL_FULL : claimedRuns;
    }

  }

  async function listQueuedRunCandidates(agentId: string, cutoff: Date | null): Promise<QueuedRunCandidate[]> {
    const contextText = (key: string) => sql<string | null>`case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->${key}) = 'string'
      then ${heartbeatRuns.contextSnapshot}->>${key} end`;
    const rows = await db.select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      status: heartbeatRuns.status,
      invocationSource: heartbeatRuns.invocationSource,
      createdAt: heartbeatRuns.createdAt,
      startedAt: heartbeatRuns.startedAt,
      wakeupRequestId: heartbeatRuns.wakeupRequestId,
      retryOfRunId: heartbeatRuns.retryOfRunId,
      scheduledRetryAt: heartbeatRuns.scheduledRetryAt,
      scheduledRetryAttempt: heartbeatRuns.scheduledRetryAttempt,
      scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
      configurationSupersessionReady: sql<boolean>`coalesce(${heartbeatRuns.resultJson}#>>'{configurationSupersession,state}' = 'ready', false)`,
      orderContext: sql<Record<string, string | null>>`jsonb_build_object(${sql.join(QUEUED_RUN_ORDER_CONTEXT_KEYS.map(key =>
        sql`${key}::text, ${contextText(key)}`), sql`, `)})`,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.agentId, agentId),
      // Written into the text, like the running count above.
      sql`${heartbeatRuns.status} = 'queued'`, availableMonitor,
      cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined,
    )).orderBy(asc(heartbeatRuns.createdAt));
    return rows.map(({ orderContext, ...run }) => ({
      ...run,
      contextSnapshot: Object.fromEntries(Object.entries(orderContext ?? {}).filter(([, value]) => value !== null)),
    }));
  }

  // Public wakeup entry point. Callers dispatch it fire-and-forget, so register
  // the promise in activeWakeupPromises before it starts its asynchronous
  // prologue. drainActiveRunExecutions can then await a wake that is still before
  // run registration. Internal callers reference enqueueWakeup directly and
  // already await it, so they do not need this registration.
  function trackWakeup(
    agentId: string,
    opts: WakeupOptions = {},
  ): ReturnType<typeof enqueueWakeup> {
    // Until its wake and run commit, this admission exists only in this process.
    const unsaved = {};
    unsavedWakeAdmissions.add(unsaved);
    const queued = enqueueWakeup(agentId, opts, opts.executionWaitRequestId, undefined, { saved: () => { unsavedWakeAdmissions.delete(unsaved); } });
    // Fork: another company's receipt is invisible to the link lookup but still occupies its id, even for a skipped wake.
    const promise = opts.durablePrimaryAgentLinkRequest ? queued.catch((error) => {
      if (isUniqueViolation(error, "agent_wakeup_requests_pkey")) {
        throw conflict("Primary agent link wake receipt was reused for another message.");
      }
      throw error;
    }) : queued;
    activeWakeupPromises.add(promise);
    void promise
      .catch(() => {})
      .finally(() => {
        unsavedWakeAdmissions.delete(unsaved);
        activeWakeupPromises.delete(promise);
      });
    return promise;
  }

  async function enqueueWakeup(agentId: string, opts: WakeupOptions = {}, executionWaitRequestId?: string, savedInteractionOrigin?: unknown,
    admission?: { saved?(): void; onCompanyPaused?(): void; onAgentPaused?(): void; removal?: typeof agentWakeupRequests.$inferSelect }) {
    const wakeRequestedAt = new Date();
    const source = opts.source ?? "on_demand";
    const triggerDetail = opts.triggerDetail ?? null;
    const contextSnapshot: Record<string, unknown> = {
      ...(opts.contextSnapshot ?? {}),
    };
    // The link person is server-owned: only a validated durable link request below may set it.
    delete contextSnapshot.primaryAgentLinkResponsibleUserId;
    const reason = opts.reason ?? null;
    let payload = opts.payload ? { ...opts.payload } : null;
    if (payload) delete payload[GROK_CHAT_FOLLOW_UP_RUN_KEY];
    // Only the scheduler's claimed timer can bring a check back. Strip caller
    // fields before saving, deferring or merging a wake into a waiting run.
    if (!opts.issueStateGuard?.monitorWakeRequestedAt || opts.requestedByActorType !== "system" ||
        opts.requestedByActorId !== "heartbeat_scheduler" || reason !== "issue_monitor_due" || source !== "automation") {
      delete contextSnapshot.monitorCheckEnded;
      if (payload) delete payload.monitorCheckEnded;
    }
    // Only the board queue route can record interruption authority on an
    // existing receipt. Never accept this internal marker from a wake caller.
    if (payload) {
      delete payload.queuedCommentInterrupt;
      delete payload.manualUserWake;
      delete payload.taskRetry;
      delete payload.runDetailRetryOfRunId;
      delete payload[WAKE_DISPATCH_SLOT];
      delete payload.dependencyWait;
    }
    if (opts.manualUserWake) {
      if (opts.requestedByActorType !== "user" || !opts.requestedByActorId || opts.failedRunId) {
        throw new HttpError(403, "Manual wake requires an authenticated user");
      }
      payload = { ...payload, manualUserWake: true };
    }
    const executionReconciliationWake =
      contextSnapshot.source === "execution.reconciled" ||
      opts.idempotencyKey?.startsWith("execution-reconciliation:") === true;
    const {
      contextSnapshot: enrichedContextSnapshot,
      issueIdFromPayload,
      taskKey,
      wakeCommentId,
    } = enrichWakeContextSnapshot({
      contextSnapshot,
      reason,
      source,
      triggerDetail,
      payload,
    });
    const isManualContextCompactionWake = () => Boolean(
      reason === CONTEXT_COMPACTION_WAKE_REASON && source === "on_demand" && triggerDetail === "manual"
      && opts.manualUserWake === true && opts.requestedByActorType === "user"
      && Boolean(opts.requestedByActorId) && opts.allowRunCoalescing === false
      && payload?.intent === CONTEXT_COMPACTION_WAKE_REASON
      && readNonEmptyString(payload.requestId) !== null
      && readContextCompactionRequest(enrichedContextSnapshot)?.requestId === payload.requestId,
    );
    const isHumanAnnotationQuestionWake = () => Boolean(
      reason === "issue_commented"
      && opts.requestedByActorType === "user"
      && Boolean(opts.requestedByActorId)
      && opts.allowRunCoalescing === false
      && readNonEmptyString(enrichedContextSnapshot.annotationCommentId) !== null
      && readNonEmptyString(enrichedContextSnapshot.annotationReaction) === "question"
      && readNonEmptyString(enrichedContextSnapshot.annotationReactionUserId) === opts.requestedByActorId
      && readNonEmptyString(enrichedContextSnapshot.source) === "issue.document_annotation_reaction",
    );
    const hasIndependentConversationWakeCause = () => Boolean(
      wakeCommentId || opts.taskRetryRequestId || opts.approvalDecisionWake === true ||
      (reason === "onboarding_chat_greeting" && opts.manualUserWake === true
        && opts.requestedByActorType === "user" && source === "on_demand") ||
      hasInteractionContinuationWakeContext(enrichedContextSnapshot) ||
      reason === CHAT_COMPLETION_WAKE_REASON || isManualContextCompactionWake() ||
      isHumanAnnotationQuestionWake(),
    );
    // Keep each request's own server-derived origin, including coalesced wakes.
    // A run's merged context cannot establish which caller authored one receipt.
    // Overwrite caller-supplied nested context rather than trusting it.
    payload = withInteractionDeliveryOrigin(
      { ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: { ...enrichedContextSnapshot } },
      opts.requestedByActorType, opts.requestedByActorId, savedInteractionOrigin, opts.requestedByActorCompanyId,
    );
    let issueId =
      readNonEmptyString(enrichedContextSnapshot.issueId) ?? issueIdFromPayload;
    if (executionReconciliationWake && !issueId) return null;
    const durableRequest = opts.durableChatRequest;
    let taskRetryActorId: string | null = null;
    let taskRetryKeepsSession = false;
    let startRefused = false;
    let retryFreshWhy: Parameters<typeof noteRetryFreshReason>[1] = null;
    let personRetryQuestionSource: { sourceRunId: string; userId: string; automatic?: boolean; unstopped?: boolean } | undefined;
    delete enrichedContextSnapshot.boardMessageRetry;
    if (opts.taskRetryRequestId) {
      const [receipt] = await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, opts.taskRetryRequestId), eq(agentWakeupRequests.agentId, agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"),
        eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId ?? ""}`,
      ));
      const retry = readTaskRetryIntent(receipt?.payload);
      if (!receipt || retry?.generationId !== receipt.id || retry.canonicalIntentId || retry.queuedChatRequestId ||
          retry.actorId !== receipt.requestedByActorId) return null;
      const chatRetry = retry.chatActionId && durableRequest?.id === retry.chatActionId &&
        durableRequest.failedRunRetry?.failedRunId === retry.sourceRunId;
      if (retry.chatActionId ? !chatRetry :
          opts.requestedByActorType !== "user" || retry.actorId !== opts.requestedByActorId) return null;
      taskRetryActorId = retry.actorId;
      personRetryQuestionSource = { sourceRunId: retry.sourceRunId, userId: retry.actorId, automatic: Boolean(retry.initiatedBy) };
      // Fork: a restart's automatic Retry may keep the verified checkpoint. Other Retry policies
      // (including a person's own explicit reset) and the controller-only exemption stay as before.
      const source = { companyId: receipt.companyId, runId: retry.sourceRunId };
      if (retry.initiatedBy === "restart_recovery" && retry.restartWithoutSavedInput && !retry.wakeCommentIds?.length) {
        taskRetryKeepsSession = await nativeSessionKeepForSourceRun(db, source);
      }
      startRefused = await refusedStartKeepsSession(db, source);
      if (!taskRetryKeepsSession && !startRefused && (!retry.initiatedBy || !await nativeSessionUntouchedBySourceRun(db, source)))
        Object.assign(enrichedContextSnapshot, freshAfterUnfinishedRun(enrichedContextSnapshot)); // Fork: nobody asked for it.
      enrichedContextSnapshot.previousRunId = retry.sourceRunId;
      enrichedContextSnapshot.taskRetryRequestId = receipt.id;
      // Fork: a Retry that nobody pressed goes on in the same chain, and a chain with a stall in it ends without a person.
      if (retry.initiatedBy) Object.assign(enrichedContextSnapshot, await chainCountsAfter(db, receipt.companyId, retry.sourceRunId));
      if (retry.boardMessageOrigin) enrichedContextSnapshot.boardMessageRetry = true;
    }


    let agent = await getAgent(agentId);
    if (!agent) throw notFound("Agent not found");
    if (!personRetryQuestionSource && issueId && opts.requestedByActorType === "user" && opts.requestedByActorId) {
      const sourceRunId = await savedInputContinuationSource(db, { companyId: agent.companyId, issueId, context: enrichedContextSnapshot });
      if (sourceRunId) personRetryQuestionSource = { sourceRunId, userId: opts.requestedByActorId, unstopped: true };
    }
    // Mentions only annotate comments. Ignore legacy callers before creating
    // a run or deferred request; assignment and review have their own wakes.
    const isMentionOnlyWake =
      reason === "issue_comment_mentioned" ||
      enrichedContextSnapshot.wakeReason === "issue_comment_mentioned";
    if (isMentionOnlyWake) return null;

    const initialIssueId = issueId;
    const initialProjectId = readNonEmptyString(enrichedContextSnapshot.projectId);
    const prefetchedIssueIdForPauseHold =
      initialIssueId && isUuidLike(initialIssueId) ? initialIssueId : null;
    const directClaimHeartbeatPolicy = parseHeartbeatPolicy(agent);
    const isInteractiveDirectClaimCandidate = Boolean(
      // Shared ownership, warm affinity and reserved slots require the ordinary dispatch gate.
      // So does a person's own computer: that gate checks once more whose work it is.
      !localDispatch && serverRunLimit() === null && !isOwnComputerAgent(agent) &&
      prefetchedIssueIdForPauseHold &&
      opts.requestedByActorType === "user" &&
      Boolean(opts.requestedByActorId) &&
      (directClaimHeartbeatPolicy.maxDailyRuns ?? 0) <= 0 &&
      (directClaimHeartbeatPolicy.maxDailyCostCents ?? 0) <= 0 &&
      !durableRequest &&
      !opts.durableDotRequest &&
      !opts.durableMuseRequest &&
      !executionWaitRequestId &&
      !opts.failedRunId &&
      !opts.taskRetryRequestId &&
      !opts.queuedCommentInterruptId &&
      !opts.queuedCommentRequestId &&
      !executionReconciliationWake &&
      (source === "assignment" ||
        (source === "automation" &&
          (reason === "issue_commented" || reason === "issue_reopened_via_comment"))) &&
      !readNativeReviewAssignmentContext(enrichedContextSnapshot) &&
      !isAgentAwaitingSetup(agent) &&
      !options.beforeChatControlRecoveryCheck &&
      activeRunExecutions.size === 0,
    );
    const startWakeReadWave = () => Promise.all([
      getSchedulingSuppression(),
      opts.requestedByActorType === "user"
        ? Promise.resolve(null)
        : getWorktreeExecutionCutoff(),
      db
        .select({ status: companies.status })
        .from(companies)
        .where(eq(companies.id, agent.companyId))
        .then((rows) => rows[0] ?? null),
      resolveExplicitResumeSessionOverride(agent, payload, taskKey),
      !initialProjectId && initialIssueId
        ? (() => {
            const lookupIsUuid = isUuidLike(initialIssueId);
            const idMatch = lookupIsUuid
              ? or(
                  eq(issues.id, initialIssueId),
                  eq(issues.identifier, initialIssueId.toUpperCase()),
                )
              : eq(issues.identifier, initialIssueId.toUpperCase());
            return db
              .select({
                id: issues.id,
                projectId: issues.projectId,
                createdAt: issues.createdAt,
              })
              .from(issues)
              .where(and(eq(issues.companyId, agent.companyId), idMatch))
              .then((rows) => rows[0] ?? null);
          })()
        : Promise.resolve(null),
      initialIssueId ? instanceSettings.getExperimental() : Promise.resolve(null),
      getAgentInvokability(isAgentAwaitingSetup(agent) ? { ...agent, status: "idle" } : agent),
      prefetchedIssueIdForPauseHold
        ? treeControlSvc.getActivePauseHoldGate(agent.companyId, prefetchedIssueIdForPauseHold)
        : Promise.resolve(null),
      initialIssueId && initialProjectId
        ? budgets.getInvocationBlock(agent.companyId, agentId, {
            issueId: initialIssueId,
            projectId: initialProjectId,
          })
        : Promise.resolve(undefined),
      isInteractiveDirectClaimCandidate
        ? issuesSvc.listDependencyReadiness(agent.companyId, [prefetchedIssueIdForPauseHold!])
        : Promise.resolve(null),
      isInteractiveDirectClaimCandidate && agent.adapterType === "paperclip_runner"
        ? Promise.all([
            nativeCleanupHoldsAdmission(db, { companyId: agent.companyId, issueId: prefetchedIssueIdForPauseHold! }),
            findPendingPluginTaskLeaseCleanup(db, agent.companyId, prefetchedIssueIdForPauseHold!, agentId),
          ]).then(([nativeBlock, pluginCleanup]) => nativeBlock ?? (pluginCleanup ? "pending" : null))
        : Promise.resolve(null),
      isInteractiveDirectClaimCandidate
        ? canStartNewExternalBotWork(agent)
        : Promise.resolve(false),
      isInteractiveDirectClaimCandidate
        ? db
            .select({ id: budgetPolicies.id })
            .from(budgetPolicies)
            .where(
              and(
                eq(budgetPolicies.companyId, agent.companyId),
                eq(budgetPolicies.isActive, true),
                eq(budgetPolicies.metric, "attempted_runs"),
                sql`${budgetPolicies.amount} > 0`,
              ),
            )
            .limit(1)
            .then((rows) => rows.length > 0)
        : Promise.resolve(true),
      isInteractiveDirectClaimCandidate
        ? (refreshRunAdmission?.() ?? Promise.resolve())
        : Promise.resolve(),
    ]);

    // Overlap read-only wake prechecks with preflightIssueWake on the normal hot path
    // (no failedRunId retry or durable receipt replay).
    const canOverlapWakeReadWave = Boolean(
      issueId && !opts.failedRunId && !durableRequest && !opts.durableDotRequest && !opts.durableMuseRequest,
    );
    const overlappedWakeReadWave = canOverlapWakeReadWave ? startWakeReadWave() : null;
    overlappedWakeReadWave?.catch(() => {});

    if (issueId) {
      let deliveryHeld: boolean;
      let preflight: Awaited<ReturnType<typeof wakeQueue.preflightIssueWake>>;
      try {
        [deliveryHeld, preflight] = await Promise.all([
          hasAutomaticInteractionDeliveryHold(db, {
            companyId: agent.companyId, issueId, agentId, payload, context: enrichedContextSnapshot,
            actorType: opts.requestedByActorType, actorId: opts.requestedByActorId,
          }),
          wakeQueue.preflightIssueWake({
            companyId: agent.companyId,
            issueId,
            agentId: agent.id,
            reason,
            wakeReason: readNonEmptyString(enrichedContextSnapshot.wakeReason),
            requestedByActorId: opts.requestedByActorId,
            manualUserWake: opts.manualUserWake,
            taskRetryActorId,
            hasIndependentConversationWakeCause: hasIndependentConversationWakeCause(),
            annotationQuestionReaction: isHumanAnnotationQuestionWake(),
          }),
        ]);
      } catch (err) {
        if (overlappedWakeReadWave) await overlappedWakeReadWave.catch(() => {});
        throw err;
      }
      if (deliveryHeld || preflight.kind === "skipped") {
        if (overlappedWakeReadWave) await overlappedWakeReadWave.catch(() => {});
        // Fork: a wake after a refused delivery is not kept, but the end of an awaited task lets the refused run's record go on now.
        if (deliveryHeld && reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON) {
          const awaiting = { companyId: agent.companyId, issueId };
          await db.transaction(tx => continueAfterFinishedDependencies(tx as unknown as Db, awaiting));
        }
        return null;
      }
      if (preflight.onboardingCompletion) enrichedContextSnapshot.onboardingCompletion = true;
    }
    if (agent.adapterType === "paperclip_runner") {
      const oldConfig = parseObject(agent.adapterConfig);
      const nextConfig = normalizeLegacyRunnerProvider(oldConfig);
      if (nextConfig !== oldConfig) {
        await agentService(db).update(
          agent.id,
          { adapterConfig: nextConfig },
          {
            recordRevision: {
              source: "normalize_runner_provider",
              createdByAgentId: null,
              createdByUserId: null,
            },
          },
        );
        await logActivity(db, {
          companyId: agent.companyId,
          actorType: "system",
          actorId: "heartbeat",
          action: "agent.updated",
          entityType: "agent",
          entityId: agent.id,
          details: { provider: "codex", reason: "native_codex_provider" },
        });
        agent = (await getAgent(agentId))!;
      }
    }

    if (opts.failedRunId) {
      const failed = await getRun(opts.failedRunId, { includeExecutionEvidence: true });
      if (opts.requestedByActorType !== "user" || !opts.requestedByActorId ||
          reason !== "retry_failed_run" || source !== "on_demand" || triggerDetail !== "manual" ||
          !failed || failed.companyId !== agent.companyId || failed.agentId !== agentId ||
          !(await canRetryStoppedRun(db, failed)) ||
          (failed.nativeIssueId ?? readNonEmptyString(failed.contextSnapshot?.issueId)) !== issueId) {
        throw conflict("The selected failed run cannot be retried for this task.");
      }
      personRetryQuestionSource = { sourceRunId: failed.id, userId: opts.requestedByActorId };
      if (!activeRunExecutions.has(failed.id) && !adapterExecutionControls.has(failed.id)) {
        await sweepPendingCleanupLeases({ explicitRetry: {
          companyId: failed.companyId, runId: failed.id, actorId: opts.requestedByActorId,
        } });
      }
      if (isConversationAdapter(agent.adapterType) || agent.adapterType === "paperclip_runner") {
        enrichedContextSnapshot.previousRunId = failed.id;
        Object.assign(enrichedContextSnapshot, freshAfterUnfinishedRun(enrichedContextSnapshot)); // Fork: nobody asked for it.
      }
    }

    if (durableRequest) {
      assertDurableChatWakeupRequest(durableRequest, {
        agentId,
        companyId: agent.companyId,
        issueId,
        commentId: wakeCommentId ?? null,
        requestedByActorType: opts.requestedByActorType,
        requestedByActorId: opts.requestedByActorId,
      });
      opts = { ...opts, idempotencyKey: durableRequest.idempotencyKey };
    }
    if (
      Object.hasOwn(enrichedContextSnapshot, "chatFailedRunRetry") &&
      !durableRequest?.failedRunRetry
    ) {
      throw new FailedChatRunRetryAuthorizationError();
    }
    if (durableRequest?.failedRunRetry) {
      opts = { ...opts, allowRunCoalescing: false };
    }
    const dotRequest = opts.durableDotRequest;
    const museRequest = opts.durableMuseRequest;
    if (dotRequest && (durableRequest || museRequest || dotRequest.agentId !== agentId ||
        dotRequest.companyId !== agent.companyId || dotRequest.issueId !== issueId ||
        dotRequest.requestId !== payload?.dotRequestId || source !== "assignment" ||
        opts.requestedByActorType !== "agent" || opts.requestedByActorId !== agentId ||
        agent.adapterType !== "paperclip_runner" || !["openai_dot", "grok_bot"].includes(String(parseObject(agent.adapterConfig).provider)) ||
        opts.idempotencyKey !== dotRequest.idempotencyKey)) {
      throw conflict("Dot work request does not match its admission authority.");
    }
    if (museRequest && (durableRequest || dotRequest || museRequest.agentId !== agentId ||
        museRequest.companyId !== agent.companyId || museRequest.issueId !== issueId ||
        museRequest.requestId !== payload?.museRequestId || source !== "assignment" ||
        opts.requestedByActorType !== "agent" || opts.requestedByActorId !== agentId ||
        agent.adapterType !== "paperclip_runner" || !isMuseWireProvider(parseObject(agent.adapterConfig).provider) ||
        parseObject(agent.adapterConfig).museBindingId !== museRequest.bindingId ||
        !Number.isSafeInteger(museRequest.bindingGeneration) || museRequest.bindingGeneration < 1 ||
        payload?.museBindingId !== museRequest.bindingId || payload?.museBindingGeneration !== museRequest.bindingGeneration ||
        payload?.museRequestDigest !== museRequest.requestDigest || !/^sha256:[a-f0-9]{64}$/.test(museRequest.requestDigest) ||
        opts.idempotencyKey !== museRequest.idempotencyKey)) {
      throw conflict("Muse work request does not match its admission authority.");
    }
    const linkRequest = opts.durablePrimaryAgentLinkRequest;
    if (linkRequest && (durableRequest || dotRequest || museRequest || linkRequest.agentId !== agentId ||
        linkRequest.companyId !== agent.companyId || linkRequest.issueId !== issueId ||
        payload?.linkId !== linkRequest.linkId || payload?.messageId !== linkRequest.messageId ||
        source !== "automation" || reason !== PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON ||
        opts.requestedByActorType !== "system" || opts.idempotencyKey !== linkRequest.idempotencyKey)) {
      throw conflict("Primary agent link wake does not match its delivered message.");
    }
    const assertPrimaryAgentLinkAuthority = async (reader: Db) => {
      if (!linkRequest) return;
      const responsibleUserId = readNonEmptyString(linkRequest.responsibleUserId);
      if (!responsibleUserId) {
        throw conflict("Primary agent link wake has no responsible person.", { code: PRIMARY_AGENT_LINK_CODES.responsiblePersonMissing });
      }
      const [link] = await reader.select().from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId, linkRequest.companyId), eq(primaryAgentLinks.id, linkRequest.linkId),
      )).limit(1);
      if (!link || link.userId !== responsibleUserId) {
        throw conflict("Primary agent link wake names another person than the link.", { code: PRIMARY_AGENT_LINK_CODES.responsiblePersonMismatch });
      }
      if (link.primaryAgentId !== agentId) {
        throw conflict("Primary agent link wake names an agent that is no longer the link's primary agent.", { code: PRIMARY_AGENT_LINK_CODES.linkAgentMismatch });
      }
    };
    if (reason === PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON && !linkRequest) {
      throw conflict("Primary agent link wake has no responsible person.", { code: PRIMARY_AGENT_LINK_CODES.responsiblePersonMissing });
    }
    await assertPrimaryAgentLinkAuthority(db);
    if (linkRequest) {
      // Carry the validated server-owned person through issue-wake admission, whose own port reads context only.
      enrichedContextSnapshot.primaryAgentLinkResponsibleUserId = linkRequest.responsibleUserId;
      enrichedContextSnapshot.responsibleUserId = linkRequest.responsibleUserId;
    }
    const receiptRequest = durableRequest ?? dotRequest ?? museRequest ?? linkRequest;
    const durableReceiptFields = receiptRequest
      ? { id: receiptRequest.id, requestedAt: receiptRequest.requestedAt }
      : {};
    const existingDurableReceipt = async (queryDb: Db) => {
      if (!receiptRequest) return null;
      await assertPrimaryAgentLinkAuthority(queryDb);
      const receipt = await queryDb
        .select()
        .from(agentWakeupRequests)
        .where(and(
          eq(agentWakeupRequests.id, receiptRequest.id),
          // Fork: a link may only read receipts in the receiving company.
          linkRequest ? eq(agentWakeupRequests.companyId, linkRequest.companyId) : undefined,
        ))
        .limit(1)
        .then((rows) => rows[0] ?? null);
      if (receipt && durableRequest) assertDurableChatWakeupReceipt(durableRequest, receipt);
      if (receipt && dotRequest && (receipt.companyId !== dotRequest.companyId ||
          receipt.agentId !== dotRequest.agentId || receipt.source !== "assignment" ||
          receipt.requestedByActorType !== "agent" || receipt.requestedByActorId !== dotRequest.agentId ||
          receipt.idempotencyKey !== dotRequest.idempotencyKey || receipt.payload?.issueId !== dotRequest.issueId ||
          receipt.payload?.dotRequestId !== dotRequest.requestId)) {
        throw conflict("requestId was reused for another task.");
      }
      if (receipt && linkRequest && (receipt.companyId !== linkRequest.companyId ||
          receipt.agentId !== linkRequest.agentId || receipt.source !== "automation" ||
          receipt.idempotencyKey !== linkRequest.idempotencyKey || receipt.payload?.issueId !== linkRequest.issueId ||
          receipt.payload?.linkId !== linkRequest.linkId || receipt.payload?.messageId !== linkRequest.messageId)) {
        throw conflict("Primary agent link wake receipt was reused for another message.");
      }
      if (receipt && museRequest && (receipt.companyId !== museRequest.companyId ||
          receipt.agentId !== museRequest.agentId || receipt.source !== "assignment" ||
          receipt.requestedByActorType !== "agent" || receipt.requestedByActorId !== museRequest.agentId ||
          receipt.idempotencyKey !== museRequest.idempotencyKey || receipt.payload?.issueId !== museRequest.issueId ||
          receipt.payload?.museRequestId !== museRequest.requestId || receipt.payload?.museBindingId !== museRequest.bindingId ||
          receipt.payload?.museBindingGeneration !== museRequest.bindingGeneration || receipt.payload?.museRequestDigest !== museRequest.requestDigest)) {
        throw conflict("Request ID reused with changed input.");
      }
      if (receipt && durableRequest && receipt.status === "deferred_issue_execution" && !receipt.runId &&
          ((durableRequest.failedRunRetry && opts.taskRetryRequestId &&
            receipt.payload?.taskRetryRequestId === opts.taskRetryRequestId) ||
           (durableRequest.resumeDeferred && !durableRequest.failedRunRetry &&
            receipt.payload?.issueId === durableRequest.issueId &&
            queuedCommentIdsFromWakePayload(receipt.payload).includes(durableRequest.commentId)))) {
        // The live inbound owner or a bound Retry may reconsider the same saved receipt.
        // The issue lock, live chat authority and execution holds below still
        // decide whether it can dispatch; this never creates another wake.
        executionWaitRequestId = receipt.id;
        return null;
      }
      return receipt;
    };
    const priorReceipt = await existingDurableReceipt(db);
    if (priorReceipt) {
      // Replaying an admission receipt is not fresh authority to dispatch it.
      // The normal queue owns dispatch and its current execution-policy checks.
      return priorReceipt.runId ? getRun(priorReceipt.runId) : null;
    }

    const agentDebug = parseObject(parseObject(agent.runtimeConfig).debug);
    const runDebug = parseObject(enrichedContextSnapshot.debug);
    if (
      agentDebug.providerTrace === "raw" &&
      runDebug.providerTrace !== "raw"
    ) {
      enrichedContextSnapshot.debug = {
        ...runDebug,
        providerTrace: "raw",
      };
      enrichedContextSnapshot.providerTraceRequestedBy = `agent:${agent.id}:debug-setting`;
      enrichedContextSnapshot.providerTraceRequestSource =
        "agent_debug_setting";
    }

    // Automatic signals are replaceable; user input and interaction delivery
    // retain distinct durable receipts even when the same gate blocks them.
    const coalesceExecutionWait =
      opts.requestedByActorType === "system" &&
      opts.allowRunCoalescing !== false &&
      !receiptRequest &&
      !wakeCommentId &&
      queuedCommentIdsFromRunContext(enrichedContextSnapshot).length === 0 &&
      !isInteractionResolutionWakePayload(payload ?? {}) &&
      !hasInteractionContinuationWakeContext(enrichedContextSnapshot);
    const writeSkippedRequest = async (
      skipReason: string,
      patch: Partial<typeof agentWakeupRequests.$inferInsert> = {},
      waitCondition?: Record<string, unknown>,
    ): Promise<{ created: boolean; waitSaved?: boolean; requestId?: string }> => {
      opts.onSkip?.(skipReason);
      if (executionWaitRequestId) {
        const waitSaved = await writeDeferredExecutionWait(db, { companyId: agent.companyId, requestId: executionWaitRequestId }, {
          reason: skipReason, message: patch.error ?? (skipReason === "issue_tree_hold_active"
            ? "This task is paused. Resume it to send your saved message."
            : "Waiting for task execution to be enabled. Your message is saved."),
        });
        return { created: false, waitSaved };
      }
      const request = {
        ...durableReceiptFields,
        companyId: agent.companyId,
        agentId,
        source,
        triggerDetail,
        reason: skipReason,
        payload,
        status: "skipped",
        requestedByActorType: opts.requestedByActorType ?? null,
        requestedByActorId: opts.requestedByActorId ?? null,
        idempotencyKey: opts.idempotencyKey ?? null,
        finishedAt: new Date(),
        ...patch,
      };
      if (waitCondition && issueId && isUuidLike(issueId)) {
        const waitIssueId = issueId;
        return db.transaction(async (tx) => {
          await tx.execute(sql`select id from issues where id = ${waitIssueId} and company_id = ${agent.companyId} for update`);
          if (durableRequest) await notifyChatInboundWakeNotices(tx, {
            companyId: durableRequest.companyId, issueId: durableRequest.issueId,
          });
          return recordExecutionWait(tx as unknown as Db, {
            issueId: waitIssueId, request, condition: waitCondition, coalesce: coalesceExecutionWait,
          });
        });
      }
      if (durableRequest) {
        const [inserted] = await db.transaction(async tx => {
          await notifyChatInboundWakeNotices(tx, {
            companyId: durableRequest.companyId, issueId: durableRequest.issueId,
          });
          return tx.insert(agentWakeupRequests).values(request).returning({ id: agentWakeupRequests.id });
        });
        return { created: true, requestId: inserted!.id };
      }
      const [inserted] = await db.insert(agentWakeupRequests).values(request).returning({ id: agentWakeupRequests.id });
      return { created: true, requestId: inserted!.id };
    };
    const writeSkippedHeartbeatRequest = async (
      skipReason: string,
      details: Record<string, unknown>,
    ) => {
      await writeSkippedRequest(skipReason, {
        payload: {
          ...(payload ?? {}),
          heartbeatSkip: details,
        },
      });
    };

    // Work-intent outbox (invariant 4): a user's message refused by a
    // temporary hold is saved as a deferred intent that names the refusal and
    // the hold-release event that promotes it, never written as a terminal
    // skip. Promotion runs normal admission again, once.
    // A person's answer to the agent's own question is saved as their message is. Its wake can name no message of its own: it stays
    // bound to the message its card took up without presenting it again (question-response-delivery.ts).
    const isPersonAnswer = () => (opts.idempotencyKey ?? "").startsWith("question-response:");
    const isNewUserMessage = () => !executionWaitRequestId && !durableRequest && !!issueId && isUuidLike(issueId) &&
      opts.requestedByActorType === "user" && (!!wakeCommentId || isPersonAnswer());
    // The early holds use the release drain behind the task's latest run.
    const canSaveDeferredMessage = async () => {
      if (!isNewUserMessage()) return false;
      const [latest] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, agent.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))
        .limit(1);
      return Boolean(latest);
    };
    const publishQueuedCommentsUpdated = (issueId: string) => {
      publishLiveEvent({ companyId: agent.companyId, type: "issue.queued_comments.updated", payload: { issueId } });
    };
    const insertDeferredMessage = async (
      tx: Pick<Db, "insert" | "execute">, savedIssueId: string, refusal: string, message: string, details: Record<string, unknown>,
    ) => {
      const condition = deferredWorkIntentWait(refusal, `${message} Your message is saved.`, details);
      await notifyDeferredExecutionWork(tx, { companyId: agent.companyId }, savedIssueId);
      await tx.insert(agentWakeupRequests).values({
        companyId: agent.companyId, agentId, source, triggerDetail, reason,
        payload: withQueuedCommentIdsInWakePayload({
          ...payload, issueId: savedIssueId, [DEFERRED_WAKE_CONTEXT_KEY]: enrichedContextSnapshot, executionWait: condition,
        }, [...new Set([...queuedCommentIdsFromRunContext(enrichedContextSnapshot), ...(wakeCommentId ? [wakeCommentId] : [])])]),
        status: "deferred_issue_execution",
        requestedByActorType: opts.requestedByActorType ?? null,
        requestedByActorId: opts.requestedByActorId ?? null,
        idempotencyKey: opts.idempotencyKey ?? null,
      });
    };
    const saveDeferredMessage = async (refusal: string, message: string, details: Record<string, unknown> = {}) => {
      const savedIssueId = issueId!;
      await db.transaction(async tx => {
        await tx.execute(sql`select id from issues where id = ${savedIssueId} and company_id = ${agent.companyId} for update`);
        await insertDeferredMessage(tx, savedIssueId, refusal, message, details);
      });
      publishQueuedCommentsUpdated(savedIssueId);
      return new PersistedExecutionWaitRefusal(message, details);
    };

    const [
      schedulingSuppression,
      worktreeExecutionCutoff,
      company,
      explicitResumeSession,
      prefetchedResolvedIssue,
      prefetchedExperimentalSettings,
      invokability,
      prefetchedPauseHold,
      prefetchedBudgetBlock,
      prefetchedDirectClaimDependencyReadiness,
      prefetchedDirectClaimCleanupBlock,
      prefetchedDirectClaimExternalBotAllowed,
      prefetchedDirectClaimHasRunCapPolicy,
    ] = await (overlappedWakeReadWave ?? startWakeReadWave());

    // A task drain holds ADMISSION, not the request. The drain is a
    // process-local pre-restart hold, so a wake that arrives while it is
    // active still names real work that must run once the process comes
    // back: leave it in the durable queue and let the dispatch-side checks
    // (startNextQueuedRunForAgent / executeRun) keep it from starting until
    // the drain lifts or the restart clears it. Writing it as `skipped`
    // here dropped the wake permanently — an accepted plan whose
    // continuation wake landed mid-drain left its issue in `todo` with no
    // run and no path until a person noticed.
    if (
      schedulingSuppression.suppressed &&
      schedulingSuppression.reason !== "task_drain"
    ) {
      await writeSkippedHeartbeatRequest("heartbeat.scheduling_suppressed", {
        reason: schedulingSuppression.reason,
      });
      return null;
    }

    if (!company || company.status !== "active") {
      const companyStatus = company?.status ?? "missing";
      if (companyStatus === "paused" && admission?.onCompanyPaused) {
        admission.onCompanyPaused();
        return null;
      }
      if (opts.requestedByActorType === "user") {
        // A paused company is a temporary hold; an archived one is not.
        if (companyStatus === "paused" && (await canSaveDeferredMessage()))
          throw await saveDeferredMessage("company.inactive", "Company is not active", { status: companyStatus });
        throw conflict("Company is not active", { status: companyStatus });
      }
      await writeSkippedRequest("company.inactive", {
        error: `Wake suppressed because company status is ${companyStatus}`,
      }, { companyStatus });
      return null;
    }

    if (explicitResumeSession) {
      enrichedContextSnapshot.resumeFromRunId =
        explicitResumeSession.resumeFromRunId;
      enrichedContextSnapshot.resumeSessionDisplayId =
        explicitResumeSession.sessionDisplayId;
      enrichedContextSnapshot.resumeSessionParams =
        explicitResumeSession.sessionParams;
      if (
        !readNonEmptyString(enrichedContextSnapshot.issueId) &&
        explicitResumeSession.issueId
      ) {
        enrichedContextSnapshot.issueId = explicitResumeSession.issueId;
      }
      if (
        !readNonEmptyString(enrichedContextSnapshot.taskId) &&
        explicitResumeSession.taskId
      ) {
        enrichedContextSnapshot.taskId = explicitResumeSession.taskId;
      }
      if (
        !readNonEmptyString(enrichedContextSnapshot.taskKey) &&
        explicitResumeSession.taskKey
      ) {
        enrichedContextSnapshot.taskKey = explicitResumeSession.taskKey;
      }
      issueId = readNonEmptyString(enrichedContextSnapshot.issueId) ?? issueId;
    }
    const effectiveTaskKey =
      readNonEmptyString(enrichedContextSnapshot.taskKey) ?? taskKey;
    const hasTaskScope = Boolean(
      issueId ||
      readNonEmptyString(enrichedContextSnapshot.taskId) ||
      effectiveTaskKey,
    );
    const genericTimerWake = source === "timer" && !hasTaskScope && !wakeCommentId;
    // Old or direct timer producers cannot create a doomed taskless Runner
    // run. Explicit session restoration above can supply a real task scope.
    if (genericTimerWake && !supportsUnscopedTimerHeartbeat(agent)) {
      opts.onSkip?.("heartbeat.task_required");
      return null;
    }
    if (!hasTaskScope && !supportsUnscopedHeartbeat(agent)) {
      await writeSkippedHeartbeatRequest("heartbeat.task_required", {
        reason:
          "Paperclip Runner requires a task to run. Assign or open a task for this agent instead of starting a standalone heartbeat.",
        adapterType: agent.adapterType,
        source,
      });
      return null;
    }
    const resolveSessionBefore = async (tx: Pick<Db, "select">) =>
      explicitResumeSession?.sessionDisplayId ??
      resolveSessionBeforeForWakeup(agent, effectiveTaskKey, tx);
    let hasResolvablePriorSessionWorkspace: boolean | null = null;
    // Called inside admission's transaction: read on it, never on the shared pool.
    const resolveHasResolvablePriorSessionWorkspace = async (reader: Pick<Db, "select">) => {
      if (hasResolvablePriorSessionWorkspace !== null)
        return hasResolvablePriorSessionWorkspace;
      hasResolvablePriorSessionWorkspace = issueId
        ? await hasResolvablePriorSessionWorkspaceForWake({
            agent,
            contextSnapshot: enrichedContextSnapshot,
            taskKey: effectiveTaskKey,
            explicitResumeSession,
            reader,
          })
        : false;
      return hasResolvablePriorSessionWorkspace;
    };
    const continuationAttempt = readContinuationAttempt(
      enrichedContextSnapshot.livenessContinuationAttempt,
    );

    let projectId = readNonEmptyString(enrichedContextSnapshot.projectId);
    if (!projectId && issueId) {
      const resolvedIssue =
        issueId === initialIssueId && !initialProjectId
          ? prefetchedResolvedIssue
          : await (() => {
              const lookupIsUuid = isUuidLike(issueId);
              const idMatch = lookupIsUuid
                ? or(
                    eq(issues.id, issueId),
                    eq(issues.identifier, issueId.toUpperCase()),
                  )
                : eq(issues.identifier, issueId.toUpperCase());
              return db
                .select({
                  id: issues.id,
                  projectId: issues.projectId,
                  createdAt: issues.createdAt,
                })
                .from(issues)
                .where(and(eq(issues.companyId, agent.companyId), idMatch))
                .then((rows) => rows[0] ?? null);
            })();
      if (resolvedIssue) {
        if (
          worktreeExecutionCutoff &&
          resolvedIssue.createdAt < worktreeExecutionCutoff
        ) {
          await writeSkippedHeartbeatRequest(
            "heartbeat.worktree_execution_cutoff",
            {
              reason: "worktree_execution_cutoff",
              cutoff: worktreeExecutionCutoff.toISOString(),
              issueId: resolvedIssue.id,
            },
          );
          return null;
        }
        projectId = resolvedIssue.projectId ?? null;
        // Canonicalize context to the UUID so downstream lookups always use UUID
        if (resolvedIssue.id !== issueId) {
          issueId = resolvedIssue.id;
          enrichedContextSnapshot.issueId = issueId;
          if (readNonEmptyString(enrichedContextSnapshot.taskId)) {
            enrichedContextSnapshot.taskId = issueId;
          }
        }
      }
    }
    // Propagate projectId into context so resolveWorkspaceForRun can bind the
    // project workspace even when context.projectId wasn't set by the caller.
    if (projectId && !readNonEmptyString(enrichedContextSnapshot.projectId)) {
      enrichedContextSnapshot.projectId = projectId;
    }
    const experimentalSettings = issueId
      ? initialIssueId
        ? prefetchedExperimentalSettings
        : await instanceSettings.getExperimental()
      : null;
    const isolatedWorkspacesEnabled =
      experimentalSettings?.enableIsolatedWorkspaces === true;
    let operatorResponsibleUserId: string | null = opts.manualUserWake ? opts.requestedByActorId! : null;
    // Admission calls this inside its transaction: read on it, never on the shared pool.
    const resolveQueuedResponsibleUserId = async (issueContext: IssueAttributionSnapshot | null, reader?: Pick<Db, "select">) => {
      if (operatorResponsibleUserId) return operatorResponsibleUserId;
      const queuedResponsibleUserId =
        await resolveResponsibleUserIdForRunSeed({
          companyId: agent.companyId,
          contextSnapshot: enrichedContextSnapshot,
          issueContext,
          loadRoutineEnvContext: () =>
            getRoutineEnvForExecutionIssue(agent.companyId, issueContext, reader),
          requestedByActorType: opts.requestedByActorType ?? null,
          requestedByActorId: opts.requestedByActorId ?? null,
          source,
          triggerDetail,
          durablePrimaryAgentLinkRequest: linkRequest ?? null,
          reader,
        });
      if (!queuedResponsibleUserId) {
        throw new HttpError(
          422,
          "Unable to resolve responsible user for heartbeat run dispatch",
          {
            code: "responsible_user_unresolved",
            agentId,
            companyId: agent.companyId,
            issueId: issueId ?? null,
            source,
            triggerDetail,
            wakeReason: readNonEmptyString(
              enrichedContextSnapshot.wakeReason,
            ),
          },
        );
      }
      return queuedResponsibleUserId;
    };

    // This agent's work is done by one person's own computer: only that person's work may be queued
    // for it. The offer itself is checked again, for the paths that do not come through here.
    if (isOwnComputerAgent(agent)) {
      const [task] = issueId && isUuidLike(issueId)
        ? await db.select({ id: issues.id, parentId: issues.parentId, responsibleUserId: issues.responsibleUserId }).from(issues)
          .where(and(eq(issues.id, issueId), eq(issues.companyId, agent.companyId))) : [];
      const start = { payload, contextSnapshot: enrichedContextSnapshot };
      operatorResponsibleUserId ??= await ownerStartsTask(db, { agent, issueId: task?.id ?? null, ...start,
        actorType: opts.requestedByActorType ?? null, actorId: opts.requestedByActorId ?? null });
      const refusal = await refuseOwnComputerWake(db, { agent, issueId: task?.id ?? null,
        responsibleUserId: await resolveQueuedResponsibleUserId((task ?? null) as IssueAttributionSnapshot | null),
        identityCause: readNonEmptyString(enrichedContextSnapshot.executionIdentityCause),
        actorType: opts.requestedByActorType ?? null, actorId: opts.requestedByActorId ?? null, ...start });
      if (refusal) {
        const refusedAs = `own_computer.${refusal}`;
        // A message from outside is a request of its own each time, so it is saved and never counted on an earlier one.
        const fromOutside = await isFromOutside(db, agent.companyId, { ...start, actorId: opts.requestedByActorId });
        if (!executionWaitRequestId && !fromOutside && await countRepeatedRefusal(db, { companyId: agent.companyId, agentId, issueId: task?.id ?? null,
          reason: refusedAs, refusedReason: reason, actorType: opts.requestedByActorType ?? null, actorId: opts.requestedByActorId ?? null,
          interactionId: readNonEmptyString(payload?.interactionId) })) { opts.onSkip?.(refusedAs); return null; }
        await writeSkippedRequest(refusedAs, { payload: { ...(payload ?? {}), ...(issueId ? { issueId } : {}), refusedReason: reason,
          ...(fromOutside ? { [FROM_OUTSIDE]: true } : {}) } });
        return null;
      }
    }

    const budgetBlock =
      prefetchedBudgetBlock !== undefined &&
      issueId === initialIssueId &&
      projectId === initialProjectId
        ? prefetchedBudgetBlock
        : await budgets.getInvocationBlock(
            agent.companyId,
            agentId,
            {
              issueId,
              projectId,
            },
          );
    if (budgetBlock) {
      if (budgetBlock.cause === "company_paused" && admission?.onCompanyPaused) { admission.onCompanyPaused(); return null; }
      // A budget block that is not a reached hard stop is an explicit pause.
      if ((await canSaveDeferredMessage()) && !(await isBoardOwnedBudgetBlock(db, agent.companyId, budgetBlock)))
        throw await saveDeferredMessage("budget.blocked", budgetBlock.reason,
          { scopeType: budgetBlock.scopeType, scopeId: budgetBlock.scopeId });
      const wait = await writeSkippedRequest("budget.blocked", { error: budgetBlock.reason }, {
        scopeType: budgetBlock.scopeType, scopeId: budgetBlock.scopeId,
      });
      const details = { scopeType: budgetBlock.scopeType, scopeId: budgetBlock.scopeId,
        ...(wait.requestId ? { requestId: wait.requestId } : {}) };
      throw wait.waitSaved ? new PersistedExecutionWaitRefusal(budgetBlock.reason, details)
        : conflict(budgetBlock.reason, details);
    }

    if (!invokability.invokable) {
      if (invokability.reason === "paused" && admission?.onAgentPaused) { admission.onAgentPaused(); return null; }
      // Only a pause defers through the release drain (wake-queue policy); a
      // pending approval still fails a promoted wake, so it is not saved here.
      if (invokability.reason === "paused" && (await canSaveDeferredMessage()))
        throw await saveDeferredMessage("agent.not_invokable", invokability.message,
          { status: agent.status, reason: invokability.reason });
      let waitSaved = false;
      let refusalRequestId: string | undefined;
      if (opts.requestedByActorType !== "user" || executionWaitRequestId) {
        const wait = await writeSkippedRequest("agent.not_invokable", {
          error: invokability.message,
        }, { status: agent.status, reason: invokability.reason });
        waitSaved = wait.waitSaved === true;
        refusalRequestId = wait.requestId;
      }
      const details = { status: agent.status, reason: invokability.reason,
        invalidOrgChain: invokability.invalidOrgChain, ...invokability.details,
        ...(refusalRequestId ? { requestId: refusalRequestId } : {}) };
      throw waitSaved ? new PersistedExecutionWaitRefusal(invokability.message, details)
        : conflict(invokability.message, details);
    }

    const policy = parseHeartbeatPolicy(agent);

    if (source === "timer" && !policy.enabled) {
      await writeSkippedRequest("heartbeat.disabled", {}, { enabled: false });
      return null;
    }
    if (source !== "timer" && !policy.wakeOnDemand) {
      await writeSkippedRequest("heartbeat.wakeOnDemand.disabled", {}, { wakeOnDemand: false });
      return null;
    }

    if (
      policy.skipTimerWhenNoActionableWork &&
      genericTimerWake &&
      !(await hasActionableTimerWork(agent))
    ) {
      await writeSkippedHeartbeatRequest("heartbeat.timer.no_actionable_work", {
        reason:
          "No assigned todo or in_progress issue requires this agent before timer adapter invocation.",
      });
      await markTimerHeartbeatChecked(agentId, source);
      return null;
    }

    if (issueId) {
      const activePauseHold =
        issueId === prefetchedIssueIdForPauseHold
          ? prefetchedPauseHold
          : await treeControlSvc.getActivePauseHoldGate(
              agent.companyId,
              issueId,
            );
      if (activePauseHold) {
        // A resumed receipt is not a new interaction. This gate is shared by
        // pause release and recovery settlement, which can finish in either order.
        const treeHoldInteractionWake = !executionWaitRequestId &&
          await isVerifiedIssueTreeControlInteractionWake(db, {
            companyId: agent.companyId,
            issueId,
            agentId,
            contextSnapshot: enrichedContextSnapshot,
            requestedByActorType: opts.requestedByActorType,
            requestedByActorId: opts.requestedByActorId,
          });

        if (!treeHoldInteractionWake) {
          const wait = await writeSkippedRequest("issue_tree_hold_active", {}, {
            holdId: activePauseHold.holdId,
          });
          if (wait.created) await logActivity(db, {
            companyId: agent.companyId,
            actorType: "system",
            actorId: "system",
            agentId,
            runId: null,
            action: "issue.tree_hold_wakeup_deferred",
            entityType: "issue",
            entityId: issueId,
            details: {
              holdId: activePauseHold.holdId,
              rootIssueId: activePauseHold.rootIssueId,
              requestedReason: reason,
              source,
              triggerDetail,
              securityPrinciples: [
                "Complete Mediation",
                "Fail Securely",
                "Secure Defaults",
              ],
            },
          });
          return null;
        }

        enrichedContextSnapshot.treeHoldInteraction = true;
        enrichedContextSnapshot.activeTreeHold = {
          holdId: activePauseHold.holdId,
          rootIssueId: activePauseHold.rootIssueId,
          mode: activePauseHold.mode,
          reason: activePauseHold.reason,
          releasePolicy: activePauseHold.releasePolicy,
          interaction: true,
        };
      }
    }

    /**
     * A user's wake folded into a usage wait rechecks it now instead of at its
     * scheduled time. The recheck reads saved evidence only and holds the work
     * again, without provider work, while the same account is still limited.
     */
    const recheckUsageWaitOnReply = async <Run extends { id: string; status: string; scheduledRetryReason: string | null }>(run: Run | null) => {
      if (run?.status === "scheduled_retry" &&
        (run.scheduledRetryReason === PROVIDER_LIMIT_WAIT_RETRY_REASON || run.scheduledRetryReason === AI_CONNECTION_POOL_WAIT_RETRY_REASON) &&
        opts.requestedByActorType === "user") {
        await releaseProviderLimitWaits(db, {
          companyId: agent.companyId, runId: run.id, reason: "user_reply",
          ...(opts.requestedByActorId ? { actor: { actorType: "user" as const, actorId: opts.requestedByActorId } } : {}),
        }).catch((err: unknown) => logger.warn({ err, runId: run.id }, "failed to recheck a usage wait after a reply"));
      }
      return run;
    };

    if (issueId) {
      const agentNameKey = normalizeAgentNameKey(agent.name);

      const cancelledRunsToEmit: (typeof heartbeatRuns.$inferSelect)[] = [];
      let openingCapToStop: string | undefined;
      const issueActivityPublications: ActivityPublication[] = [];
      const issuePostCommitActions: IssuePostCommitAction[] = [];
      let incomingRequestedAt = receiptRequest?.requestedAt ?? wakeRequestedAt;
      let oldestPersonWake: typeof agentWakeupRequests.$inferSelect | undefined;
      let newlyQueuedRun: typeof heartbeatRuns.$inferSelect | null = null;
      const reportDeferred = opts.onDeferredIssueWake;
      const onReceiptSaved = reportDeferred ? () => afterTransactionCommit(reportDeferred) : undefined;
      let directClaimedRun: typeof heartbeatRuns.$inferSelect | null = null;
      const canDirectClaimInteractiveRun = Boolean(
        isInteractiveDirectClaimCandidate &&
        !isRunAdmissionClosed(agentId) &&
        !schedulingSuppression.suppressed &&
        issueId === prefetchedIssueIdForPauseHold &&
        prefetchedDirectClaimExternalBotAllowed === true &&
        !prefetchedDirectClaimCleanupBlock &&
        !prefetchedDirectClaimHasRunCapPolicy &&
        (prefetchedDirectClaimDependencyReadiness?.get(prefetchedIssueIdForPauseHold!)?.unresolvedBlockerCount ?? 0) === 0 &&
        activeRunExecutions.size === 0,
      );

      return recheckUsageWaitOnReply(await wakeQueue.admitIssueWake(
        {
          companyId: agent.companyId, issueId, durableChatRequest: durableRequest,
          async deferWhilePaused(tx, issue) {
            // This wake already passed preflight. Even the first message needs
            // a receipt: stranded-work recovery skips backlog and review tasks.
            if (receiptRequest || issue.assigneeAgentId !== agentId || !isNewUserMessage()) return false;
            await insertDeferredMessage(tx, issue.id, "company.inactive", "Company is not active", { status: "paused" });
            return true;
          },
        },
        async (tx, { lockedIssue, lockIssue, prepareRecovery }) => {
          let modelCorrection: PiChatModelRetrySelection | undefined;
          let restartCommentIds: string[] = [];
          let savedPerson: SavedDecision | null = null;
          let afterSessionHandback = false;
          let savedResultAnswerId: string | undefined, cameBackAnswerId: string | undefined, pausedAnswerId: string | undefined;
          if (executionWaitRequestId) {
            const [pending] = await tx.select().from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.id, executionWaitRequestId), eq(agentWakeupRequests.companyId, agent.companyId), notStopHeldAnswer,
              eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
              // A user message can join a queue originally created by a
              // system wake. Admission validates the saved user comment or board click.
              (opts.queuedCommentInterruptId ?? opts.queuedCommentRequestId) === executionWaitRequestId
                ? undefined : eq(agentWakeupRequests.requestedByActorType,
                    durableRequest ? opts.requestedByActorType ?? "" : "user"),
              opts.queuedCommentInterruptId === executionWaitRequestId
                ? sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt'->>'actorId' = ${opts.requestedByActorId ?? ""}`
                : opts.queuedCommentRequestId === executionWaitRequestId ? undefined
                  : eq(agentWakeupRequests.requestedByActorId, opts.requestedByActorId ?? ""),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
            ));
            // Fork: ask before anything below changes the receipt. A refusal must leave it as it was.
            if (pending && opts.stillAdmissible && !await opts.stillAdmissible(tx as unknown as Db)) return { kind: "deferred" as const };
            // A person can set the task aside between the look and this lock. The settled hold still finds
            // the receipt; only a confirmed Stop needs the predecessor named on it.
            if (pending && lockedIssue && opts.savedMessage && pending.id === opts.queuedCommentRequestId &&
                (lockedIssue.status === "blocked" || lockedIssue.status === "backlog")) {
              const { at, afterStopRunId } = opts.savedMessage;
              const decision = await messageWaitForPersonDecision(tx as unknown as Db, { companyId: pending.companyId, issueId }, at);
              if (decision) {
                await writeDeferredExecutionWait(tx as unknown as Db, { companyId: pending.companyId, requestId: pending.id },
                  { ...decision, ...(afterStopRunId ? { afterStopRunId } : {}) }, { publications: issueActivityPublications });
                return { kind: "deferred" as const };
              }
            }
            if (pending && lockedIssue && pending.requestedByActorType === "user" && !durableRequest && !opts.taskRetryRequestId && !opts.queuedCommentInterruptId
                && await savedMessageAwaitsEnvironment(tx as unknown as Db, agent.companyId, issueId, agentId)) return { kind: "deferred" as const };
            // The issue lock serializes cleanup callbacks and periodic workers.
            // An adopted, discarded, or edited receipt is no longer authority.
            const isAnnotationQuestionReceipt = isHumanAnnotationQuestionWake()
              && pending?.payload?.mutation === "annotation_reaction"
              && readNonEmptyString(pending.payload.annotationCommentId) === readNonEmptyString(enrichedContextSnapshot.annotationCommentId);
            // An execution wait without a named hold still needs ordinary
            // explicit-continuation admission and comment adoption below.
            const wait = parseObject(pending?.payload?.executionWait);
            // Fork: a person's answer whose start was put off behind a run that has given the task back.
            const isAnswerToStart = pending?.payload?.mutation === "interaction" && wait.reason === "wake_lost" &&
              pending.payload.interactionId === enrichedContextSnapshot.interactionId &&
              Boolean(await readQueuedInteractionResponse(tx as unknown as Db, agent.companyId, issueId, pending.payload));
            if (pending && lockedIssue && opts.queuedCommentRequestId === pending.id && pending.requestedByActorType === "user" &&
                wait.reason === "execution_recovery" && wait.recoveryActionId != null && pending.payload?.queuedCommentInterrupt == null
                // Fork: a message that came back from a start that fell or was stopped follows its own rule, also when that start left a hold.
                && !(typeof pending.payload?.crashStartReturned === "string" && await returnedMessageMayStart(tx as unknown as Db,
                  { id: pending.payload.crashStartReturned, companyId: agent.companyId }, issueId, pending))) {
              savedPerson = await heldPersonDecision(tx as unknown as Db, lockedIssue, pending);
              if (!savedPerson || pending.runId) return { kind: "deferred" as const };
              // An exhausted wait cannot authorize a run. Only the later owner
              // message can, as checked below against both committed receipts.
              if (savedPerson.kind === "comment" && savedPerson.sourceRunId &&
                  await savedCommentHandedBack(tx as unknown as Db, agent.companyId, issueId, pending.payload, wait.recoveryActionId)) {
                savedPerson = null;
              } else if (!await savedReceiptCurrent(tx as unknown as Db, lockedIssue, agentId, savedPerson)) {
                return { kind: "deferred" as const };
              }
            }
            // Fork: an answer to a card that waited for the server's own start after a crash. Ordinary admission decides, as for one given now.
            if (pending && !savedPerson && opts.queuedCommentRequestId === pending.id && !wakeCommentId && pending.requestedByActorId === opts.requestedByActorId
              && await answerCameBack(tx as unknown as Db, issueId, pending)) cameBackAnswerId = pending.id;
            else if (pending && opts.queuedCommentRequestId === pending.id && !wakeCommentId && isPersonAnswer()) {
              const answer = await readQueuedInteractionResponse(tx as unknown as Db, agent.companyId, issueId, pending.payload);
              if (pending.runId || pending.reason !== "issue_commented" || pending.requestedByActorType !== "user" || !pending.requestedByActorId ||
                pending.requestedByActorId !== opts.requestedByActorId || pending.idempotencyKey !== opts.idempotencyKey ||
                pending.idempotencyKey !== `question-response:${pending.payload?.interactionId}` || pending.payload?.queuedCommentInterrupt ||
                pending.payload?.interactionId !== enrichedContextSnapshot.interactionId || pending.payload?.interactionStatus !== "answered" ||
                enrichedContextSnapshot.interactionStatus !== "answered" || enrichedContextSnapshot.interactionKind !== "ask_user_questions" ||
                lockedIssue?.assigneeAgentId !== agentId || lockedIssue.assigneeUserId || ["done", "cancelled"].includes(lockedIssue.status) ||
                (isConversation(lockedIssue) && lockedIssue.conversationUserId !== pending.requestedByActorId) ||
                answer?.source.interactionKind !== "ask_user_questions" ||
                answer.comment.authorUserId !== pending.requestedByActorId) return { kind: "deferred" as const };
              if (!savedPerson && !answer.toolActionOutcome && !lockedIssue.executionRunId && !lockedIssue.checkoutRunId
                  && (wait.reason === "finalizing_saved_result" || wait.reason === "workspace_repair_required"))
                savedResultAnswerId = pending.id;
              else if (savedPerson?.kind !== "answer") return { kind: "deferred" as const };
            } else if (savedPerson?.kind === "answer") return { kind: "deferred" as const };
            if (!pending || (!savedResultAnswerId && !cameBackAnswerId && savedPerson?.kind !== "answer" && !opts.taskRetryRequestId && !isAnnotationQuestionReceipt && !isAnswerToStart && !(wakeCommentId && queuedCommentIdsFromWakePayload(pending.payload).includes(wakeCommentId)) &&
                // An answer's own saved receipt (a Pause saves it for the Resume) is its authority, as its interrupt's is.
                !((opts.queuedCommentInterruptId || isInteractionResolutionWakePayload(pending.payload ?? {})) &&
                  await readQueuedInteractionResponse(tx as unknown as Db, agent.companyId, issueId, pending.payload)))) {
              return { kind: "deferred" as const };
            }
            // Fork: the answer keeps its own wake, with its key: another pause or a Stop before its run begins finds it by that key.
            // So it does when it names the comment that had prompted the question.
            if (!savedPerson && !savedResultAnswerId && !opts.queuedCommentInterruptId && !opts.queuedCommentRequestId &&
                pending.idempotencyKey?.startsWith("question-response:")) pausedAnswerId = pending.id;
            // Fork: as in the release drain. A person's own "send now" works on the access of whoever pressed it.
            if (pending.payload?.[HANDED_ON_FOR] && !opts.queuedCommentInterruptId && !await worksOnTheirAccess(tx as unknown as Db, issueId, pending)) {
              await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(), error: NOT_ON_THEIR_ACCESS }).where(eq(agentWakeupRequests.id, pending.id));
              return skippedWake("handover_access_denied");
            }
            // Fork: by-id workers can race the task-wide drain. Only the
            // reauthorized live review may take this reserved dispatch slot.
            const selected = await pendingHeldReview(tx as unknown as Db, agent.companyId, issueId, agentId);
            if (selected && (selected !== pending.id || durableRequest?.id !== selected || !durableRequest.resumeDeferred)) {
              return { kind: "deferred" as const };
            }
            // Fork: a click on Interrupt is a newer request.
            if (!opts.queuedCommentInterruptId && await laterStatusHoldsReviewRequests(tx as unknown as Db, { companyId: agent.companyId, issueId }))
              return { kind: "deferred" as const };
            incomingRequestedAt = pending.requestedAt;
            if (opts.taskRetryRequestId && durableRequest?.failedRunRetry) {
              if (pending.id !== durableRequest.id || pending.payload?.taskRetryRequestId !== opts.taskRetryRequestId)
                return { kind: "deferred" as const };
              // The parent board Retry is checked separately below after the
              // connected conversation reauthorizes this exact child receipt.
            } else if (opts.taskRetryRequestId) {
              const retry = readTaskRetryIntent(pending.payload);
              if (pending.id !== opts.taskRetryRequestId || retry?.generationId !== pending.id || retry.chatActionId ||
                  retry.actorId !== opts.requestedByActorId || retry.sourceRunId !== enrichedContextSnapshot.previousRunId)
                return { kind: "deferred" as const };
              // A declined Retry stays saved, but never silently: name the gate
              // so the task explains it and a new click can replace this intent.
              const declineRetry = async (reason: string, message: string) => {
                await writeDeferredExecutionWait(tx as unknown as Db, { companyId: agent.companyId,
                  requestId: pending.id }, { reason, message }, { replace: true, publications: issueActivityPublications });
                logger.warn({ requestId: pending.id, issueId, reason }, "Task Retry could not start");
                return { kind: "deferred" as const };
              };
              if (!await taskRetryMutationAllowed(tx as unknown as Db, { companyId: agent.companyId, issueId,
                actorId: retry.actorId, actorSource: retry.actorSource }))
                return declineRetry("retry_authority_denied", "The user who requested Retry can no longer change this task.");
              if (lockedIssue?.originKind === "chat_channel" && !retry.initiatedBy && !retry.boardMessageOrigin && !retry.acceptedConfirmationOrigin) {
                const origin = await githubBoardRetryOrigin(tx as unknown as Db, { companyId: agent.companyId,
                  issueId, agentId, sourceRunId: retry.sourceRunId, actorId: retry.actorId });
                if (origin?.kind === "requester_mismatch") return declineRetry("github_review_requester_mismatch", GITHUB_REVIEW_REQUESTER_MISMATCH);
                if (origin?.kind === "unavailable") return declineRetry("github_review_source_unavailable", GITHUB_REVIEW_SOURCE_UNAVAILABLE);
                // Carry provenance, not a second delivery or an exact-run retry.
                if (origin) enrichedContextSnapshot.originIdentityContextId = origin.identityContextId;
              }
              if (!retry.initiatedBy && retry.strategy === "evaluate" && lockedIssue?.executionWorkspaceId &&
                  lockedIssue.assigneeAgentId === agentId && agent.adapterType === "paperclip_runner" &&
                  await deferRetryDuringSetupCleanup(tx, pending, { issueId, workspaceId: lockedIssue.executionWorkspaceId,
                    runId: retry.sourceRunId }, issueActivityPublications))
                return { kind: "deferred" as const };
              modelCorrection = retry.modelCorrection;
              if (retry.initiatedBy === "restart_recovery") {
                restartCommentIds = retry.wakeCommentIds ?? [];
                if (taskRetryKeepsSession && await restartHasSavedInput(tx, agent.companyId, issueId, pending.idempotencyKey)) {
                  taskRetryKeepsSession = false;
                  enrichedContextSnapshot.forceFreshSession = true;
                }
              }
              if (retry.boardMessageOrigin) {
                const origin = await readTaskRetryBoardMessageOrigin(tx as unknown as Db, { companyId: agent.companyId,
                  issueId, agentId, sourceRunId: retry.sourceRunId, actorId: retry.actorId });
                if (!origin || origin.commentId !== retry.boardMessageOrigin.commentId ||
                    origin.identityContextId !== retry.boardMessageOrigin.identityContextId)
                  return declineRetry("retry_source_changed", "The saved message this Retry continues has changed.");
              }
              if (retry.acceptedConfirmationOrigin) {
                const card = await readStrandedAcceptedConfirmation(tx as unknown as Db, {
                  companyId: agent.companyId,
                  issueId,
                  interactionId: retry.acceptedConfirmationOrigin.interactionId,
                  requiredResolvedByUserId: retry.acceptedConfirmationOrigin.resolvedByUserId,
                });
                if (!card || card.kind !== retry.acceptedConfirmationOrigin.interactionKind)
                  return declineRetry("retry_source_changed", "The accepted confirmation this Retry continues has already been applied or changed.");
                const wakeFields = buildAcceptedConfirmationWakeFields(card);
                payload = { ...payload, ...wakeFields.payload };
                Object.assign(enrichedContextSnapshot, wakeFields.contextSnapshot);
              }
            }
            if (opts.queuedCommentRequestId && !savedResultAnswerId && !cameBackAnswerId && savedPerson?.kind !== "answer") {
              const ids = await undeliveredLegacyUserCommentIds(tx as unknown as Db,
                agent.companyId, issueId, agentId, queuedCommentIdsFromWakePayload(pending.payload));
              if (!wakeCommentId || !ids.includes(wakeCommentId)) return { kind: "deferred" as const };
              pending.payload = withQueuedCommentIdsInWakePayload(parseObject(pending.payload), ids);
              await tx.update(agentWakeupRequests).set({ payload: pending.payload }).where(and(
                eq(agentWakeupRequests.id, pending.id), eq(agentWakeupRequests.companyId, agent.companyId),
              ));
            }
            // The oldest-first chat callback can deliver the same receipt as
            // the resolved-hold sweep, without a queuedCommentRequestId.
            if (lockedIssue && pending.requestedByActorType === "user" && wakeCommentId) {
              const session = await savedInputSessionDecision(tx as unknown as Db, lockedIssue, agentId, pending.payload, "admission", pending.id);
              if (session === "wait") return { kind: "deferred" as const };
              afterSessionHandback = session === "fresh";
            }
            if (savedPerson || savedResultAnswerId || cameBackAnswerId) {
              payload = { ...pending.payload };
              delete payload.executionWait;
            }
            if (!opts.queuedCommentInterruptId && !opts.queuedCommentRequestId && pending.payload?.manualUserWake === true) {
              // A persisted manual wake keeps its actor when an execution wait
              // resumes. The locked receipt above has revalidated that actor.
              payload = { ...payload, manualUserWake: true };
              operatorResponsibleUserId = opts.requestedByActorId!;
            }
            if (opts.queuedCommentInterruptId) {
              // The locked board receipt supplies execution authority even when
              // another user authored the messages. Dispatch revalidates the receipt.
              operatorResponsibleUserId = opts.requestedByActorId!;
            }
            if (opts.queuedCommentInterruptId || opts.queuedCommentRequestId) {
              // Edits/discards between the click and dispatch remain authoritative.
              Object.assign(enrichedContextSnapshot, withQueuedCommentIdsInRunContext(
                enrichedContextSnapshot, queuedCommentIdsFromWakePayload(pending.payload),
              ));
            }
          }
          let automaticParentRunId: string | null = null;
          if (
            source === "automation" &&
            opts.requestedByActorType === "system"
          ) {
            const nativeParent = await readChatControlNativeParent(
              tx as unknown as Db,
              { companyId: agent.companyId, issueId, agentId },
              opts.requestedByActorId ?? null,
            );
            const genericParent =
              !opts.requestedByActorId && reason === "issue_continuation_needed"
                ? readNonEmptyString(enrichedContextSnapshot.retryOfRunId)
                : null;
            automaticParentRunId =
              nativeParent.kind === "parent"
                ? nativeParent.runId
                : genericParent;
            if (automaticParentRunId) {
              const [parent] = await tx
                .select({
                  agentId: heartbeatRuns.agentId,
                  id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, issueId: heartbeatRuns.issueId,
                  scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
                  context: heartbeatRuns.contextSnapshot,
                })
                .from(heartbeatRuns)
                .where(
                  and(
                    eq(heartbeatRuns.companyId, agent.companyId),
                    eq(heartbeatRuns.id, automaticParentRunId),
                  ),
                )
                .limit(1);
              if (parent?.issueId === issueId && parent.agentId === agentId && await refuseCapRetry(tx as unknown as Db, parent))
                return skippedWake(CAP_START_REFUSED);
              if (
                parent &&
                (parseObject(parent.context).issueId ??
                  parseObject(parent.context).taskId) === issueId &&
                parent.agentId !== agentId
              )
                automaticParentRunId = null;
            }
            const proof =
              nativeParent.kind === "unresolved"
                ? { kind: "unresolved" as const }
                : automaticParentRunId
                  ? await readChatControlRecoveryStop(
                      tx as unknown as Db,
                      {
                        companyId: agent.companyId,
                        issueId,
                        agentId,
                        sourceRunId: automaticParentRunId,
                      },
                      true,
                    )
                  : { kind: "clear" as const };
            if (proof.kind !== "clear") {
              const skipReason = proof.kind === "stopped" ? CHAT_CONTROL_RECOVERY_STOP_CODE : CHAT_CONTROL_RECOVERY_UNRESOLVED_CODE;
              await tx
                .insert(agentWakeupRequests)
                .values({
                  companyId: agent.companyId,
                  agentId,
                  source,
                  triggerDetail,
                  reason: skipReason,
                  payload: { issueId },
                  status: "skipped",
                  requestedByActorType: "system",
                  requestedByActorId: opts.requestedByActorId ?? null,
                  idempotencyKey: opts.idempotencyKey ?? null,
                  finishedAt: new Date(),
                });
              return skippedWake(skipReason);
            }
            const statusRetryDispatch = opts.requestedByActorId ?? "";
            const statusRetryIntentId = statusRetryDispatch.startsWith("native-status-wake-dispatch:")
              ? statusRetryDispatch.slice("native-status-wake-dispatch:".length) : null;
            if (!executionWaitRequestId && statusRetryIntentId && isUuidLike(statusRetryIntentId) &&
                (await (await import("../native-runtime/native-status-retry-supersession.js")).nativeStatusRetryTakenOver(
                  tx as unknown as Db, { companyId: agent.companyId, issueId, agentId, intentId: statusRetryIntentId })
                || await (await import("../native-runtime/native-status-retry-supersession.js")).nativeStatusRetryStopped(tx as unknown as Db,
                  { companyId: agent.companyId, issueId, agentId, intentId: statusRetryIntentId, idempotencyKey: opts.idempotencyKey ?? null })
                || await (await import("../native-runtime/native-status-retry-supersession.js")).nativeStatusRetryRetired(tx as unknown as Db,
                  { companyId: agent.companyId, intentId: statusRetryIntentId }))) {
              await tx.insert(agentWakeupRequests).values({ companyId: agent.companyId, agentId, source, triggerDetail, reason,
                payload, status: "cancelled", error: "native_status_retry_superseded", requestedByActorType: "system",
                requestedByActorId: opts.requestedByActorId ?? null, idempotencyKey: opts.idempotencyKey ?? null, finishedAt: new Date() });
              return skippedWake("native_status_retry_superseded");
            }
          }

          const durableReceipt = await existingDurableReceipt(
            tx as unknown as Db,
          );
          if (durableReceipt)
            return { kind: "durable" as const, receipt: durableReceipt };
          const failedChatRetry = await authorizeFailedChatRunRetryWake(
            db,
            tx as unknown as Db,
            {
              phase: "admission",
              wakeupRequestId: durableRequest?.id ?? null,
              companyId: agent.companyId,
              agentId,
              issueId,
              contextSnapshot: enrichedContextSnapshot,
            },
          );
          if (
            failedChatRetry !== Boolean(durableRequest?.failedRunRetry) ||
            (failedChatRetry &&
              durableRequest?.failedRunRetry?.failedRunId !==
                readNonEmptyString(enrichedContextSnapshot.retryOfRunId))
          ) {
            throw new FailedChatRunRetryAuthorizationError();
          }
          if (durableRequest) {
            if (issueId !== durableRequest.issueId)
              throw new Error("chat_inbound_wakeup_binding_denied");
            await durableRequest.authorize(tx as unknown as Db);
            if (opts.taskRetryRequestId) {
              const [retryWake] = await tx.select().from(agentWakeupRequests).where(and(
                eq(agentWakeupRequests.companyId, agent.companyId), eq(agentWakeupRequests.id, opts.taskRetryRequestId),
                eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
              )).for("update");
              const retry = readTaskRetryIntent(retryWake?.payload);
              if (!failedChatRetry || retry?.chatActionId !== durableRequest.id ||
                  retry.actorId !== taskRetryActorId || retry.sourceRunId !== durableRequest.failedRunRetry?.failedRunId)
                throw new FailedChatRunRetryAuthorizationError();
              if (!await taskRetryMutationAllowed(tx as unknown as Db, { companyId: agent.companyId, issueId,
                actorId: retry.actorId, actorSource: retry.actorSource })) return { kind: "deferred" as const };
            }
          } else {
            if (
              source === "on_demand" &&
              triggerDetail === "manual" &&
              reason === "retry_failed_run"
            ) {
              // Generic Board retry does not carry server-authorized failed-run
              // lineage. Caller-supplied source/comment/retry markers cannot
              // restore it, including for a retired conversation generation.
              const [chatBinding] = await tx
                .select({ id: chatConversations.id })
                .from(chatConversations)
                .innerJoin(chatEndpoints, eq(chatEndpoints.id, chatConversations.endpointId))
                .where(
                  and(
                    eq(chatEndpoints.externalExecutionPolicy, "restricted"),
                    eq(chatConversations.companyId, agent.companyId),
                    eq(chatConversations.issueId, issueId),
                  ),
                )
                .limit(1);
              if (chatBinding) {
                throw conflict(
                  "Retry needs the exact failed chat request and current access. Send the request again in the current connected conversation.",
                  { code: "chat_failed_run_retry_requires_authorized_context" },
                );
              }
            }
            const [held] = await tx
              .select({ id: issues.id })
              .from(issues)
              .where(
                and(
                  eq(issues.id, issueId),
                  eq(issues.companyId, agent.companyId),
                  unadmittedChatWakeupCondition(issues.id, issues.companyId),
                ),
              )
              .limit(1);
            if (held) {
              throw conflict(
                "This task has external chat input that has not been admitted. Check the connection's Activity; let pending input finish, or restore access and send a new authorized message before starting the task.",
                { code: "chat_inbound_wakeup_unadmitted", issueId },
              );
            }
          }

          // Durable chat authorization can write through this transaction. A missing
          // row has no lock, so the later read can also see a newly inserted issue.
          const issue = durableRequest || !lockedIssue ? await lockIssue() : lockedIssue;

          if (!issue) {
            await tx.insert(agentWakeupRequests).values({
              ...durableReceiptFields,
              companyId: agent.companyId,
              agentId,
              source,
              triggerDetail,
              reason: "issue_execution_issue_not_found",
              payload,
              status: "skipped",
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
              finishedAt: new Date(),
            });
            return skippedWake("issue_execution_issue_not_found");
          }

          // The route's decision can predate a cancellation. A note alone doesn't start a cancelled task; Resume does.
          if (issue.status === "cancelled" && !receiptRequest && isNewUserMessage()) return skippedWake("issue_cancelled");

          // Fork: a person wrote to this task's holder, and the task was handed on before this start was saved. Whoever holds it now hears them.
          if (issue.assigneeAgentId !== agentId && isForTheHolder(opts.requestedByActorType, payload) && !isConversation(issue) &&
              !durableRequest && !executionWaitRequestId && !taskRetryActorId && !opts.issueStateGuard) {
            await tx.insert(agentWakeupRequests).values({ companyId: agent.companyId, agentId, source, triggerDetail, reason, payload: { ...payload, issueId: issue.id },
              status: "cancelled", error: KEPT_FOR_NEXT_HOLDER, requestedByActorType: "user", requestedByActorId: opts.requestedByActorId ?? null, idempotencyKey: opts.idempotencyKey ?? null, finishedAt: new Date() });
            if (issue.assigneeAgentId) await handOverWaitingStarts(tx as unknown as Db, { companyId: agent.companyId, issueId: issue.id, fromAgentId: null, toAgentId: issue.assigneeAgentId });
            return { kind: "deferred" as const };
          }
          // Fork: after a refusal the end of a blocker doesn't start the task, nor does the server's own repair of a review that nobody
          // has. The task is held again, before the next rule saves other starts: nothing else would show the person that it waits for them.
          const reviewPathLost = reason === ISSUE_REVIEW_PATH_LOST_WAKE_REASON;
          if ((reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON || reviewPathLost) && issue.assigneeAgentId === agentId && !issue.conversationAgentId &&
              (reviewPathLost ? ["in_review"] : ["blocked", "todo"]).includes(issue.status) && await refusedTextStands(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId })) {
            const blockedTransitionAt = await holdRefusedTaskAgain(tx as unknown as Db, issue, reviewPathLost ? "This task is in review and nobody has the review" : undefined);
            // With this row a saved intent of the status committer ends too. Without it that intent stays owed. It settles the end
            // of these blockers (issue-dependency-wakeups.ts), so it names them in the state that the task is in from now on.
            const blockerIssueIds = Array.isArray(payload?.blockerIssueIds) ? payload.blockerIssueIds.filter((id): id is string => typeof id === "string") : [];
            await tx.insert(agentWakeupRequests).values({ ...durableReceiptFields, companyId: agent.companyId, agentId, source, triggerDetail, reason: REFUSED_TEXT_STANDS_REASON, payload,
              status: "skipped", requestedByActorType: opts.requestedByActorType ?? null, requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: blockerIssueIds.length ? buildIssueBlockersResolvedWakeStateKey({ dependentIssueId: issue.id, blockerIssueIds, blockedTransitionAt }) : opts.idempotencyKey ?? null,
              requestedAt: new Date(), finishedAt: new Date() });
            return { kind: "skipped" as const, reason: REFUSED_TEXT_STANDS_REASON };
          }

          // Fork: only a person continues a task the provider refused. Any other start waits here for that person's turn.
          // A recovery continuation keeps its own record and asks again.
          if (issue.assigneeAgentId === agentId && !durableRequest &&
              !isPersonsStart(opts.requestedByActorType, reason, enrichedContextSnapshot.wakeReason) &&
              await refusedTaskAwaitsPerson(tx, issue)) {
            if (executionWaitRequestId || executionReconciliationWake) return { kind: "deferred" as const };
            await saveStartForPerson(tx as unknown as Db, {
              ...durableReceiptFields, companyId: agent.companyId, agentId, source, triggerDetail, reason,
              payload: withQueuedCommentIdsInWakePayload({ ...payload, issueId: issue.id, [DEFERRED_WAKE_CONTEXT_KEY]: enrichedContextSnapshot },
                [...new Set([...queuedCommentIdsFromRunContext(enrichedContextSnapshot), ...(wakeCommentId ? [wakeCommentId] : [])])]),
              requestedByActorType: opts.requestedByActorType ?? null, requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
            });
            onReceiptSaved?.();
            return { kind: "deferred" as const, admitted: true };
          }
          // Fork: recheck late comments, not confirmations or answers sharing the issue_commented reason. A blocked task has
          // saved its agent's note above; in review the refused text would start again.
          if (payload?.mutation === "comment" && opts.requestedByActorType === "agent" && issue.assigneeAgentId === agentId &&
              [reason, enrichedContextSnapshot.wakeReason].some(value => value === "issue_commented" || value === "issue_reopened_via_comment") &&
              await policyRefusalBlocksAgentComment(tx, issue)) {
            return { kind: "skipped" as const, reason: REFUSED_TEXT_STANDS_REASON };
          }
          // Fork: the hand-over's own start goes before the words that came with the task.
          if (source === "assignment" && issue.assigneeAgentId === agentId) {
            await wordsWaitBehindTheStart(tx as unknown as Db, { companyId: agent.companyId, issueId: issue.id, agentId });
          }

          // Completion can settle the conversation while admission is outside
          // the issue lock. Recheck the current state before persisting a wake.
          if (isHumanAnnotationQuestionWake() && isConversation(issue) && issue.conversationUserId !== opts.requestedByActorId) {
            return skippedWake("conversation_owner_required");
          }
          if (isWaitingConversation(issue) && !hasIndependentConversationWakeCause()) {
            return skippedWake("conversation_waiting");
          }

          if (taskRetryActorId) {
            assertTaskRetryConversationAllowed(issue, taskRetryActorId);
            if (await retireSupersededTaskRetry(tx as unknown as Db, {
              companyId: issue.companyId, issueId: issue.id, requestId: opts.taskRetryRequestId!,
              sourceRunId: readNonEmptyString(enrichedContextSnapshot.previousRunId)!,
            })) return { kind: "deferred" as const };
          }
          const [modelRetryChat] = modelCorrection ? await tx.select({ generation: issues.conversationSessionGeneration,
            overrides: issues.assigneeAdapterOverrides }).from(issues).where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id))) : [];
          if (modelCorrection && (modelRetryChat?.generation !== modelCorrection.sessionGeneration ||
              issue.conversationAgentId !== agentId || agent.adapterType !== "paperclip_runner" || agent.adapterConfig?.provider !== "pi_rpc")) {
            await writeDeferredExecutionWait(tx as unknown as Db, { companyId: issue.companyId, requestId: opts.taskRetryRequestId! },
              { reason: "retry_source_changed", message: "The chat or its provider changed before Retry could start." },
              { replace: true, publications: issueActivityPublications });
            return { kind: "deferred" as const };
          }
          const issueStateGuard = opts.issueStateGuard;
          const workspaceWait = issueStateGuard?.workspaceWait;
          if (workspaceWait && (workspaceWait.issueId !== issue.id || !await workspaceWait.stillNeeded(tx as unknown as Db))) {
            return skippedWake("workspace_wait_no_longer_needed");
          }
          // A holder may have appeared since the scheduler claimed the check.
          // Recheck both bindings under the issue lock, including finalization.
          const activeMonitorRun = issueStateGuard?.monitorNextCheckAt === undefined ? null
            : await tx.select({ id: issues.id }).from(issues).where(and(
              eq(issues.companyId, issue.companyId), eq(issues.id, issue.id),
              or(activeNativeMonitorRun(), monitorHeldByAnotherTask()),
            )).limit(1).then(rows => rows[0] ?? null);
          // Under the issue lock, so overlapping sweeps cannot both continue
          // the same run. A skipped, failed or cancelled wake is no successor.
          const successorRunId = issueStateGuard?.withoutSuccessorOfRunId;
          if (successorRunId && (
            await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.retryOfRunId, successorRunId),
            )).limit(1).then(rows => rows.length > 0) ||
            await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.companyId, issue.companyId),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
              sql`${agentWakeupRequests.payload}->>'retryOfRunId' = ${successorRunId}`,
              notInArray(agentWakeupRequests.status, ["skipped", "failed", "cancelled"]),
            )).limit(1).then(rows => rows.length > 0)
          )) return skippedWake("successor_already_exists");
          // Fork: a message that waited can start the task's next run before the run that a stalled turn owes. That
          // run goes on with the work, so the owed one is not started as well.
          const overtaken = issueStateGuard?.noRunAfterRunId !== undefined
            && await hasRunAfterStalledRun(tx as unknown as Db, issue.companyId, issue.id, issueStateGuard.noRunAfterRunId);
          if (
            issueStateGuard &&
            (overtaken ||
              !issueStateGuard.statuses.includes(issue.status) ||
              issue.assigneeAgentId !== issueStateGuard.assigneeAgentId ||
              (issueStateGuard.statusVersion !== undefined && issue.statusVersion !== issueStateGuard.statusVersion) ||
              (issueStateGuard.monitorNextCheckAt !== undefined && (
                activeMonitorRun !== null || issue.assigneeUserId !== null ||
                issue.monitorNextCheckAt?.toISOString() !== issueStateGuard.monitorNextCheckAt ||
                issue.monitorWakeRequestedAt?.toISOString() !== issueStateGuard.monitorWakeRequestedAt
              )))
          ) {
            // A deferred monitor retains its schedule; do not create a receipt
            // that could suppress its next admission attempt.
            if (issueStateGuard.monitorNextCheckAt !== undefined) return skippedWake("issue_state_guard_mismatch");
            // Fork: nor for a message that is saved already. Its own request stays and is the record of it, and it is asked about again.
            if (opts.queuedCommentRequestId) return skippedWake("issue_state_guard_mismatch");
            await tx.insert(agentWakeupRequests).values({
              ...durableReceiptFields,
              companyId: agent.companyId,
              agentId,
              source,
              triggerDetail,
              reason: "issue_state_guard_mismatch",
              payload: {
                ...(payload ?? {}),
                heartbeatSkip: {
                  reason:
                    "Issue status or assignee changed before the wake could be queued.",
                  issueId: issue.id,
                  expectedStatuses: issueStateGuard.statuses,
                  actualStatus: issue.status,
                  expectedAssigneeAgentId: issueStateGuard.assigneeAgentId,
                  actualAssigneeAgentId: issue.assigneeAgentId,
                },
              },
              status: "skipped",
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
              finishedAt: new Date(),
            });
            return skippedWake("issue_state_guard_mismatch");
          }

          if (opts.failedRunId) {
            // The issue lock makes double-clicks and network retries adopt the
            // same successor, including after it has already finished.
            // An adopted automatic run keeps its system wake reason. Its separate user
            // receipt identifies it even after release. A waiting click is already saved.
            const [receipt] = await tx.select({ runId: agentWakeupRequests.runId, status: agentWakeupRequests.status })
              .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, issue.companyId),
                eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.requestedByActorType, "user"),
                inArray(agentWakeupRequests.status, ["deferred_issue_execution", "coalesced"]),
                sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
                sql`${agentWakeupRequests.payload}->>'runDetailRetryOfRunId' = ${opts.failedRunId}`)).limit(1);
            if (receipt?.status === "deferred_issue_execution") return { kind: "deferred" as const, admitted: true };
            const [previousRetry] = await tx.select().from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, agentId),
              eq(heartbeatRuns.retryOfRunId, opts.failedRunId),
              or(sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'retry_failed_run'`,
                receipt?.runId ? eq(heartbeatRuns.id, receipt.runId) : undefined),
            )).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
            if (previousRetry) return { kind: "replayed" as const, run: previousRetry };
          }

          if (reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && await blockedAfterContinuation(tx as unknown as Db, issue)) return { kind: "skipped" as const, reason: "issue_blocked_after_continuation" };

          let reconciledSourceRunId: string | null = null;
          let keptCrash = false;
          delete enrichedContextSnapshot.requireSameSession;
          delete enrichedContextSnapshot.preTurnRetrySession;
          delete enrichedContextSnapshot.settledDependencyDecision;
          delete enrichedContextSnapshot.savedPersonDecision;
          // Fork: never inherit the automatic decision from an incoming wake.
          delete enrichedContextSnapshot.recordedContinuationDecision;
          let recordedDecision: Pick<SavedDecision, "status" | "statusVersion" | "lastStatusDecisionId"> | undefined;
          delete enrichedContextSnapshot.crashStatusVersion;
          delete enrichedContextSnapshot.crashStatusDecisionId;
          delete enrichedContextSnapshot.crashTaskStatus;
          let reconciledRecoveryActionId: string | null = null;
          let reconciledRestoreRetryCount: number | null = null;
          if (executionReconciliationWake) {
            const actionId = readNonEmptyString(
              enrichedContextSnapshot.recoveryActionId,
            );
            if (
              !actionId ||
              !isUuidLike(actionId) ||
              source !== "automation" ||
              triggerDetail !== "system" ||
              reason !== "issue_recovery_action_restored" ||
              opts.requestedByActorType !== "system" ||
              opts.requestedByActorId !== "execution-recovery" ||
              opts.idempotencyKey !== `execution-reconciliation:${actionId}` ||
              enrichedContextSnapshot.source !== "execution.reconciled" ||
              payload?.issueId !== issue.id ||
              payload?.recoveryActionId !== actionId ||
              issue.assigneeAgentId !== agentId ||
              ["done", "cancelled"].includes(issue.status)
            )
              return skippedWake("execution_reconciliation_wake_mismatch");

            // The issue lock serializes all admissions for this source. Validate
            // the durable operator decision, then reconcile a prior queue commit
            // before considering a new wake (including a now-terminal successor).
            const [action] = await tx
              .select()
              .from(issueRecoveryActions)
              .where(
                and(
                  eq(issueRecoveryActions.companyId, issue.companyId),
                  eq(issueRecoveryActions.sourceIssueId, issue.id),
                  eq(issueRecoveryActions.id, actionId),
                ),
              )
              .for("update");
            const decision = parseObject(
              action?.evidence.executionReconciliation,
            );
            const sourceRunId = readNonEmptyString(decision.runId);
            if (
              !action ||
              action.status !== "resolved" ||
              action.kind !== "active_run_watchdog" ||
              action.returnOwnerAgentId !== agentId ||
              !sourceRunId ||
              !isUuidLike(sourceRunId) ||
              decision.providerStopped !== true ||
              !["completed", "not_performed", "mixed"].includes(
                String(decision.actionOutcome),
              ) ||
              !readNonEmptyString(decision.outcomeEvidence) ||
              enrichedContextSnapshot.previousRunId !== sourceRunId ||
              enrichedContextSnapshot.retryOfRunId !== sourceRunId ||
              // Fresh unless the recorded continuation resumes the task's session.
              (enrichedContextSnapshot.forceFreshSession === true) === freshContinuationKeepsSession(action.evidence) ||
              !["pending", "delivered"].includes(
                String(action.evidence.continuationDelivery),
              )
            )
              return skippedWake("execution_reconciliation_decision_mismatch");

            const [existingWake] = await tx
              .select()
              .from(agentWakeupRequests)
              .where(
                and(
                  eq(agentWakeupRequests.companyId, issue.companyId),
                  eq(agentWakeupRequests.agentId, agentId),
                  eq(agentWakeupRequests.idempotencyKey, opts.idempotencyKey),
                  ne(agentWakeupRequests.status, "skipped"),
                ),
              )
              .orderBy(...wakeDispatchOrder)
              .limit(1);
            if (existingWake) {
              if (
                existingWake.payload?.issueId !== issue.id ||
                existingWake.payload?.recoveryActionId !== action.id ||
                existingWake.requestedByActorType !== "system" ||
                existingWake.requestedByActorId !== "execution-recovery" ||
                !existingWake.runId
              )
                return { kind: "deferred" as const };
              const [existingRun] = await tx
                .select()
                .from(heartbeatRuns)
                .where(
                  and(
                    eq(heartbeatRuns.companyId, issue.companyId),
                    eq(heartbeatRuns.agentId, agentId),
                    eq(heartbeatRuns.id, existingWake.runId),
                  ),
                );
              if (
                !existingRun ||
                existingRun.contextSnapshot?.issueId !== issue.id ||
                existingRun.contextSnapshot?.recoveryActionId !== action.id ||
                existingRun.contextSnapshot?.previousRunId !== sourceRunId
              )
                return { kind: "deferred" as const };
              return { kind: "replayed" as const, run: existingRun };
            }
            if (action.evidence.continuationDelivery !== "pending")
              return skippedWake("continuation_already_delivered");
            // Under the task lock: a fresh continuation is the task's next run
            // only while nothing else continued it. A run started since it was
            // recorded (active or already finished, from a person's Retry or
            // saved input) consumes it, and a task that moved to review gets none.
            keptCrash = requiresCrashResume(action.evidence);
            // Fork: only the recorded automatic carrier, never a person's own Retry or message.
            const fresh = parseObject(action.evidence.freshContinuation);
            const recorded = !keptCrash && fresh.delivery === "recorded";
            const released = parseObject(fresh.runnableMove ?? fresh.releasedDecision);
            const staleDecision = !continuationDecisionCurrent(issue, action.evidence) // Also when no saved conversation must go on.
              || recorded && (!["todo", "in_progress"].includes(issue.status) ||
                (fresh.releasedDecision !== undefined && (released.status !== issue.status ||
                  released.statusVersion !== issue.statusVersion || released.lastStatusDecisionId !== issue.lastStatusDecisionId)));
            const staleWriter = !keptCrash && !restartOwnsKeep(action.evidence) && freshContinuationKeepsSession(action.evidence) && !samePreTurnWriter(
              fresh.preTurnWriter,
              await preTurnRetrySession(tx, { companyId: issue.companyId, issueId: issue.id, agentId, runId: sourceRunId }, true));
            if (recorded) recordedDecision = { status: issue.status, statusVersion: issue.statusVersion,
              lastStatusDecisionId: issue.lastStatusDecisionId };
            // A run stood down before any work (a dispatch refusal or a
            // pre-dispatch resource wait) never continued it.
            const freshRecordedAt = readNonEmptyString(fresh.recordedAt);
            if (freshRecordedAt || staleDecision || staleWriter) {
              const [intervening] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
                eq(heartbeatRuns.companyId, issue.companyId), sql`${heartbeatRuns.id}::text <> ${sourceRunId}`,
                or(eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.issueId, issue.id),
                  sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}::text`),
                sql`not ${endedBeforeStartingWorkSql("heartbeat_runs")}`,
                sql`${heartbeatRuns.createdAt} >= ${freshRecordedAt}::timestamptz`)).limit(1);
              if (intervening || issue.status === "in_review" || staleDecision || staleWriter) {
                const skipReason = intervening ? "continuation_superseded" : staleWriter ? "session_changed" : staleDecision ? "task_changed" : "in_review";
                await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(
                  intervening ? { continuationDelivery: "delivered", continuationRunId: intervening.id, continuationSupersededByRun: true }
                    : { continuationDelivery: "invalidated", continuationInvalidatedReason: skipReason })}::jsonb` })
                  .where(and(eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.id, action.id)));
                await settleCoalescedFreshContinuationHolds(tx as unknown as Db, { companyId: issue.companyId, primaryId: action.id,
                  delivery: intervening ? "delivered" : "invalidated", continuationRunId: intervening?.id ?? null });
                return skippedWake(skipReason);
              }
            }
            const [reconciledRun] = await tx.select().from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, sourceRunId),
            ));
            if (decision.workspaceReconstruction) {
              await validateNativeWorkspaceReconstruction(tx as unknown as Db, {
                companyId: issue.companyId, issueId: issue.id, runId: sourceRunId, actionId,
              });
              reconciledRestoreRetryCount = executionFailureRetryCount(reconciledRun!);
              enrichedContextSnapshot.workspaceReconstructionActionId = action.id;
            }
            if (hasWorkspaceRestoreFailure(reconciledRun?.resultJson)) {
              if ((readNonEmptyString(decision.workspaceRepairEvidence)?.length ?? 0) < 20)
                return skippedWake("workspace_repair_evidence_missing");
              // Repair does not reset the remaining automatic retry budget.
              reconciledRestoreRetryCount = executionFailureRetryCount(reconciledRun!);
            }
            reconciledSourceRunId = sourceRunId;
            if (keptCrash) {
              if (!await crashSourceStillSaved(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
                agentId, runId: sourceRunId })) {
                await blockForProviderCrash(tx as unknown as Db, issue, action, sourceRunId, "session_changed", new Date());
                await settleCoalescedFreshContinuationHolds(tx as unknown as Db, { companyId: issue.companyId,
                  primaryId: action.id, delivery: "invalidated" });
                return skippedWake("session_changed");
              }
              // The task lock validated this watchdog's receipt. Carry it through checkout and final dispatch.
              enrichedContextSnapshot.crashStatusVersion = issue.statusVersion;
              enrichedContextSnapshot.crashStatusDecisionId = issue.lastStatusDecisionId;
              if (answersBlockedTask(action.evidence)) enrichedContextSnapshot.crashTaskStatus = "blocked";
            }
            if (enrichedContextSnapshot.recoveryActionId === action.id) reconciledRecoveryActionId = action.id;
          }

          let continuationWait: { reason: string; message: string } | null = null;
          const deferBlockedExecution = async (
            executionBlocker: Pick<NonNullable<Awaited<ReturnType<typeof getExecutionBlocker>>>, "recoveryActionId" | "cause" | "nextAction">,
          ) => {
            opts.issueStateGuard?.onExecutionDeferred?.(executionBlocker.cause, executionBlocker.recoveryActionId ?? null);
            const deferred = await recovery.defer({
              onReceiptSaved,
              existingRequestId: executionWaitRequestId,
              // Fork: a Retry has a resumer of its own.
              personAct: opts.requestedByActorType === "user" && !!opts.requestedByActorId && !wakeCommentId && !durableRequest
                && !hasInteractionContinuationWakeContext(enrichedContextSnapshot) && !opts.taskRetryRequestId && !opts.failedRunId
                && !isManualContextCompactionWake() && !!executionBlocker.recoveryActionId
                && NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.some(cause => cause === executionBlocker.cause)
                && await keepsPersonAct(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId, userId: opts.requestedByActorId,
                  reason, approvalId: payload?.approvalId }),
              commentId: wakeCommentId,
              contextSnapshot: enrichedContextSnapshot,
              condition: { recoveryActionId: executionBlocker.recoveryActionId, ...(continuationWait ?? unnamedExecutionWait(executionBlocker.recoveryActionId)) },
              nextAction: executionBlocker.nextAction,
              coalesce: coalesceExecutionWait,
              publications: issueActivityPublications,
              request: {
                requestedAt: incomingRequestedAt, ...durableReceiptFields, agentId, source, triggerDetail, reason, payload,
                requestedByActorType: opts.requestedByActorType ?? null,
                requestedByActorId: opts.requestedByActorId ?? null,
                idempotencyKey: opts.idempotencyKey ?? null,
              },
            });
            // The hourly back-off paces only Paperclip's own attempts: once the
            // person's own message or Retry is saved, its backed-off task continues now.
            if (opts.requestedByActorType === "user") {
              await continueBackedOffTaskForPersonInput(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id });
            }
            // Fork: this wake is not kept. The held run's own continuation takes its place.
            if (reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON) {
              await continueAfterFinishedDependencies(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id });
            }
            return deferred;
          };
          const explicitContinuationRunId = randomUUID();
          const recovery = await prepareRecovery({
            agentId, actorType: taskRetryActorId ? "user" : opts.requestedByActorType, actorId: taskRetryActorId ?? opts.requestedByActorId,
            requestedByActorType: opts.requestedByActorType, requestedByActorId: opts.requestedByActorId,
            reason: taskRetryActorId ? "task_retry" : durableRequest && !failedChatRetry ? "issue_commented"
              // Fork: a message saved while a run worked keeps its own reason in its context.
              : executionWaitRequestId && reason === "issue_execution_deferred" ? readNonEmptyString(enrichedContextSnapshot.wakeReason) ?? reason : reason,
            commentId: wakeCommentId ?? null, failedRunId: opts.failedRunId, successorRunId: explicitContinuationRunId,
            queuedCommentInterruptId: opts.queuedCommentInterruptId,
            queuedCommentRequestId: savedResultAnswerId || cameBackAnswerId ? undefined : opts.queuedCommentRequestId,
            resumingSavedResultAnswer: Boolean(savedResultAnswerId), answerCameBack: Boolean(cameBackAnswerId),
            newConversation: opts.requestedByActorType === "user" && !opts.taskRetryRequestId && opts.contextSnapshot?.forceFreshSession === true,
            taskRetryRequestId: opts.taskRetryRequestId,
            ...(durableRequest?.resumeDeferred && !failedChatRetry ? { durableChatRequest: durableRequest } : {}),
            interactionPayload: payload,
            reconciliation: reconciledSourceRunId && reconciledRecoveryActionId ? {
              sourceRunId: reconciledSourceRunId, actionId: reconciledRecoveryActionId,
            } : undefined,
          });
          const { blocker: executionBlocker, ownsReconstruction: ownsReconstructionContinuation } = recovery;
          const continuationHold = () => executionBlocker ?? {
            recoveryActionId: null, cause: "native_continuation_requires_reconciliation" as const, nextAction: (continuationWait ?? unnamedExecutionWait(null)).message,
          };
          // Only system continuation wakes (sweeps, monitors, timers) reach
          // the fresh-continuation fallback. A person's Retry, message or
          // queued send keeps its own exact admission; the disposition worker
          // settles the hold through the same fallback, and the saved input
          // then continues the task.
          const systemWake = opts.requestedByActorType !== "user" && !taskRetryActorId && !wakeCommentId
            && !durableRequest && !opts.queuedCommentInterruptId && !opts.queuedCommentRequestId && !opts.failedRunId
            && !executionReconciliationWake;
          const shouldRearmFreshContinuation = Boolean(
            opts.requestedByActorType === "user" || taskRetryActorId || wakeCommentId,
          );
          // A maintenance run cannot deliver task work. Check its recovery owner
          // before locking a pending continuation for delivery.
          const maintenance = submitsNoTaskOpening(enrichedContextSnapshot);
          const shouldCheckUndeliveredContinuation = !systemWake && !executionReconciliationWake && !executionBlocker;
          const readPending = () => undeliveredContinuation(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId });
          const [, readyContinuation] = await Promise.all([
            shouldRearmFreshContinuation
              ? rearmLimitReachedFreshContinuationChecks(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id })
              : null,
            shouldCheckUndeliveredContinuation && !maintenance ? readPending() : null,
          ]);
          if ((systemWake || maintenance) && await recoveryOwnsAutomaticWake(tx as unknown as Db,
              issue.companyId, issue.id, agentId, maintenance || !executionBlocker)) {
            if (isManualContextCompactionWake()) throw new ContextCompactionError("agent_busy",
              "Available when the agent finishes recovering this task.");
            await tx.insert(agentWakeupRequests).values({
              ...durableReceiptFields, companyId: agent.companyId, agentId, source, triggerDetail,
              reason: "issue_continuation_pending", payload, status: "skipped",
              requestedByActorType: opts.requestedByActorType ?? null, requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null, finishedAt: new Date(),
            });
            return skippedWake("issue_continuation_pending");
          }
          const pendingContinuation = maintenance && shouldCheckUndeliveredContinuation ? await readPending() : readyContinuation;
          // Run detail names one failed run. Never substitute another run's crash decision.
          const continuationToDeliver = pendingContinuation?.requireSameSession && opts.failedRunId &&
            opts.failedRunId !== pendingContinuation.sourceRunId ? null : pendingContinuation;
          const ownContext = { ...enrichedContextSnapshot };
          if (continuationToDeliver) {
            Object.assign(enrichedContextSnapshot, undeliveredContinuationContext(continuationToDeliver, enrichedContextSnapshot));
            // Move Forward and run-detail Retry both request fresh implicitly. Never withdraw /new.
            if (continuationToDeliver.requireSameSession && (opts.taskRetryRequestId || opts.failedRunId) && !failedChatRetry
              && personRetryQuestionSource && [continuationToDeliver.sourceRunId, continuationToDeliver.cancelledRunId].includes(personRetryQuestionSource.sourceRunId) && opts.contextSnapshot?.forceFreshSession !== true)
              delete enrichedContextSnapshot.forceFreshSession;
            const explicitReset = opts.requestedByActorType === "user" && !opts.taskRetryRequestId && opts.contextSnapshot?.forceFreshSession === true;
            keptCrash = continuationToDeliver.requireSameSession === true && !explicitReset;
          }
          if (keptCrash) enrichedContextSnapshot.requireSameSession = true;
          // Fork: recheck while holding the task lock. A message or Retry
          // parked since settlement cannot inherit a no-input keep. Leave
          // receipt adoption and the separate exact crash policy unchanged.
          const deliveryId = reconciledRecoveryActionId ?? continuationToDeliver?.recoveryActionId;
          if (!keptCrash && deliveryId && enrichedContextSnapshot.forceFreshSession !== true) {
            const [waiting] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
              .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, issue.companyId),
                eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.id, deliveryId),
                sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,delivery}' = 'recorded'`,
                // An ordinary lease or handover keep never required an empty queue.
                or(sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,restartWithoutSavedInput}' = 'true'`,
                  sql`${issueRecoveryActions.evidence}#>'{freshContinuation,keptCheckpoint}' is not null`)))
              .where(waitingPersonReceipt(issue.companyId, issue.id)).limit(1);
            if (waiting) enrichedContextSnapshot.forceFreshSession = true;
          }
          // Fork: a task held because its last automatic run stalled goes on only with a person's message or Retry. Every other
          // wake is saved.
          const heldAfterStalls = opts.requestedByActorType !== "user" && !taskRetryActorId && agentId === issue.assigneeAgentId
            ? await heldAfterSecondStall(tx as unknown as Db, issue.companyId, issue.id) : null;
          if (heldAfterStalls) return deferBlockedExecution({ recoveryActionId: null, cause: STALLED_CONVERSATION_KEPT, nextAction: heldAfterStalls });
          // The cancelled run can release the task just before its file hold becomes
          // visible. Keep the new comment on the ordinary deferred queue during that
          // gap: it is still returnable by Stop, not yet a new turn to cancel.
          if (!executionWaitRequestId && !durableRequest && wakeCommentId && reason === "issue_commented"
              && opts.requestedByActorType === "user" && !opts.queuedCommentInterruptId
              && !opts.taskRetryRequestId && agent.adapterType === "paperclip_runner") {
            // A late wake of a comment already returned by Stop isn't fresh input.
            // Look by comment ID, not by wake time or the newest run's identity.
            const [returned] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.nativeIssueId, issue.id),
              eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.resultJson}#>'{personStop,returned}' ? ${wakeCommentId}::text
                and ${heartbeatRuns.resultJson}->'treeHoldTurnStop' is null`)).limit(1);
            if (returned) {
              await tx.insert(agentWakeupRequests).values({
                ...durableReceiptFields, companyId: issue.companyId, agentId, source, triggerDetail, reason, payload,
                status: "cancelled", finishedAt: new Date(), requestedByActorType: "user",
                requestedByActorId: opts.requestedByActorId ?? null, idempotencyKey: opts.idempotencyKey ?? null,
              });
              return skippedWake("message_returned_by_stop");
            }
            if (!executionBlocker) {
              const [ending] = await tx.execute<{ id: string }>(sql`select last_run.id from (
                select id, status, result_json from heartbeat_runs where company_id = ${issue.companyId}
                  and native_issue_id = ${issue.id} and agent_id = ${agentId}
                order by created_at desc, id desc limit 1
              ) last_run join native_run_finalizations f on f.run_id = last_run.id
                where last_run.status in ('running','cancelled') and last_run.result_json#>>'{personStop,lastPressedAt}' is not null
                  and last_run.result_json->'firstTurnDispatchCommitted' is null and last_run.result_json->'startupCancellation' is not null
                  and f.phase = 'observed' and f.lease_owner is not null and f.result_id is null`);
              if (ending) return deferBlockedExecution(continuationHold());
            }
          }
          const busyRecovery = await recovery.checkBusyAdmission();
          if (busyRecovery.wait) continuationWait = busyRecovery.wait;
          if (busyRecovery.kind === "blocked") {
            // A hold left by an unfinished run never refuses an ordinary
            // continuation: unless its cause is the person's, the fallback
            // settles it in this transaction and this wake becomes the fresh
            // continuation from the task's saved work.
            // Agent Chat conversations keep their own owner-bound continuation.
            // Fork: the end of an awaited task is the system's signal, whoever ended it.
            const awaitedTaskEnded = reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && source === "automation" && triggerDetail === "system"
              && !wakeCommentId && !taskRetryActorId;
            const freshSourceRunId = (systemWake || awaitedTaskEnded) && executionBlocker?.recoveryActionId && executionBlocker.runId
              && !issue.conversationAgentId ? executionBlocker.runId : null;
            // The continuation is recorded as pending and owned by the
            // execution-continuation worker until a run for it exists: a later
            // gate (daily limit, slots, pause, budget), a skip or a crash can
            // never consume it. This system wake is coalesced into it.
            const fresh = freshSourceRunId ? await continueFreshInTransaction(tx as unknown as Db, {
              companyId: issue.companyId, runId: freshSourceRunId, trigger: "continuation_wake", delivery: "record" }) : null;
            if (fresh?.kind === "person_owned" && fresh.reason === CAP_START_REFUSED) return skippedWake(CAP_START_REFUSED);
            if (fresh?.kind !== "continued" && fresh?.kind !== "already_continued") {
              // R53: a save the workspace's Git state refuses clears only by a
              // Retry, which continues from the last saved state. A person's
              // comment it holds asks for that Retry, for its author, once this
              // saved wait commits; the Retry's own admission still decides.
              const holdRunId = executionBlocker?.runId;
              const commenterId = opts.requestedByActorType === "user" ? opts.requestedByActorId : null;
              const resumeRetry = dependencies.resumeTaskRetry;
              if (wakeCommentId && commenterId && holdRunId && resumeRetry && !taskRetryActorId &&
                  reason === "issue_commented" && PERSON_COMMENT_RETRY_WAITS.has(busyRecovery.wait?.reason ?? "")) {
                const scope = { companyId: issue.companyId, issueId: issue.id, userId: commenterId,
                  commentId: wakeCommentId, holdRunId };
                afterTransactionCommit(() => void requestPersonCommentRetry({ db, ...scope, resume: resumeRetry })
                  .then(outcome => logger.info({ ...scope, ...outcome }, "person comment on an export-repair hold"),
                    error => logger.warn({ ...scope, err: error }, "person comment could not request the Retry")));
              }
              return deferBlockedExecution(continuationHold());
            }
            return skippedWake("fresh_continuation_owns_wake");
          }


          if (
            worktreeExecutionCutoff &&
            issue.createdAt < worktreeExecutionCutoff
          ) {
            await tx.insert(agentWakeupRequests).values({
              ...durableReceiptFields,
              companyId: agent.companyId,
              agentId,
              source,
              triggerDetail,
              reason: "heartbeat.worktree_execution_cutoff",
              payload: {
                ...(payload ?? {}),
                heartbeatSkip: {
                  reason: "worktree_execution_cutoff",
                  cutoff: worktreeExecutionCutoff.toISOString(),
                  issueId: issue.id,
                },
              },
              status: "skipped",
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
              finishedAt: new Date(),
            });
            return skippedWake("heartbeat.worktree_execution_cutoff");
          }

          const cancelStaleScheduledRetry = async (
            scheduledRun: typeof heartbeatRuns.$inferSelect,
          ) => {
            const issueCancelled = issue.status === "cancelled";
            // The same task lock serializes incoming work with promotion and
            // queued claim. Withdraw the unstarted cap run before admitting the
            // input normally, rather than merging it with a disposable attempt.
            const cap = beforeCapTurn(scheduledRun) && !issueCancelled && scheduledRun.agentId === issue.assigneeAgentId;
            if (cap) {
              const [current] = await tx.select().from(heartbeatRuns).where(and(
                eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, scheduledRun.id),
                eq(heartbeatRuns.issueId, issue.id), inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"]),
              )).for("update");
              if (!current || !beforeCapTurn(current)) return false;
              const result = await capStart(tx as unknown as Db, current, "input", issueActivityPublications);
              if (result === "stopping") {
                // Retry fenced this opening and saved its receipt atomically.
                // Its admission completes that Stop, not a later person's Stop.
                if (current.status === "running" && parseObject(current.resultJson?.startupCancellation).errorCode === CAP_START_REFUSED)
                  openingCapToStop = current.id;
                return false;
              }
              if (result === "restored") Object.assign(issue, await lockIssue());
              if (current.status === "running") {
                openingCapToStop = current.id;
                return false;
              }
              scheduledRun = current;
            } else if (scheduledRun.status !== "scheduled_retry" ||
              (scheduledRun.agentId === issue.assigneeAgentId && !issueCancelled)) return false;

            const now = new Date();
            const reason = cap ? CAP_START_MESSAGE : issueCancelled
              ? "Cancelled because the issue was cancelled before the scheduled retry became due"
              : "Cancelled because the issue was reassigned before the scheduled retry became due";
            await notifyInstructionCollection(tx, { companyId: scheduledRun.companyId, runId: scheduledRun.id });
            await notifyExternalAgentSettlement(tx, { companyId: scheduledRun.companyId, runId: scheduledRun.id });
            await notifyCancelledWorkspacePreservation(tx, { companyId: scheduledRun.companyId, runId: scheduledRun.id });
            await notifyUnsafeWorkspaceExportRunChange(tx, scheduledRun);
            await notifyScheduledRetryCancellation(tx, { companyId: scheduledRun.companyId, runId: scheduledRun.id });
            await notifyChatRunMilestones(tx, { companyId: scheduledRun.companyId, issueId: issue.id });
            const cancelled = await tx
              .update(heartbeatRuns)
              .set({
                status: "cancelled",
                finishedAt: now,
                error: reason,
                errorCode: issueCancelled
                  ? "issue_cancelled"
                  : cap ? CAP_START_REFUSED : "issue_reassigned",
                updatedAt: now,
              })
              .where(
                and(
                  eq(heartbeatRuns.id, scheduledRun.id),
                  eq(heartbeatRuns.status, scheduledRun.status),
                ),
              )
              .returning()
              .then((rows) => rows[0] ?? null);

            if (!cancelled) return false;

            if (scheduledRun.wakeupRequestId) {
              await tx
                .update(agentWakeupRequests)
                .set({
                  status: "cancelled",
                  finishedAt: now,
                  error: reason,
                  updatedAt: now,
                })
                .where(
                  eq(agentWakeupRequests.id, scheduledRun.wakeupRequestId),
                );
            }

            if (issue.executionRunId === scheduledRun.id) {
              await tx
                .update(issues)
                .set({
                  executionRunId: null,
                  executionAgentNameKey: null,
                  executionLockedAt: null,
                  updatedAt: now,
                })
                .where(
                  and(
                    eq(issues.id, issue.id),
                    eq(issues.executionRunId, scheduledRun.id),
                  ),
                );
            }

            const eventSeq = await allocateHeartbeatRunEventSeq(
              tx as unknown as Db,
              cancelled.id,
            );

            await tx.insert(heartbeatRunEvents).values({
              companyId: cancelled.companyId,
              runId: cancelled.id,
              agentId: cancelled.agentId,
              seq: eventSeq,
              eventType: "lifecycle",
              stream: "system",
              level: "warn",
              message: cap ? reason : issueCancelled
                ? "Scheduled retry cancelled because issue was cancelled before it became due"
                : "Scheduled retry cancelled because issue ownership changed before it became due",
              payload: {
                issueId: issue.id,
                issueStatus: issue.status,
                scheduledRetryAttempt: cancelled.scheduledRetryAttempt,
                scheduledRetryAt: cancelled.scheduledRetryAt
                  ? new Date(cancelled.scheduledRetryAt).toISOString()
                  : null,
                scheduledRetryReason: cancelled.scheduledRetryReason,
                previousRetryAgentId: cancelled.agentId,
                currentAssigneeAgentId: issue.assigneeAgentId,
              },
            });
            await tx
              .update(heartbeatRuns)
              .set({ nextEventSeq: eventSeq + 1, updatedAt: now })
              .where(eq(heartbeatRuns.id, cancelled.id));

            cancelledRunsToEmit.push(cancelled);

            return true;
          };

          // A quota retry's wake is system-owned. Compare the people behind
          // the actual comments, not the wake actor or the responsible user.
          const replyUser = opts.requestedByActorType === "user" && wakeCommentId ? opts.requestedByActorId : null;
          const holderFields = {
            ...getTableColumns(heartbeatRuns),
            ...(replyUser ? { otherQuotaAuthor: quotaInputHasOtherAuthor(issue.companyId, issue.id, replyUser) } : {}),
          };
          let activeExecutionRun = issue.executionRunId
            ? await tx
                .select(holderFields)
                .from(heartbeatRuns)
                .where(eq(heartbeatRuns.id, issue.executionRunId))
                .then((rows) => rows[0] ?? null)
            : null;
          let activeExecutionAgentNameKey = issue.executionAgentNameKey;
          // A just-committed cap can still be behind the source that is
          // projecting its result. The source remains the ordinary live owner.
          if (activeExecutionRun?.status === "running" && activeExecutionRun.driverKind === "pi_rpc") {
            const [successor] = await tx.select().from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.retryOfRunId, activeExecutionRun.id),
              eq(heartbeatRuns.scheduledRetryReason, NATIVE_TOOL_CALL_LIMIT_CODE), eq(heartbeatRuns.issueId, issue.id),
              inArray(heartbeatRuns.status, ["scheduled_retry", "queued"]),
            )).limit(1);
            if (successor) await cancelStaleScheduledRetry(successor);
          }
          const manualExecutionHold = activeExecutionRun && await nativeManualAdmissionHoldsExecution(tx as unknown as Db,
            { companyId: issue.companyId, runId: activeExecutionRun.id, issueId: issue.id });
          // A failed native run that waits for its own same-run resume still
          // owns the task: the stale-lock sweep keeps its locks by the same
          // test. A run made now would end that resume as superseded, so the
          // wake is saved behind it, as behind a live run. A closed or
          // reassigned task releases it as before.
          // Fork: such a run can also still read running, while it waits for its session's owner. No process holds it then.
          const pendingResumeHold = Boolean(activeExecutionRun && (activeExecutionRun.status === "failed" ||
            (activeExecutionRun.status === "running" && !liveRunExecutions.has(activeExecutionRun.id))) &&
            issue.status !== "done" && issue.status !== "cancelled" && activeExecutionRun.agentId === issue.assigneeAgentId &&
            await nativePendingResumeHoldsExecution(tx as unknown as Db, { companyId: issue.companyId, runId: activeExecutionRun.id }));

          if (
            activeExecutionRun &&
            !manualExecutionHold &&
            !pendingResumeHold &&
            !EXECUTION_PATH_HEARTBEAT_RUN_STATUSES.includes(
              activeExecutionRun.status as (typeof EXECUTION_PATH_HEARTBEAT_RUN_STATUSES)[number],
            )
          ) {
            activeExecutionRun = null;
          }

          if (
            activeExecutionRun &&
            (await cancelStaleScheduledRetry(activeExecutionRun))
          ) {
            activeExecutionRun = null;
          }

          // A queued/scheduled run holding the lock for an agent that is
          // no longer the issue's assignee is stale by design — the issue
          // has been re-routed (e.g. blocked → in_review with a different
          // assignee). Cancel it and release the lock; otherwise the new
          // assignee's wake gets parked in `deferred_issue_execution`
          // forever, because the original queued holder will never run
          // (the issue's status / target now belongs to someone else).
          //
          // Race guard: pin the cancel UPDATE to the exact non-running
          // status we read above. A worker could transition the holder
          // from `queued` → `running` between the SELECT and this UPDATE;
          // the status predicate ensures we never clobber a freshly-
          // claimed running run. If zero rows matched, leave
          // `activeExecutionRun` populated so the defer path runs
          // normally against the now-running holder.
          const releaseReassignedHolder = async (holder: typeof heartbeatRuns.$inferSelect) => {
            await notifyInstructionCollection(tx, { companyId: holder.companyId, runId: holder.id });
            await notifyExternalAgentSettlement(tx, { companyId: holder.companyId, runId: holder.id });
            await notifyCancelledWorkspacePreservation(tx, { companyId: holder.companyId, runId: holder.id });
            await notifyUnsafeWorkspaceExportRunChange(tx, holder);
            await notifyChatRunMilestones(tx, { companyId: holder.companyId, issueId: issue.id });
            const cancelled = await tx
              .update(heartbeatRuns)
              .set({
                status: "cancelled",
                finishedAt: new Date(),
                error:
                  "Execution lock released after issue reassigned to a different agent",
                errorCode: "lock_released_on_reassignment",
                updatedAt: new Date(),
              })
              .where(
                and(
                  eq(heartbeatRuns.id, holder.id),
                  eq(heartbeatRuns.status, holder.status),
                ),
              )
              .returning();
            if (cancelled.length > 0) {
              cancelledRunsToEmit.push(cancelled[0]);
              if (holder.wakeupRequestId) {
                await tx
                  .update(agentWakeupRequests)
                  .set({
                    status: "cancelled",
                    finishedAt: new Date(),
                    error:
                      "Execution lock released after issue reassigned to a different agent",
                    updatedAt: new Date(),
                  })
                  // A refused Stop can have reopened this wake as its answer's
                  // saved hold: only that answer's custody closes it.
                  .where(and(
                    eq(agentWakeupRequests.id, holder.wakeupRequestId),
                    eq(agentWakeupRequests.companyId, issue.companyId),
                    sql`not ${wakeHoldsUnsettledAnswer}`,
                  ));
              }
              return true;
            }
            return false;
          };
          if (
            activeExecutionRun &&
            !manualExecutionHold &&
            activeExecutionRun.status !== "running" &&
            issue.assigneeAgentId &&
            activeExecutionRun.agentId !== issue.assigneeAgentId &&
            (await releaseReassignedHolder(activeExecutionRun))
          ) {
            activeExecutionRun = null;
          }

          if (!activeExecutionRun && issue.executionRunId) {
            if (issue.monitorNextCheckAt) await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
            await notifyNativeStatusReassessment(tx, { companyId: issue.companyId, issueId: issue.id });
            await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: issue.companyId, issueId: issue.id });
            await tx
              .update(issues)
              .set({
                executionRunId: null,
                executionAgentNameKey: null,
                executionLockedAt: null,
                updatedAt: new Date(),
              })
              .where(eq(issues.id, issue.id));
          }

          if (!activeExecutionRun) {
            const readBoundRun = () => tx
              .select(holderFields)
              .from(heartbeatRuns)
              .where(
                and(
                  eq(heartbeatRuns.companyId, issue.companyId),
                  inArray(heartbeatRuns.status, [
                    ...EXECUTION_PATH_HEARTBEAT_RUN_STATUSES,
                  ]),
                  eq(boundRunIssueIdSql(), issue.id),
                ),
              )
              .orderBy(
                sql`case when ${heartbeatRuns.status} = 'running' then 0 else 1 end`,
                asc(heartbeatRuns.createdAt),
              )
              .limit(1)
              .then((rows) => rows[0] ?? null);
            // Fork: without the pointer, an unstarted run of the task's earlier agent ends as it would with it; it does not
            // take the task back. An agent with a free place, on a server that has one too, ends the run itself
            // as soon as it takes it up, and the wake that waits goes on then. A reviewer works on another agent's task by right.
            const takesUpNow = async ({ id, agentId }: typeof heartbeatRuns.$inferSelect) => {
              if (await serverRunAtCapacity(tx) && !(await readReservedRunIds(tx, [id])).has(id)) return false;
              const [earlier] = await tx.select().from(agents).where(and(eq(agents.companyId, issue.companyId), eq(agents.id, agentId)));
              if (!earlier || !(await evaluateAgentInvokabilityFromDb(tx as unknown as Db, earlier)).invokable) return false;
              const [running] = await tx.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns)
                .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
              return Number(running?.count ?? 0) < parseHeartbeatPolicy(earlier).maxConcurrentRuns;
            };
            const releaseEarlierAgentsRun = async (run: typeof heartbeatRuns.$inferSelect) => {
              if (run.status === "running" || !issue.assigneeAgentId || run.agentId === issue.assigneeAgentId) return false;
              if (run.status === "queued" && await takesUpNow(run)) return false;
              const [review] = issue.status === "in_review" ? await tx.select({ state: issues.executionState }).from(issues)
                .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id))) : [];
              if (parseIssueExecutionState(review?.state)?.currentParticipant?.agentId === run.agentId ||
                await getNativeReviewAssignment(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
                  agentId: run.agentId, contextSnapshot: run.contextSnapshot }) ||
                await nativeManualAdmissionHoldsExecution(tx as unknown as Db, { companyId: issue.companyId, runId: run.id, issueId: issue.id })) return false;
              return run.status === "queued" ? releaseReassignedHolder(run) : cancelStaleScheduledRetry(run);
            };
            let legacyRun = await readBoundRun();
            while (legacyRun && await releaseEarlierAgentsRun(legacyRun)) legacyRun = await readBoundRun();

            if (legacyRun) {
              if (await cancelStaleScheduledRetry(legacyRun)) {
                activeExecutionRun = null;
              } else {
                activeExecutionRun = legacyRun;
                const legacyAgent = await tx
                  .select({ name: agents.name })
                  .from(agents)
                  .where(and(eq(agents.companyId, issue.companyId), eq(agents.id, legacyRun.agentId)))
                  .then((rows) => rows[0] ?? null);
                activeExecutionAgentNameKey = normalizeAgentNameKey(legacyAgent?.name);
                await notifyStatusCardIssueChange(tx, issue.companyId);
                await tx
                  .update(issues)
                  .set({
                    executionRunId: legacyRun.id,
                    executionAgentNameKey: activeExecutionAgentNameKey,
                    executionLockedAt: new Date(),
                    updatedAt: new Date(),
                  })
                  .where(eq(issues.id, issue.id));
              }
            }
          }

          // Availability is advisory: competing clicks may both read it before
          // admission. The existing issue lock serializes the run and deferred
          // receipt checks with the admission below, without another lock owner.
          if (isManualContextCompactionWake()) {
            if (activeExecutionRun) {
              const compacting = isContextCompactionRun(activeExecutionRun.contextSnapshot);
              throw new ContextCompactionError(compacting ? "already_pending" : "agent_busy",
                compacting ? "The agent is already compacting its context." : "Available when the agent finishes its current run.");
            }
            const [pending] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, agentId),
              inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]), isNull(agentWakeupRequests.runId),
              executionWaitRequestId ? ne(agentWakeupRequests.id, executionWaitRequestId) : undefined,
              sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
              sql`${agentWakeupRequests.payload}->>'intent' = ${CONTEXT_COMPACTION_WAKE_REASON}`,
              sql`jsonb_typeof(${agentWakeupRequests.payload}->'requestId') = 'string'`,
              sql`nullif(btrim(${agentWakeupRequests.payload}->>'requestId'), '') is not null`,
              sql`${agentWakeupRequests.payload}->${DEFERRED_WAKE_CONTEXT_KEY}->>'contextCompactionRequestId' = ${agentWakeupRequests.payload}->>'requestId'`,
            )).limit(1);
            if (pending) throw new ContextCompactionError("already_pending", "The agent is already compacting its context.");
          }

          const dependencyReadiness = await issuesSvc
            .listDependencyReadiness(issue.companyId, [issue.id], tx)
            .then((rows) => rows.get(issue.id) ?? null);

          // Stop or a returned receipt can commit after the backstop's scan.
          // Recheck this cycle under the same lock as admission.
          if (reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && opts.requestedByActorType === "system" && payload?.backstop &&
              ((issue.status !== "blocked" && !(await isOwedDependencyWake(tx, issue))) ||
                issue.assigneeAgentId !== agentId || !dependencyReadiness?.isDependencyReady ||
                await findExistingIssueBlockersResolvedWakeForReadyState(tx as unknown as Db, {
                  companyId: issue.companyId, dependentIssueId: issue.id, blockerIssueIds: dependencyReadiness.blockerIssueIds,
                  blockedTransitionAt: issue.blockedTransitionAt,
                }))) return skippedWake("dependency_backstop_not_owed");
          if (reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && dependencyReadiness?.blockerIssueIds.length === 0 &&
              opts.idempotencyKey && !enrichedContextSnapshot.nativeStatusWakeIntentId &&
              await removalOwnsDependencyWake(tx, issue.companyId, opts.idempotencyKey)) {
            return skippedWake("dependency_removal_owns_wake");
          }

          // Blocked descendants should stay idle until the final blocker resolves.
          // Human comment/mention wakes are the exception: they may run in a
          // bounded interaction mode so the assignee can answer or triage.
          // A stalled child or blocker (issue_blocker_stalled, once per stall)
          // is the other exception: the assignee must be able to re-delegate,
          // escalate or block with a reason while that dependency is stuck.
          const monitorWakeVerified = Boolean(
            dependencyReadiness &&
            !dependencyReadiness.isDependencyReady &&
            await verifyIssueMonitorWake(tx as unknown as Db, {
              companyId: issue.companyId,
              issueId: issue.id,
              agentId,
              contextSnapshot: enrichedContextSnapshot,
              issue,
            }),
          );
          const blockedInteractionWake =
            dependencyReadiness &&
            !dependencyReadiness.isDependencyReady &&
            (keptCrash && answersBlockedTask(enrichedContextSnapshot) || allowsDependencyBlockedWake(
              enrichedContextSnapshot,
              ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
              await verifyBlockerStallWake(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
                contextSnapshot: enrichedContextSnapshot, requestedByActorType: opts.requestedByActorType }),
              await isVerifiedDependencyInteractionResponse(tx, { companyId: issue.companyId,
                issueId: issue.id, agentId, context: enrichedContextSnapshot }),
            ));

          if ((savedPerson?.kind === "answer" || savedResultAnswerId) && issue.status === "todo" && !await isUnstartedTaskQuestionAnswer(tx as unknown as Db, {
            companyId: issue.companyId, issueId: issue.id, interactionId: enrichedContextSnapshot.interactionId,
          })) return { kind: "deferred" as const };
          if (blockedInteractionWake) {
            enrichedContextSnapshot.dependencyBlockedInteraction = true;
            enrichedContextSnapshot.unresolvedBlockerIssueIds =
              dependencyReadiness.unresolvedBlockerIssueIds;
            enrichedContextSnapshot.unresolvedBlockerCount =
              dependencyReadiness.unresolvedBlockerCount;
            enrichedContextSnapshot.unresolvedBlockerSummaries =
              await listUnresolvedBlockerSummaries(
                tx,
                issue.companyId,
                issue.id,
                dependencyReadiness.unresolvedBlockerIssueIds,
              );
          }

          if (
            !activeExecutionRun &&
            dependencyReadiness &&
            !dependencyReadiness.isDependencyReady &&
            !blockedInteractionWake &&
            !monitorWakeVerified
          ) {
            // A new edge can commit after the outbox read. This is the last
            // task lock before both receipts are skipped and no run is queued.
            if (admission?.removal) await settleRemovalReadiness(tx as unknown as Db, admission.removal, issue.id, "pending");
            await recordExecutionWait(tx as unknown as Db, {
              issueId: issue.id,
              coalesce: coalesceExecutionWait,
              condition: { unresolvedBlockerIssueIds: [...dependencyReadiness.unresolvedBlockerIssueIds].sort() },
              request: {
                ...durableReceiptFields,
                companyId: agent.companyId,
                agentId,
                source,
                triggerDetail,
                reason: "issue_dependencies_blocked",
                payload: {
                  ...(payload ?? {}),
                  issueId,
                  unresolvedBlockerIssueIds:
                    dependencyReadiness.unresolvedBlockerIssueIds,
                },
                status: "skipped",
                requestedByActorType: opts.requestedByActorType ?? null,
                requestedByActorId: opts.requestedByActorId ?? null,
                idempotencyKey: opts.idempotencyKey ?? null,
                finishedAt: new Date(),
              },
            });
            return skippedWake("issue_dependencies_blocked");
          }

          if (
            isolatedWorkspacesEnabled &&
            !activeExecutionRun &&
            (issue.status !== "done" || Boolean(opts.queuedCommentInterruptId)) &&
            issue.status !== "cancelled"
          ) {
            const issueSettings = parseIssueExecutionWorkspaceSettings(
              issue.executionWorkspaceSettings,
            );
            const agentConfig = parseObject(agent.adapterConfig);
            const resolvedMode = resolveExecutionWorkspaceMode({
              projectPolicy: null,
              issueSettings,
              legacyUseProjectWorkspace: null,
            });
            const workspaceManagedConfig = buildExecutionWorkspaceAdapterConfig(
              {
                agentConfig,
                projectPolicy: null,
                issueSettings,
                mode: resolvedMode,
                legacyUseProjectWorkspace: null,
              },
            );
            const resolvedStrategy = resolveEffectiveWorkspaceStrategyType(
              resolvedMode,
              workspaceManagedConfig,
            );
            const existingExecutionWorkspace = issue.executionWorkspaceId
              ? await tx
                  .select({
                    status: executionWorkspaces.status,
                    sourceIssueId: executionWorkspaces.sourceIssueId,
                    projectWorkspaceId: executionWorkspaces.projectWorkspaceId,
                    mode: executionWorkspaces.mode,
                    strategyType: executionWorkspaces.strategyType,
                    repoUrl: executionWorkspaces.repoUrl,
                    branchName: executionWorkspaces.branchName,
                    cleanupReason: executionWorkspaces.cleanupReason,
                    metadata: executionWorkspaces.metadata,
                  })
                  .from(executionWorkspaces)
                  .where(
                    and(
                      eq(executionWorkspaces.id, issue.executionWorkspaceId),
                      eq(executionWorkspaces.companyId, issue.companyId),
                    ),
                  )
                  .then((rows) => rows[0] ?? null)
              : null;
            const existingExecutionWorkspaceStatus =
              existingExecutionWorkspace?.status ?? null;
            const reuseRequest = resolveExecutionWorkspaceReuseRequestForIssue({
              issueExecutionWorkspaceId: issue.executionWorkspaceId,
              issueExecutionWorkspacePreference:
                issue.executionWorkspacePreference,
              existingExecutionWorkspaceStatus,
            });
            const hasResolvablePriorSessionWorkspace =
              await resolveHasResolvablePriorSessionWorkspace(tx);
            let effectivePreflightStrategy: string | null = resolvedStrategy;
            if (
              resolvedMode === "isolated_workspace" &&
              resolvedStrategy === "git_worktree" &&
              !(issue.projectId ?? projectId) &&
              !issue.projectWorkspaceId &&
              !reuseRequest.existingExecutionWorkspaceAvailable &&
              !hasResolvablePriorSessionWorkspace
            ) {
              const settingsRow = await tx
                .select({
                  defaultEnvironmentId:
                    instanceSettingsTable.defaultEnvironmentId,
                  general: instanceSettingsTable.general,
                })
                .from(instanceSettingsTable)
                .where(eq(instanceSettingsTable.singletonKey, "default"))
                .then((rows) => rows[0] ?? null);
              const issuePolicyRow = await tx
                .select({ executionPolicy: issues.executionPolicy })
                .from(issues)
                .where(
                  and(
                    eq(issues.id, issue.id),
                    eq(issues.companyId, issue.companyId),
                  ),
                )
                .then((rows) => rows[0] ?? null);
              const trustPreset = resolveCoreTrustPreset({
                companyId: agent.companyId,
                agent: {
                  companyId: agent.companyId,
                  permissions: agent.permissions,
                },
                issue: {
                  companyId: issue.companyId,
                  executionPolicy: issuePolicyRow?.executionPolicy ?? null,
                },
                run: {
                  companyId: agent.companyId,
                  executionPolicy: enrichedContextSnapshot.executionPolicy,
                },
              });
              const lowTrustIssueEnvironmentId =
                trustPreset.kind === "low_trust_review"
                  ? (parseIssueExecutionWorkspaceSettings(
                      issue.executionWorkspaceSettings,
                      { includeEnvironmentId: true },
                    )?.environmentId ?? null)
                  : null;
              const executionMode = parseObject(
                settingsRow?.general,
              ).executionMode;
              let environmentDriver: string | null = null;
              if (
                isExecutionForcedToKubernetes({
                  executionMode:
                    executionMode === "kubernetes" ? "kubernetes" : "any",
                })
              ) {
                environmentDriver = "sandbox";
              } else {
                const selectedEnvironmentId =
                  lowTrustIssueEnvironmentId ??
                  agent.defaultEnvironmentId ??
                  settingsRow?.defaultEnvironmentId ??
                  null;
                if (selectedEnvironmentId) {
                  environmentDriver = await tx
                    .select({ driver: environments.driver })
                    .from(environments)
                    .where(eq(environments.id, selectedEnvironmentId))
                    .then((rows) => rows[0]?.driver ?? null);
                }
                if (
                  managedSandboxRequired(experimentalSettings) &&
                  (environmentDriver === null || environmentDriver === "local")
                ) {
                  environmentDriver = "sandbox";
                }
              }
              const candidateOwnArchivedTaskDirectory = Boolean(
                issue.executionWorkspaceId &&
                  existingExecutionWorkspace &&
                  existingExecutionWorkspace.sourceIssueId === issue.id &&
                  !existingExecutionWorkspace.projectWorkspaceId &&
                  existingExecutionWorkspace.mode === "isolated_workspace" &&
                  existingExecutionWorkspace.strategyType ===
                    "project_primary" &&
                  !existingExecutionWorkspace.repoUrl &&
                  !existingExecutionWorkspace.branchName &&
                  (existingExecutionWorkspace.status === "archived" ||
                    existingExecutionWorkspace.status === "cleanup_failed") &&
                  (readTaskDirectoryRetention(existingExecutionWorkspace) !==
                    null ||
                    existingExecutionWorkspace.cleanupReason?.startsWith(
                      "issue_terminal",
                    ) === true),
              );
              const reopenableOwnArchivedTaskDirectory =
                candidateOwnArchivedTaskDirectory &&
                !(await tx
                  .select({ id: issues.id })
                  .from(issues)
                  .where(
                    and(
                      eq(issues.companyId, issue.companyId),
                      eq(
                        issues.executionWorkspaceId,
                        issue.executionWorkspaceId!,
                      ),
                      ne(issues.id, issue.id),
                    ),
                  )
                  .limit(1)
                  .then((rows) => rows.length > 0));
              if (
                shouldUseIsolatedTaskDirectory({
                  trustPreset: trustPreset.kind,
                  environmentDriver,
                  adapterType: agent.adapterType,
                  mode: resolvedMode,
                  hasProjectWorkspace: false,
                  projectWorkspaceId: issue.projectWorkspaceId,
                  hasSelectedExecutionWorkspace:
                    (Boolean(issue.executionWorkspaceId) ||
                      reuseRequest.requestedShouldReuseExisting) &&
                    !reopenableOwnArchivedTaskDirectory,
                  workspaceStrategies: [
                    agentConfig.workspaceStrategy,
                    issueSettings?.workspaceStrategy,
                  ],
                })
              ) {
                effectivePreflightStrategy = "project_primary";
              }
            }

            if (
              isUnrunnableWorktreeCombo({
                issue: {
                  projectId: issue.projectId ?? projectId ?? null,
                  projectWorkspaceId: issue.projectWorkspaceId,
                  executionWorkspaceId: issue.executionWorkspaceId,
                  executionWorkspacePreference:
                    issue.executionWorkspacePreference,
                },
                resolvedMode,
                resolvedStrategy: effectivePreflightStrategy,
                reusableExecutionWorkspaceAvailable:
                  reuseRequest.existingExecutionWorkspaceAvailable,
                hasResolvablePriorSessionWorkspace,
                freshIsolatedContinuation: await isFreshIsolatedContinuationWake(tx as unknown as Db, {
                  companyId: issue.companyId, issueId: issue.id, contextSnapshot: enrichedContextSnapshot }),
              })
            ) {
              const now = new Date();
              const issueLabel = formatIssueIdentifierLink(
                issue.identifier,
                issue.id,
              );
              const blockedComment = [
                `Paperclip blocked ${issueLabel} before dispatch because its workspace settings are not runnable.`,
                "",
                `- Code: \`${WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE}\``,
                `- Reason: ${WORKSPACE_WORKTREE_REQUIRES_PROJECT_MESSAGE}`,
                `- Next action: ${WORKSPACE_WORKTREE_REQUIRES_PROJECT_REMEDIATION}`,
              ].join("\n");
              await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: issue.companyId, issueId: issue.id });
              await notifyNativeStatusReassessment(tx, { companyId: issue.companyId, issueId: issue.id });
              await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
              await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
              if (issue.status !== "blocked") await notifyChatResponseAvailability(tx, { companyId: issue.companyId, issueId: issue.id });
              await notifyRoutineExecutionStatus(tx, issue.id, issue.companyId);
              if (issue.status === "done") {
                const blocked = await issuesSvc.updateForCompany(issue.id, issue.companyId,
                  { status: "blocked", executionState: null }, tx, issueActivityPublications, issuePostCommitActions);
                if (!blocked) throw conflict("The task changed before its workspace settings could be checked");
              } else {
                const [blocked] = await tx
                  .update(issues)
                  .set({
                    status: "blocked",
                    checkoutRunId: null,
                    executionRunId: null,
                    executionAgentNameKey: null,
                    executionLockedAt: null,
                    updatedAt: now,
                  })
                  .where(eq(issues.id, issue.id))
                  .returning();
                if (blocked) await emitSystemTaskBlockedAfterCommit(tx, blocked, issue.status);
              }
              // A recovery continuation cannot run until a person changes the
              // task's workspace settings. Close it here so the delivery sweep
              // does not retry it (and repost this comment) on every pass.
              if (reconciledRecoveryActionId) {
                await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(
                  { continuationDelivery: "invalidated", continuationInvalidatedReason: WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE })}::jsonb` })
                  .where(and(eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.id, reconciledRecoveryActionId)));
                await settleCoalescedFreshContinuationHolds(tx as unknown as Db, { companyId: issue.companyId,
                  primaryId: reconciledRecoveryActionId, delivery: "invalidated" });
              }
              await insertIssueComment(tx, {
                companyId: issue.companyId,
                issueId: issue.id,
                body: blockedComment,
                createdAt: now,
                updatedAt: now,
              });
              await tx.insert(agentWakeupRequests).values({
                ...durableReceiptFields,
                companyId: agent.companyId,
                agentId,
                source,
                triggerDetail,
                reason: WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE,
                payload: {
                  ...(payload ?? {}),
                  issueId,
                  heartbeatSkip: {
                    code: WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE,
                    reason: WORKSPACE_WORKTREE_REQUIRES_PROJECT_MESSAGE,
                    remediation:
                      WORKSPACE_WORKTREE_REQUIRES_PROJECT_REMEDIATION,
                  },
                },
                status: "skipped",
                requestedByActorType: opts.requestedByActorType ?? null,
                requestedByActorId: opts.requestedByActorId ?? null,
                idempotencyKey: opts.idempotencyKey ?? null,
                finishedAt: now,
              });
              await logActivity(tx as unknown as Db, {
                companyId: issue.companyId,
                actorType: "system",
                actorId: "system",
                agentId,
                runId: null,
                action: "issue.workspace_preflight_blocked",
                entityType: "issue",
                entityId: issue.id,
                details: {
                  code: WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE,
                  reason: WORKSPACE_WORKTREE_REQUIRES_PROJECT_MESSAGE,
                  remediation: WORKSPACE_WORKTREE_REQUIRES_PROJECT_REMEDIATION,
                  requestedReason: reason,
                  source,
                  triggerDetail,
                  resolvedMode,
                  resolvedStrategy,
                  hasResolvablePriorSessionWorkspace,
                },
              }, issueActivityPublications);
              return skippedWake(WORKSPACE_WORKTREE_REQUIRES_PROJECT_CODE);
            }
          }

          // The opening cap is fenced, not a consumer. Queue the input as
          // fresh work; claim still waits for the writer's actual release.
          if (activeExecutionRun && activeExecutionRun.id !== openingCapToStop) {
            // The resolved action is already a durable retry outbox. Do not merge
            // its fresh-session contract into unrelated work or create a second
            // deferred wake that could later replay the same reconciliation.
            if (reconciledSourceRunId) return { kind: "deferred" as const };
            // Retry may arrive after the worker delivered the keep but before claim.
            // Return that very successor without merging the click's implicit reset.
            const exactResume = activeExecutionRun.contextSnapshot?.requireSameSession === true ||
              parseObject(activeExecutionRun.contextSnapshot?.preTurnRetrySession).receivingRunId === activeExecutionRun.id;
            if (exactResume && opts.failedRunId && activeExecutionRun.retryOfRunId === opts.failedRunId
                && ["queued", "running"].includes(activeExecutionRun.status) && issue.assigneeAgentId === agentId
                && activeExecutionRun.agentId === agentId && activeExecutionRun.contextSnapshot?.issueId === issue.id
                && opts.contextSnapshot?.forceFreshSession !== true) {
              await tx.insert(agentWakeupRequests).values({ companyId: issue.companyId, agentId, source, triggerDetail, reason,
                requestedByActorType: "user", requestedByActorId: opts.requestedByActorId, status: "coalesced", coalescedCount: 1,
                payload: { issueId: issue.id, runDetailRetryOfRunId: opts.failedRunId }, runId: activeExecutionRun.id,
                requestedAt: wakeRequestedAt, finishedAt: new Date() });
              return { kind: "replayed" as const, run: activeExecutionRun };
            }
            // Only failedRunId validated against the stored run above can name a
            // deferred source. Never infer it from a caller's previousRunId.
            // A run-page Retry can also join an ordinary queued replacement. Keep its validated
            // source on that receipt: the merged wake's reason alone doesn't identify a Retry.
            if (opts.failedRunId && (exactResume || activeExecutionRun.retryOfRunId === opts.failedRunId &&
                (activeExecutionRun.status === "queued" || activeExecutionRun.status === "scheduled_retry"))) {
              payload = { ...payload, runDetailRetryOfRunId: opts.failedRunId };
            }
            // An already-deferred interrupt, saved-comment, or task-retry receipt
            // is its own durable outbox. Never fold it into an active run or insert
            // a second deferred wake that loses its exact receipt-binding authority.
            if (opts.queuedCommentInterruptId || opts.queuedCommentRequestId || opts.taskRetryRequestId) {
              return { kind: "deferred" as const };
            }

            // A new prerequisite can finish while a removal is waiting to start.
            // It signals the same readiness, not a second turn. Keep the original
            // run's provenance intact; comments and child reports still queue separately.
            if (reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && source === "automation" && triggerDetail === "system" &&
                payload?.mutation !== "blocker_removed" && !receiptRequest && !executionWaitRequestId && !opts.manualUserWake &&
                !hasIndependentConversationWakeCause() && !continuationToDeliver &&
                dependencyReadiness?.isDependencyReady && typeof payload?.resolvedBlockerIssueId === "string" &&
                dependencyReadiness.blockerIssueIds.includes(payload.resolvedBlockerIssueId) &&
                activeExecutionRun.agentId === agentId && ["queued", "scheduled_retry"].includes(activeExecutionRun.status)) {
              const removal = await removalForRun(tx as unknown as Db, activeExecutionRun);
              if (removal && await removalStillCurrent(tx as unknown as Db, removal, issue.id)) {
                await tx.insert(agentWakeupRequests).values({ companyId: issue.companyId, agentId, source, triggerDetail,
                  reason, payload, status: "coalesced", coalescedCount: 1, runId: activeExecutionRun.id, finishedAt: new Date(),
                  requestedByActorType: opts.requestedByActorType ?? null, requestedByActorId: opts.requestedByActorId ?? null,
                  idempotencyKey: opts.idempotencyKey ?? null });
                return { kind: "coalesced" as const, run: activeExecutionRun };
              }
            }

            // Offer the input to the active external agent, but keep a durable queued wake
            // until it reads the comment. A finish racing the event tick must
            // leave unread input available for the next assignment.
            const followUpProvider = parseObject(agent.adapterConfig).provider;
            const museFollowUp = isMuseWireProvider(followUpProvider);
            const bindingId = readNonEmptyString(parseObject(agent.adapterConfig)[museFollowUp ? "museBindingId" : followUpProvider === "grok_bot" ? "externalBindingId" : "dotBindingId"]);
            const followUpPayloadKey = museFollowUp ? "museAssignmentFollowUp" : "dotAssignmentFollowUp";
            let followUp: false | { assignmentId: string; consumed: boolean } = false;
            let pendingFollowUps: typeof agentWakeupRequests.$inferSelect[] = [];
            if (agent.adapterType === "paperclip_runner" && ["openai_dot", "grok_bot", "muse", "own_computer"].includes(String(followUpProvider))
                && bindingId && activeExecutionRun.agentId === agentId && issue.assigneeAgentId === agentId
                && reason === "issue_commented" && wakeCommentId && opts.allowRunCoalescing !== false
                && enrichedContextSnapshot.forceFreshSession !== true && !explicitResumeSession && !opts.manualUserWake
                && !enrichedContextSnapshot.interactionId && !payload?.interactionId && !receiptRequest) {
              // Receipt consumption uses the same issue -> wake -> run -> guard ->
              // binding order. Lock before publishing, then reuse these wake rows.
              pendingFollowUps = await tx.select().from(agentWakeupRequests).where(and(
                eq(agentWakeupRequests.companyId, agent.companyId), eq(agentWakeupRequests.agentId, agentId),
                isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
                sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
                sql`${agentWakeupRequests.payload}->>${followUpPayloadKey} is not null`,
              )).orderBy(asc(agentWakeupRequests.createdAt), asc(agentWakeupRequests.id)).for("update");
              const [currentRun] = await tx.select().from(heartbeatRuns).where(and(
                eq(heartbeatRuns.id, activeExecutionRun.id), eq(heartbeatRuns.companyId, agent.companyId),
                eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running"),
                eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativeIssueId, issue.id),
              )).for("update");
              if (currentRun) followUp = await withExternalAdmissionGuard(tx, agent.companyId, agentId,
                () => (museFollowUp ? publishActiveMuseComment : publishActiveDotComment)(tx as unknown as Db, {
                  companyId: agent.companyId, agentId, bindingId, runId: currentRun.id,
                  issueId: issue.id, commentId: wakeCommentId,
                }));
            }
            if (followUp) {
              if (!followUp.consumed) await notifyDeferredExecutionWork(tx, { companyId: agent.companyId },
                opts.requestedByActorType === "user" ? issue.id : null);
              const assignmentId = followUp.assignmentId;
              const pending = followUp.consumed ? undefined : pendingFollowUps.find(wake =>
                wake.payload?.[followUpPayloadKey] === assignmentId &&
                wake.requestedByActorType === (opts.requestedByActorType ?? null) &&
                wake.requestedByActorId === (opts.requestedByActorId ?? null));
              if (pending) await tx.update(agentWakeupRequests).set({
                payload: withQueuedCommentIdsInWakePayload(pending.payload,
                  [...new Set([...queuedCommentIdsFromWakePayload(pending.payload), wakeCommentId!])]),
                coalescedCount: pending.coalescedCount + 1, updatedAt: new Date(),
              }).where(and(eq(agentWakeupRequests.id, pending.id), eq(agentWakeupRequests.companyId, agent.companyId),
                eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
              else await tx.insert(agentWakeupRequests).values({ companyId: agent.companyId, agentId, source, triggerDetail,
                reason, payload: withQueuedCommentIdsInWakePayload({ ...payload, issueId: issue.id,
                  [followUpPayloadKey]: followUp.assignmentId,
                  [DEFERRED_WAKE_CONTEXT_KEY]: enrichedContextSnapshot }, [wakeCommentId!]),
                status: followUp.consumed ? "coalesced" : "deferred_issue_execution",
                runId: followUp.consumed ? activeExecutionRun.id : null,
                requestedByActorType: opts.requestedByActorType ?? null,
                requestedByActorId: opts.requestedByActorId ?? null, idempotencyKey: opts.idempotencyKey ?? null,
                finishedAt: followUp.consumed ? new Date() : null });
              return { kind: "coalesced" as const, run: activeExecutionRun };
            }

            // Separate receipts return no run from admission, so the usual
            // post-commit reply hook cannot see the holder. Make that exact
            // retry due in the transaction that saves the deferred input.
            const holder = activeExecutionRun;
            const anotherPersonsTry = await waitingTryIsForAnotherPerson(tx, { companyId: issue.companyId, issueId: issue.id,
              run: holder, wakeContext: enrichedContextSnapshot });
            const recheckDeferredQuota = async () => {
              // Fork: a reply that is saved behind another person's try still rechecks its usage wait, as one that joins it does.
              if (holder.status !== "scheduled_retry" || (!anotherPersonsTry && (holder.scheduledRetryReason !== PROVIDER_LIMIT_WAIT_RETRY_REASON ||
                  holder.resultJson?.quotaInputHeld !== true)) || holder.agentId !== agentId || issue.assigneeAgentId !== agentId ||
                  opts.requestedByActorType !== "user" || !opts.requestedByActorId) return;
              await releaseProviderLimitWaits(tx as unknown as Db, {
                companyId: issue.companyId, agentId, runId: holder.id, reason: "user_reply",
                actor: { actorType: "user", actorId: opts.requestedByActorId }, publications: issueActivityPublications,
              });
            };
            if (executionWaitRequestId && isHumanAnnotationQuestionWake()) {
              const [saved] = await tx.update(agentWakeupRequests).set({
                payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) - 'executionWait'`,
                updatedAt: new Date(),
              }).where(and(
                eq(agentWakeupRequests.id, executionWaitRequestId),
                eq(agentWakeupRequests.companyId, agent.companyId),
                eq(agentWakeupRequests.status, "deferred_issue_execution"),
              )).returning({ id: agentWakeupRequests.id });
              if (saved) await recheckDeferredQuota();
              return { kind: "deferred" as const };
            }

            // The offer may not exist yet. Remember which execution this
            // ordinary chat send was deferred behind without consuming it.
            const grokChatFollowUp = followUpProvider === "grok_bot" && bindingId &&
              activeExecutionRun.agentId === agentId && issue.conversationAgentId === agentId && issue.assigneeAgentId === agentId &&
              issue.conversationUserId && opts.requestedByActorType === "user" &&
              opts.requestedByActorId === issue.conversationUserId &&
              source === "on_demand" && triggerDetail === "manual" && reason === "issue_commented" &&
              enrichedContextSnapshot.source === "issue.comment" && wakeCommentId &&
              opts.idempotencyKey === `conversation-comment:${wakeCommentId}` &&
              enrichedContextSnapshot.forceFreshSession !== true && !explicitResumeSession && !receiptRequest &&
              opts.allowRunCoalescing !== false && !opts.manualUserWake && !enrichedContextSnapshot.interactionId && !payload?.interactionId;
            // A queued or running turn cannot take just the message and leave
            // its author's answer behind. Give the Send its own promotion.
            const [needsAdoption] = opts.requestedByActorType === "user" && opts.requestedByActorId &&
              (wakeCommentId || opts.manualUserWake) && payload?.mutation !== "interaction"
              ? await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
                .where(stopHeldAnswersFor(issue.companyId, issue.id, opts.requestedByActorId)).limit(1) : [];
            const admission = await busyRecovery.admitBusy({
              companyId: agent.companyId,
              issueId: issue.id,
              agentId,
              agentNameKey,
              issueExecutionAgentNameKey: activeExecutionAgentNameKey,
              activeExecutionRun: {
                id: activeExecutionRun.id,
                agentId: activeExecutionRun.agentId,
                status: activeExecutionRun.status,
                contextSnapshot: activeExecutionRun.contextSnapshot,
                wakeupRequestId: activeExecutionRun.wakeupRequestId,
              },
              // The waiting run takes no new input: the wake is saved, never merged into it.
              allowRunCoalescing: isConversation(issue) || pendingResumeHold || needsAdoption || holder.otherQuotaAuthor ||
                (exactResume && (opts.failedRunId || maintenance || enrichedContextSnapshot.forceFreshSession === true)) ? false : opts.allowRunCoalescing,
              durableReceipt: receiptRequest
                ? {
                    id: receiptRequest.id,
                    requestedAt: receiptRequest.requestedAt,
                  }
                : undefined,
              resumedReceipt: Boolean(receiptRequest && executionWaitRequestId === receiptRequest.id),
              reason,
              // Fork: a run that waits for its own resume, or that is live on another server, is no zombie.
              liveRunExecutions: pendingResumeHold ? { has: () => true }
                : await liveHereOrElsewhere(tx, activeExecutionRun, liveRunExecutions),
              wakeCommentId,
              waitingTryIsForAnotherPerson: anotherPersonsTry, // Fork
              // A run holding one person's input, or leaving messages for their own turns after a crash:
              // keep the same author boundary here as when fresh-issue-run takes the waiting messages.
              onePersonAuthorId: replyUser && (keepsInputToOnePerson(agent) || holder.contextSnapshot?.leavesWaitingMessages === true
                || (holder.resultJson as { quotaInputHeld?: unknown } | null)?.quotaInputHeld === true) ? replyUser : null,
              forceFreshSession:
                enrichedContextSnapshot.forceFreshSession === true,
              contextSnapshot: enrichedContextSnapshot,
              source,
              triggerDetail,
              payload: source === "automation" && reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON
                ? { ...payload, dependencyWait: { runId: activeExecutionRun.id, statusVersion: issue.statusVersion,
                  lastStatusDecisionId: issue.lastStatusDecisionId } }
                : grokChatFollowUp ? { ...payload, [GROK_CHAT_FOLLOW_UP_RUN_KEY]: activeExecutionRun.id } : payload,
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
            });

            if (admission.kind === "coalesced") {
              return {
                kind: "coalesced" as const,
                run: admission.run as typeof heartbeatRuns.$inferSelect,
              };
            }
            if (admission.kind === "deferred") {
              // No dispatch effect follows a separate receipt. What now waits behind a
              // check held for another turn frees it, so look at the line again at once.
              if (holder.status === "queued" && holder.agentId === agentId && holder.resultJson?.monitorOfferBy) {
                await notifyQueuedRunCommitted(tx, { companyId: issue.companyId, agentId });
                afterTransactionCommit(() => void startNextQueuedRunForAgent(agentId)
                  .catch(err => logger.warn({ err, agentId }, "could not recheck the check ahead of saved input")));
              }
              if (replyUser) await recheckDeferredQuota();
              onReceiptSaved?.();
              return { kind: "deferred" as const, admitted: true };
            }
            // admission.kind === "proceed": no active run absorbed this wake,
            // so fall through to the ordinary queue path below.
          }

          // PAP-13775: no live run holds the lock, so this wake would start a
          // fresh adapter session. If this agent's recent runs on this issue
          // keep succeeding without any issue-visible progress and the wake
          // carries no new information, hold it back for an escalating cooldown
          // so external pollers/reconcilers can't storm full-price sessions.
          // Server-side recovery retries insert runs directly and never reach
          // this gate.
          if (
            isThrottleCandidateIssueRewake({
              reason,
              wakeCommentId: wakeCommentId ?? null,
              requestedByActorType: opts.requestedByActorType ?? null,
              forceFreshSession:
                enrichedContextSnapshot.forceFreshSession === true,
              hasExplicitResume: Boolean(explicitResumeSession),
              declaredContinuationKind: readNonEmptyString(parseObject(payload).continuationKind),
            })
          ) {
            const throttleNow = new Date();
            const notNativeStatusCommitterActivity = sql`not (${activityLog.actorType} = 'system' and ${activityLog.actorId} = ${NATIVE_STATUS_COMMITTER_ACTOR_ID})`;
            const recentTerminalRuns = await tx
              .select({
                id: heartbeatRuns.id,
                status: heartbeatRuns.status,
                finishedAt: heartbeatRuns.finishedAt,
              })
              .from(heartbeatRuns)
              .where(
                and(
                  eq(heartbeatRuns.companyId, agent.companyId),
                  eq(heartbeatRuns.agentId, agentId),
                  sql`${heartbeatRuns.finishedAt} is not null`,
                  gte(
                    heartbeatRuns.finishedAt,
                    new Date(throttleNow.getTime() - ISSUE_REWAKE_LOOKBACK_MS),
                  ),
                  sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issue.id}`,
                ),
              )
              .orderBy(desc(heartbeatRuns.finishedAt))
              .limit(ISSUE_REWAKE_RUN_SAMPLE_LIMIT);

            if (recentTerminalRuns.length > 0) {
              const sampleRunIds = recentTerminalRuns.map(
                (sampleRun) => sampleRun.id,
              );
              const progressRows = await tx
                .select({ runId: activityLog.runId })
                .from(activityLog)
                .where(
                  and(
                    eq(activityLog.companyId, agent.companyId),
                    eq(activityLog.entityType, "issue"),
                    eq(activityLog.entityId, issue.id),
                    inArray(activityLog.runId, sampleRunIds),
                    inArray(
                      activityLog.action,
                      ISSUE_PROGRESS_ACTIVITY_ACTIONS,
                    ),
                    notNativeStatusCommitterActivity,
                  ),
                );
              const lastRunFinishedAt =
                recentTerminalRuns[0]?.finishedAt ?? null;
              const newInputRows = lastRunFinishedAt
                ? await tx
                    .select({ id: activityLog.id })
                    .from(activityLog)
                    .where(
                      and(
                        eq(activityLog.companyId, agent.companyId),
                        eq(activityLog.entityType, "issue"),
                        eq(activityLog.entityId, issue.id),
                        gt(activityLog.createdAt, lastRunFinishedAt),
                        sql`coalesce(${activityLog.details}->>'origin', '') <> 'fast_response'`,
                        notNativeStatusCommitterActivity,
                        inArray(
                          activityLog.action,
                          ISSUE_NEW_INPUT_ACTIVITY_ACTIONS,
                        ),
                        wakeCommentId && opts.requestedByActorType === "agent"
                          ? ne(activityLog.actorType, "agent")
                          : undefined,
                      ),
                    )
                    .limit(1)
                : [];

              const throttleDecision = evaluateIssueRewakeThrottle({
                now: throttleNow,
                recentTerminalRuns,
                runIdsWithIssueProgress: new Set(
                  progressRows
                    .map((row) => row.runId)
                    .filter((runId): runId is string => Boolean(runId)),
                ),
                // For an agent comment wake, the query excludes agent-authored
                // activity while preserving genuinely new user/system input.
                // Presentation/author metadata therefore cannot smuggle human
                // wake privilege, nor can it mask an actual human response.
                hasNewIssueInputSinceLastRun: newInputRows.length > 0,
              });

              if (throttleDecision.blocked) {
                await tx.insert(agentWakeupRequests).values({
                  ...durableReceiptFields,
                  companyId: agent.companyId,
                  agentId,
                  source,
                  triggerDetail,
                  reason: "issue_rewake_throttled",
                  payload: {
                    ...(payload ?? {}),
                    issueId,
                    heartbeatSkip: {
                      reason: "issue_rewake_throttled",
                      requestedReason: reason,
                      noProgressStreak: throttleDecision.noProgressStreak,
                      cooldownMs: throttleDecision.cooldownMs,
                      lastRunFinishedAt:
                        throttleDecision.lastRunFinishedAt.toISOString(),
                      nextAllowedAt:
                        throttleDecision.nextAllowedAt.toISOString(),
                    },
                  },
                  status: "skipped",
                  requestedByActorType: opts.requestedByActorType ?? null,
                  requestedByActorId: opts.requestedByActorId ?? null,
                  idempotencyKey: opts.idempotencyKey ?? null,
                  finishedAt: throttleNow,
                });
                return skippedWake("issue_rewake_throttled");
              }
            }
          }

          const dailyCapBlock = await getHeartbeatDailyCapBlock(
            agent,
            policy,
            {},
            tx,
          );
          if (dailyCapBlock) {
            if (executionWaitRequestId && executionBlocker) {
              continuationWait = { reason: dailyCapBlock.reason,
                message: "The agent has reached its daily limit. Your message is saved until work can resume." };
              return deferBlockedExecution(executionBlocker);
            }
            if (opts.idempotencyKey?.startsWith(CONVERSATION_COMMENT_KEY_PREFIX)) throw dailyLimitConversationRefusal(dailyCapBlock);
            const now = new Date();
            await tx.insert(agentWakeupRequests).values({
              ...durableReceiptFields,
              companyId: agent.companyId,
              agentId,
              source,
              triggerDetail,
              reason: dailyCapBlock.reason,
              payload: {
                ...(payload ?? {}),
                heartbeatSkip: {
                  reason:
                    "Per-agent heartbeat daily cap reached before adapter invocation.",
                  observed: dailyCapBlock.observed,
                  limit: dailyCapBlock.limit,
                },
              },
              status: "skipped",
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
              finishedAt: now,
            });
            if (source === "timer") {
              await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
              await tx
                .update(agents)
                .set({
                  lastHeartbeatAt: now,
                  updatedAt: now,
                })
                .where(eq(agents.id, agentId));
            }
            return skippedWake(dailyCapBlock.reason);
          }

          // A swept execution lock does not settle the last turn's cancelled wakes. Save this
          // request instead of admitting it or recursively resuming the apparent head ahead of them.
          if (isConversation(issue) && await steeredReleaseHoldsChat(tx, issue.companyId, issue.id)) {
            const report = reason === CHAT_COMPLETION_WAKE_REASON && opts.requestedByActorType === "system" && opts.requestedByActorId === "chat_completion_delivery";
            continuationWait = { reason: report ? "steered_report_wait" : "execution_recovery", message: "Waiting for earlier saved messages. Your message is saved." };
            return deferBlockedExecution(continuationHold());
          }

          // Fork: a message may not pass an earlier act that waited for the same save.
          if (opts.requestedByActorType === "user" && wakeCommentId) {
            const receiptId = executionWaitRequestId ?? receiptRequest?.id;
            if (await savedActGoesFirst(tx as unknown as Db, issue, agentId, receiptId
              ? wakeDispatchesBefore(receiptId, issue.companyId) : wakeDispatchesBeforeNewReceipt(incomingRequestedAt))) {
              continuationWait = { reason: "execution_recovery", message: "Something done on this task before your message comes first. Your message is saved." };
              return deferBlockedExecution(continuationHold());
            }
          }
          // A just-finished run may have left older person input deferred.
          // Serialize this decision with admission, not with a later sweep: a
          // new comment must not create an old-session run ahead of /new.
          // Chats only: an ordinary task's new comment takes the saved ones
          // with it on the normal path, so holding it there answers twice.
          if (opts.requestedByActorType === "user" && wakeCommentId && isConversation(issue)) {
            const incomingReceiptId = executionWaitRequestId ?? receiptRequest?.id;
            const older = await tx.select().from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, agentId),
              eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
              eq(agentWakeupRequests.requestedByActorType, "user"),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
              notStopHeldAnswer,
              incomingReceiptId ? wakeDispatchesBefore(incomingReceiptId, issue.companyId)
                : wakeDispatchesBeforeNewReceipt(incomingRequestedAt),
              // Input-only handbacks join this run's first turn; they do not
              // block a new person's request behind an exhausted retry budget.
              sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
              executionWaitRequestId ? ne(agentWakeupRequests.id, executionWaitRequestId) : undefined,
              receiptRequest ? ne(agentWakeupRequests.id, receiptRequest.id) : undefined,
            )).orderBy(...wakeDispatchOrder);
            const undelivered = new Set(await undeliveredLegacyUserCommentIds(tx as unknown as Db,
              issue.companyId, issue.id, agentId, older.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))));
            oldestPersonWake = older.find(wake => queuedCommentIdsFromWakePayload(wake.payload).some(id => undelivered.has(id)));
            // An owner’s verified /new is a boundary, not permission to send
            // a message whose old session could not be verified.
            if (oldestPersonWake && recovery.conversationResetCommentId === wakeCommentId &&
                issue.conversationUserId === opts.requestedByActorId &&
                await savedCommentHandedBack(tx as unknown as Db, issue.companyId, issue.id, oldestPersonWake.payload)) {
              oldestPersonWake = undefined;
            }
            if (oldestPersonWake) {
              continuationWait = { reason: "execution_recovery", message: "Waiting for earlier saved messages. Your message is saved." };
              // Fork: the older message becomes the start after the crash and takes the conversation further. This one is not that start, and
              // does not say so when its turn comes.
              if (continuationToDeliver) {
                for (const key of Object.keys(enrichedContextSnapshot)) delete enrichedContextSnapshot[key];
                Object.assign(enrichedContextSnapshot, ownContext);
              }
              return deferBlockedExecution(continuationHold());
            }
          }

          const freshRecovery = await busyRecovery.checkFreshAdmission();
          if (freshRecovery.wait) continuationWait = freshRecovery.wait;
          if (freshRecovery.kind === "blocked") {
            // Fork: this one waits for the server's own start after a crash. It is not that start, and does not say so when its turn comes.
            if (continuationToDeliver && freshRecovery.wait?.reason === CRASH_START_WAIT) {
              for (const key of Object.keys(enrichedContextSnapshot)) delete enrichedContextSnapshot[key];
              Object.assign(enrichedContextSnapshot, ownContext);
            }
            return deferBlockedExecution(continuationHold());
          }
          const { explicitContinuation } = freshRecovery;
          let stalledConversationAuthorId: string | undefined;
          if (!explicitContinuation && agent.adapterType === "paperclip_runner" && wakeCommentId &&
              opts.requestedByActorType === "user" &&
              await startupStopHasLateWork(tx as unknown as Db, issue.companyId, issue.id, agentId)) {
            enrichedContextSnapshot.forceFreshSession = true;
          }
          if (savedResultAnswerId && !explicitContinuation?.savedAnswerActionId) return { kind: "deferred" as const };
          let differentCommenter = false, stoppedFall = false;
          if (explicitContinuation) {
            // A verified explicit continuation owns its own run and adopts the
            // saved comments. Do not promote their carrier as another primary.
            if (savedPerson?.kind === "comment") savedPerson = null;
            // A follow-up stopped before any provider work left the session as its
            // predecessor did: no reset is added for it. Nor for the person's own next
            // message after their Stop landed while the run was still starting. A reset
            // the wake asked for stays.
            const startupStopper = opts.requestedByActorType === "user" && opts.requestedByActorId
              && explicitContinuation.commentId && !explicitContinuation.taskRetryRequestId
              ? { userId: opts.requestedByActorId, commentId: explicitContinuation.commentId } : null;
            // Fork: nor for the message that goes on from a stalled run's saved point. Its run takes only its own person's
            // saved messages; someone else's keeps its own turn.
            const stalledKept = startupStopper && await stalledConversationKeptFor(tx as unknown as Db,
              { companyId: issue.companyId, runId: explicitContinuation.previousRunId, ...startupStopper });
            if (stalledKept) stalledConversationAuthorId = startupStopper.userId;
            // A comment can arrive as soon as the files are recovered. Only the person
            // the failed start acted for may take its conversation, even on a shared account.
            const samePerson = await waitedRunActedForWriter(tx as unknown as Db, { companyId: issue.companyId, runId: explicitContinuation.previousRunId,
              personId: opts.requestedByActorId, byPerson: opts.requestedByActorType === "user", commentId: explicitContinuation.commentId ?? null });
            differentCommenter = !!explicitContinuation.commentId && !samePerson;
            // Fork: nor for a message after a Stop that met the start just as it fell by itself.
            stoppedFall = Boolean(startupStopper) && await messageAfterStoppedFallKeepsConversation(tx as unknown as Db,
              { id: explicitContinuation.previousRunId, companyId: issue.companyId, agentId }, issue.id,
              { personId: opts.requestedByActorId, byPerson: true, commentId: explicitContinuation.commentId ?? null });
            // Fork: nor for the person's message after an opening that Pi did not answer, once the server's own start was called off. While
            // the computer saves files, that message is an explicit continuation, too.
            // Their answer to a card is such a step, too. It has no comment.
            const answersCard = opts.requestedByActorType === "user" && !explicitContinuation.commentId && !explicitContinuation.taskRetryRequestId
              && !explicitContinuation.failedRunId && queuedInteractionId(payload) !== null;
            const keepsOpening = samePerson && (startupStopper !== null || answersCard) && reason === "issue_commented" && !opts.queuedCommentInterruptId && !durableRequest
              && !deliveryId && !recovery.conversationResetCommentId && agent.adapterType === "paperclip_runner"
              && await calledOffAfter(tx, { companyId: issue.companyId, issueId: issue.id, agentId, runId: explicitContinuation.previousRunId }, answersCard);
            if (!taskRetryKeepsSession && !startRefused && !stalledKept && !stoppedFall && !keepsOpening
              && !(samePerson && await nativeRunOnlyWaitedForPredecessor(tx as unknown as Db, { companyId: issue.companyId, runId: explicitContinuation.previousRunId }))
              && !await stoppedFollowerDidNoProviderWork(tx as unknown as Db,
              { companyId: issue.companyId, runId: explicitContinuation.previousRunId })
              && !(startupStopper && await personStartupStopDidNoProviderWork(tx as unknown as Db,
                { companyId: issue.companyId, runId: explicitContinuation.previousRunId, ...startupStopper,
                  waitingWakeId: !issue.conversationAgentId && !durableRequest && !opts.queuedCommentInterruptId
                    ? opts.queuedCommentRequestId : undefined })))
              Object.assign(enrichedContextSnapshot, freshAfterUnfinishedRun(enrichedContextSnapshot)); // Fork: nobody asked for it.
            enrichedContextSnapshot.previousRunId = explicitContinuation.previousRunId;
            enrichedContextSnapshot.explicitUserContinuation = explicitContinuation;
            if (!personRetryQuestionSource && wakeCommentId && !opts.queuedCommentInterruptId && opts.requestedByActorType === "user" && opts.requestedByActorId)
              personRetryQuestionSource = { sourceRunId: explicitContinuation.previousRunId, userId: opts.requestedByActorId, unstopped: true };
          }
          // Ours: a task Retry keeps the task's session when the stopped run's own session is still the
          // saved one. Only the Retry's own fresh request is withdrawn; every later reset, selection and the provider decide.
          if (opts.taskRetryRequestId && !opts.failedRunId && personRetryQuestionSource && !personRetryQuestionSource.automatic
              && !failedChatRetry && !continuationToDeliver && opts.contextSnapshot?.forceFreshSession !== true) {
            const decision = await (await import("../native-runtime/retry-keeps-session.js")).retryDecision(tx as unknown as Db, {
              companyId: issue.companyId, issueId: issue.id, agentId, adapterType: agent.adapterType,
              sourceRunId: personRetryQuestionSource.sourceRunId, pressed: true });
            if (decision.keep === true) delete enrichedContextSnapshot.forceFreshSession;
            else if (decision.keep === false) retryFreshWhy = decision.why;
          }

          // Fork: nor does a message begin anew that came back after a start that left the conversation as it was. Asked again under the lock,
          // and only for the person that start acted for. Else it begins anew (crash-start-returned.fork.ts).
          // After two falls an older start's look can bring the message here before the look of the start it came back from, which alone says so.
          // The message names that start itself.
          const saidKept = opts.contextSnapshot?.crashStartKept;
          const keptAfter = saidKept ?? (enrichedContextSnapshot.forceFreshSession === true ? opts.payload?.crashStartReturned : undefined);
          delete enrichedContextSnapshot.crashStartKept;
          if (typeof keptAfter === "string" && !opts.taskRetryRequestId) {
            if (opts.queuedCommentRequestId && enrichedContextSnapshot.previousRunId === keptAfter
                && !failedChatRetry && !continuationToDeliver && !durableRequest && opts.contextSnapshot?.forceFreshSession !== true
                && await returnedMessageKeepsConversation(tx as unknown as Db, { id: keptAfter, companyId: issue.companyId, agentId }, issue.id,
                  { personId: opts.requestedByActorId, byPerson: opts.requestedByActorType === "user", commentId: wakeCommentId ?? null })) {
              delete enrichedContextSnapshot.forceFreshSession;
              enrichedContextSnapshot.crashStartKept = keptAfter;
            } else enrichedContextSnapshot.forceFreshSession = true;
          } else if (stoppedFall && enrichedContextSnapshot.forceFreshSession !== true) enrichedContextSnapshot.crashStartKept = explicitContinuation!.previousRunId;

          // Recovery, Retry and a person's follow-up meet here under the task lock. Only
          // withdraw an implicit reset; /new and external chat isolation still win.
          const failedSource = explicitContinuation?.previousRunId ?? reconciledSourceRunId ?? continuationToDeliver?.sourceRunId
            ?? personRetryQuestionSource?.sourceRunId;
          // The owner's new message authorizes a new thread, not a pointer
          // that replaced the one the waiting comment could no longer verify.
          if (afterSessionHandback) freshAskedFor(enrichedContextSnapshot);
          else if (failedSource && !taskRetryKeepsSession && !keptCrash && !failedChatRetry && !durableRequest && agent.adapterType === "paperclip_runner"
            && opts.contextSnapshot?.forceFreshSession !== true && enrichedContextSnapshot.previousRunId === failedSource) {
            const retry = personRetryQuestionSource && !personRetryQuestionSource.automatic && !failedChatRetry
              ? opts.taskRetryRequestId ? "task" : opts.failedRunId ? "detail" : undefined : undefined;
            // A comment or Retry can adopt the recovery before its scheduled delivery.
            // It must not re-pin the very backup the recovery could not open.
            const [source] = await tx.select({ errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error,
              resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["nativeExactResumeRefusal", "providerFailure"]) })
              .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, failedSource),
                eq(heartbeatRuns.agentId, agentId), eq(boundRunIssueIdSql(), issue.id)));
            // The earlier control-only getRun intentionally omits providerFailure.
            if (source && retry === "detail" && failedSource === opts.failedRunId) retryFreshWhy = exactRetryReason(source.resultJson);
            const refused = source && runRefusedBackup(source);
            const saved = !refused && await preTurnRetrySession(tx, { companyId: issue.companyId, issueId: issue.id, agentId, runId: failedSource, retry }, true);
            if (refused) {
              enrichedContextSnapshot.forceFreshSession = true;
              if (opts.taskRetryRequestId) retryFreshWhy = "unusable";
              enrichedContextSnapshot.refusedBackupSourceRunId = failedSource;
            } else if (saved && !retry && !deliveryId && differentCommenter) {
              enrichedContextSnapshot.forceFreshSession = true;
            } else if (saved) {
              delete enrichedContextSnapshot.forceFreshSession;
              enrichedContextSnapshot.preTurnRetrySession = retry || deliveryId
                ? { ...saved, failedStartId: failedSource, personRetry: !!retry } : saved;
            } else if (source?.errorCode === NATIVE_CHECKPOINT_RESUME_REFUSED && enrichedContextSnapshot.forceFreshSession === true) {
              // Fork: the "New session" line then says why this answer comes in a new conversation.
              enrichedContextSnapshot.refusedBackupSourceRunId = failedSource;
            }
          }
          noteRetryFreshReason(enrichedContextSnapshot, retryFreshWhy);

          if (opts.queuedCommentInterruptId && issue.status === "done") {
            const reopened = await issuesSvc.updateForCompany(issue.id, issue.companyId,
              { status: "todo", executionState: null }, tx, issueActivityPublications, issuePostCommitActions);
            if (!reopened) throw conflict("The task changed before its saved message could start");
            await logActivity(tx as unknown as Db, {
              companyId: issue.companyId, actorType: "user", actorId: opts.requestedByActorId!,
              action: "issue.updated", entityType: "issue", entityId: issue.id,
              details: { status: "todo", previousStatus: "done", source: "queued_comment_send", queueId: opts.queuedCommentInterruptId },
            }, issueActivityPublications);
          }

          const owedBySource = personRetryQuestionSource
            ? await (await import("../fresh-continuation-retry-fold.js")).personRetryOwedQuestionIds(tx as unknown as Db,
              { companyId: issue.companyId, issueId: issue.id, agentId, ...personRetryQuestionSource,
                ...(modelCorrection ? { unstopped: true } : {}) }) : null;
          if (modelCorrection && !owedBySource?.length) {
            await writeDeferredExecutionWait(tx as unknown as Db, { companyId: issue.companyId, requestId: opts.taskRetryRequestId! },
              { reason: "retry_source_changed", message: "There is no longer an unanswered message for this Retry." },
              { replace: true, publications: issueActivityPublications });
            return { kind: "deferred" as const };
          }
          // A pre-turn failure already named these comments in its run, so the
          // legacy delivery filter would discard them. Whether the Retry or a
          // new comment wins admission, carry only the still-owed input.
          const retryQuestionCommentIds = owedBySource ?? [];
          // A task's source run stopped before provider work (a native startup refusal, a quota stop) never
          // delivered its person's input. The person's own Retry is that input's next turn.
          // It then takes only that person's saved comments; another person's comment keeps its own turn.
          let heldInputAuthorId: string | undefined;
          if (opts.taskRetryRequestId && taskRetryActorId && personRetryQuestionSource && !owedBySource && !failedChatRetry) {
            const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
              eq(heartbeatRuns.id, personRetryQuestionSource.sourceRunId), eq(heartbeatRuns.agentId, agentId)));
            // Fork: the Retry after an undelivered opening carries its own
            // author's words as wake input, not just as historical context.
            // Reuse the restart author, deletion and delivery checks below.
            if (source && !personRetryQuestionSource.automatic && enrichedContextSnapshot.preTurnRetrySession &&
                source.id === failedSource && source.responsibleUserId === taskRetryActorId) {
              const opening = parseObject(source.contextSnapshot);
              restartCommentIds = [...new Set([...extractWakeCommentIds(opening), ...queuedCommentIdsFromRunContext(opening)])];
            }
            const carried = source
              ? await undeliveredPreProviderInput(tx as unknown as Db, { run: source, issueId: issue.id, author: taskRetryActorId }) : {};
            if (carriesInput(carried)) {
              const { wakeCommentIds, wakeCommentId: _latest, commentId: _comment, ...question } = carried;
              for (const id of Array.isArray(wakeCommentIds) ? wakeCommentIds as string[] : []) {
                if (!retryQuestionCommentIds.includes(id)) retryQuestionCommentIds.push(id);
              }
              Object.assign(enrichedContextSnapshot, question);
              heldInputAuthorId = taskRetryActorId;
            }
          }
          let liveRestartIds: string[] = [], liveAgentIds: string[] = [];
          let heldRunId: string | null = null;
          let interruptedFollowupCommentId: string | undefined;
          if (restartCommentIds.length && taskRetryActorId) {
            const live = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
              eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
              eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, taskRetryActorId),
              isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
              inArray(issueComments.id, restartCommentIds)));
            liveRestartIds = live.map(row => row.id);
          } else if (!personRetryQuestionSource && wakeCommentId && reason === "issue_commented" && !durableRequest &&
              !opts.queuedCommentInterruptId && !recovery.conversationResetCommentId &&
              (opts.requestedByActorType === "user" || opts.requestedByActorType === "agent") && opts.requestedByActorId) {
            const { agentWroteInRun, interruptedCommentsForFollowup } = await import("./restart-interrupted-turn.js");
            // Fork: also a message that an agent wrote in a run, be it the earlier one or the new one.
            const byAgent = opts.requestedByActorType === "agent";
            const userId = !byAgent ? opts.requestedByActorId
              : await agentWroteInRun(tx, issue.companyId, issue.id, wakeCommentId) ? issue.conversationUserId : null;
            const interrupted = userId ? await interruptedCommentsForFollowup(tx, {
              companyId: issue.companyId, issueId: issue.id, agentId, userId, byAgent,
            }) : null;
            // Fork: without files to save there is no explicit continuation that would ask for a new conversation after a second fallen opening.
            // A message that came back after the server's own start has its one more try (crash-start-returned.fork.ts).
            if (userId && enrichedContextSnapshot.crashStartKept === undefined && await fellOpeningTwice(tx, { companyId: issue.companyId, issueId: issue.id, agentId }))
              Object.assign(enrichedContextSnapshot, freshAfterUnfinishedRun(enrichedContextSnapshot));
            if (interrupted) {
              liveRestartIds = interrupted.ids;
              liveAgentIds = interrupted.agentIds ?? [];
              heldRunId = interrupted.heldRunId;
              interruptedFollowupCommentId = wakeCommentId;
            }
          }
          if (liveRestartIds.length) {
            if (isConversation(issue)) {
              const owed = await unansweredHandedInputs(tx, issue.companyId, issue.id, liveRestartIds.filter(id => !liveAgentIds.includes(id)));
              if (liveAgentIds.length) {
                const delivered = await deliveredQueuedCommentIds(tx, { companyId: issue.companyId, issueId: issue.id, agentId, commentIds: liveAgentIds });
                owed.push(...liveAgentIds.filter(id => !delivered.has(id)));
              }
              // The answer check returns chronological order. For a follow-up it
              // decides membership only: the user may have reordered the queue.
              if (interruptedFollowupCommentId) {
                const remaining = new Set(owed);
                liveRestartIds = liveRestartIds.filter(id => remaining.has(id));
              } else liveRestartIds = owed;
            } else {
              const delivered = await deliveredQueuedCommentIds(tx, {
                companyId: issue.companyId, issueId: issue.id, agentId, commentIds: liveRestartIds,
              });
              liveRestartIds = liveRestartIds.filter(id => !delivered.has(id));
            }
            if (!heldRunId) {
              for (const id of liveRestartIds) if (!retryQuestionCommentIds.includes(id)) retryQuestionCommentIds.push(id);
            }
          }
          const authorizedRetryRunId = failedChatRetry ? durableRequest!.failedRunRetry!.failedRunId : opts.failedRunId;
          const runContext = savedPerson ? { ...enrichedContextSnapshot, savedPersonDecision: savedPerson }
            : workspaceWait ? { ...enrichedContextSnapshot, ...workspaceWaitContext(workspaceWait) } : enrichedContextSnapshot;
          // Fork: messages stay saved until a turn takes them, so none is lost when this start falls too.
          const leavesWaitingMessages = Boolean(keptCrash && reconciledSourceRunId) && opts.requestedByActorType !== "user";
          if (leavesWaitingMessages) Object.assign(runContext, { leavesWaitingMessages });
          const newRun = await freshRecovery.admitFresh({
            receipt: {
              agentId,
              source,
              triggerDetail,
              reason,
              payload: pausedAnswerId ? { ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: enrichedContextSnapshot } : payload,
              requestedByActorType: opts.requestedByActorType ?? null,
              requestedByActorId: opts.requestedByActorId ?? null,
              idempotencyKey: opts.idempotencyKey ?? null,
            },
            issue: { id: issue.id, assigneeAgentId: issue.assigneeAgentId, isConversation: isConversation(issue) },
            durableReceipt: receiptRequest,
            durableChatReceiptId: durableRequest?.id,
            savedPersonId: savedPerson?.wakeId ?? savedResultAnswerId ?? cameBackAnswerId ?? pausedAnswerId,
            // Fork: the run that a stalled turn owes takes the messages that waited behind that turn.
            allowRunCoalescing: opts.issueStateGuard?.noRunAfterRunId ? true : opts.allowRunCoalescing,
            retryOnlySource: Boolean(modelCorrection),
            executionWaitRequestId,
            queuedCommentInterruptId: opts.queuedCommentInterruptId,
            queuedCommentRequestId: opts.queuedCommentRequestId ?? pausedAnswerId,
            boardRetryReceiptId: failedChatRetry ? undefined : opts.taskRetryRequestId,
            retryQuestionCommentIds,
            heldInputAuthorId: stalledConversationAuthorId ?? heldInputAuthorId,
            oneAuthorInput: keepsInputToOnePerson(agent),
            interruptedFollowupCommentId,
            leavesWaitingMessages,
            failedChatRetryReceiptId: failedChatRetry ? opts.taskRetryRequestId : undefined,
            ownsReconstructionContinuation: Boolean(ownsReconstructionContinuation),
            conversationResetCommentId: recovery.conversationResetCommentId,
            explicitContinuationRunId: explicitContinuation ? explicitContinuationRunId : null,
            retryOfRunId: authorizedRetryRunId ?? automaticParentRunId,
            authorizedRetryRunId,
            reconciledActionId: reconciledRecoveryActionId,
            recordedDecision,
            contextSnapshot: runContext,
            // Fork: a report that waited with a refused turn has nobody else to deliver it: whoever starts the task again starts the turn it waits for.
            takesChildReports: async () => ["user", "agent"].includes(String(opts.requestedByActorType))
              && await lastTurnRefused(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId }) !== null,
            async authorizeAdoption(adopted) {
              // A Retry can take comments without naming any. Ordinary task
              // wakes can also take more than the one that triggered them.
              for (const wake of adopted) {
                const session = await savedInputSessionDecision(tx as unknown as Db, issue, agentId,
                  parseObject(wake.payload), opts.taskRetryRequestId ? "retry" : "admission", wake.id);
                if (session === "proceed") continue;
                if (session === "fresh" && !runContext.preTurnRetrySession) {
                  freshAskedFor(runContext);
                  continue;
                }
                if (typeof session === "object" && runContext.forceFreshSession !== true &&
                    (!runContext.preTurnRetrySession || samePreTurnWriter(runContext.preTurnRetrySession, session))) {
                  runContext.preTurnRetrySession ??= session;
                  continue;
                }
                if (opts.taskRetryRequestId) {
                  await tx.update(agentWakeupRequests).set({ status: "failed", error: "saved_session_unverified",
                    finishedAt: new Date(), updatedAt: new Date() }).where(and(eq(agentWakeupRequests.id, opts.taskRetryRequestId),
                    eq(agentWakeupRequests.companyId, agent.companyId), eq(agentWakeupRequests.agentId, agentId),
                    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)));
                } else if (wakeCommentId && !executionWaitRequestId) {
                  await deferBlockedExecution(continuationHold());
                }
                return false;
              }
              return true;
            },
            resolveSessionIdBefore: () => resolveSessionBefore(tx),
            continuationAttempt,
            reconciledSourceRunId,
            reconciledRestoreRetryCount,
            initialRunnerProfileJson: allowsIssueInteractionWake(
              enrichedContextSnapshot,
              ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
            )
              ? { aiConnectionNonAssigneeCommentWake: issue.assigneeAgentId !== agentId }
              : undefined,
            resolveResponsibleUserId: () => resolveQueuedResponsibleUserId(issue, tx),
            async recordContinuationDelivery(runId) {
              // Bind an automatic crash continuation to its run before dispatch can read the decision.
              if (ownsReconstructionContinuation || (keptCrash && reconciledSourceRunId)) {
                await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
                  continuationDelivery: "delivered", continuationRunId: runId,
                })}::jsonb` }).where(and(eq(issueRecoveryActions.companyId, issue.companyId),
                  eq(issueRecoveryActions.id, String(enrichedContextSnapshot.recoveryActionId)),
                  sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`));
              }
              if (continuationToDeliver)
                await deliverContinuationAsRun(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
                  runId, continuation: continuationToDeliver });
              else if (reconciledSourceRunId)
                await foldWaitingRetriesIntoRecordedContinuation(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id,
                  runId, recoveryActionId: readNonEmptyString(enrichedContextSnapshot.recoveryActionId), sourceRunId: reconciledSourceRunId });
            },
          });
          if (!newRun) return { kind: "deferred" as const };
          if (opts.requestedByActorType === "user" && issue.assigneeAgentId === agentId && !issue.conversationAgentId)
            await carrySavedStarts(tx as unknown as Db, newRun, issue.id);
          if (runContext.preTurnRetrySession != null) {
            // The receiver ID exists now. No child may inherit this run's writer.
            await tx.update(heartbeatRuns).set({ contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot},
              '{preTurnRetrySession,receivingRunId}', to_jsonb(${newRun.id}::text))` })
              .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, newRun.id)));
          }
          // Fork: bind a promoted answer (or one that lifted its own files
          // block) to the actual receipt and the resulting locked decision.
          if (cameBackAnswerId) newRun.contextSnapshot = await liftBlockForReturnedAnswer(tx as unknown as Db, issue, newRun) ?? newRun.contextSnapshot;
          else if (explicitContinuation?.savedAnswerActionId) {
            const task = await lockIssue();
            const lifted = issue.status === "blocked" && task?.status === "todo";
            if (savedResultAnswerId || lifted) {
              const { bindSavedAnswer } = await import("../superseded-preserved-result.fork.js");
              newRun.contextSnapshot = await bindSavedAnswer(tx as unknown as Db, task, newRun,
                explicitContinuation.savedAnswerActionId, lifted);
            }
          }
          // Fork: bind only this newly admitted person's Retry to a verified
          // predecessor. Leave the reset in place on disk for older workers.
          if ((opts.taskRetryRequestId || opts.failedRunId) && personRetryQuestionSource && !personRetryQuestionSource.automatic &&
            !failedChatRetry && !continuationToDeliver && !modelCorrection && agent.adapterType === "paperclip_runner" &&
            opts.contextSnapshot?.forceFreshSession !== true && enrichedContextSnapshot.forceFreshSession === true) {
            const { personRetryCheckpoint } = await import("../native-runtime/person-retry-checkpoint.fork.js");
            const proof = await personRetryCheckpoint(tx as unknown as Db, { companyId: issue.companyId, agentId, issueId: issue.id,
              runId: newRun.id, sourceId: personRetryQuestionSource.sourceRunId, actor: personRetryQuestionSource.userId });
            if (proof) await tx.update(heartbeatRuns).set({
              runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ personRetryCheckpoint: proof })}::jsonb`,
            }).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, newRun.id), eq(heartbeatRuns.agentId, agentId)));
          }
          // The new run is now the latest attempt under this issue lock. Leave
          // one visible record for the person, not a wake or a task-wide hold.
          if (heldRunId && liveRestartIds.length) {
            const links = liveRestartIds.map((id, index) => `[Message ${index + 1}](#comment-${id})`).join(", ");
            const [notice] = await insertIssueComment(tx, {
              companyId: issue.companyId, issueId: issue.id, authorType: "system",
              body: `Paperclip could not confirm whether the failed run acted on ${links}. ` +
                "The new message was queued separately. Check the failed run before resending the earlier request.",
              presentation: { kind: "system_notice", tone: "warning", title: "Check before resending", detailsDefaultOpen: true },
              // A run status disappears when another run starts. This is a
              // message for the person, with a link to the run, not its status.
              metadata: { version: 1, recoveryResponsibility: "user",
                sections: [{ title: "Review", rows: [runLinkRow("Failed run", { id: heldRunId, agentId, status: "failed" })] }] },
            });
            await logActivity(tx as unknown as Db, {
              companyId: issue.companyId, actorType: "system", actorId: "system", action: "issue.comment_added",
              entityType: "issue", entityId: issue.id,
              details: { commentId: notice.id, source: "interrupted_input_held", sourceRunId: heldRunId,
                heldCommentIds: liveRestartIds, successorRunId: newRun.id },
            }, issueActivityPublications);
          }
          if (modelCorrection) {
            // Like Send, the admitted turn saves the choice to this chat, not to the agent.
            // The click also remains on the run's own receipt so a later edit can't change this turn.
            const chatOverrides = applyPiChatModelCorrection(modelRetryChat?.overrides, modelCorrection.resolvedModel, modelCorrection.effort);
            const updated = await issuesSvc.updateForCompany(issue.id, issue.companyId,
              { assigneeAdapterOverrides: chatOverrides }, tx, issueActivityPublications, issuePostCommitActions);
            if (!updated) throw conflict("The chat changed before Retry could start.");
          }
          if (personRetryQuestionSource && (owedBySource !== null || !personRetryQuestionSource.unstopped)) await (await import("../native-runtime/native-status-retry-supersession.js"))
            .retireNativeStatusRetriesContinuedBy(tx as unknown as Db, { companyId: issue.companyId, issueId: issue.id, agentId, sourceRunIds: [personRetryQuestionSource.sourceRunId] });

          newlyQueuedRun = newRun;
          if (
            canDirectClaimInteractiveRun &&
            issue.assigneeAgentId === agentId &&
            (issue.status === "todo" || issue.status === "in_progress") &&
            !issue.executionRunId &&
            issue.workspacePendingSelection == null &&
            !isConversation(issue) &&
            !(typeof issue.originKind === "string" && issue.originKind.startsWith("routine")) &&
            !explicitContinuation &&
            !continuationToDeliver &&
            !reconciledSourceRunId &&
            !newRun.retryOfRunId &&
            !savedPerson && !runContext.preTurnRetrySession && !runContext.workspaceWaitIssueId &&
            issue.originKind !== PRIMARY_AGENT_LINK_ORIGIN_KIND &&
            Boolean(newRun.wakeupRequestId) &&
            !isRunAdmissionClosed(agentId) &&
            // Fork: as in claimQueuedRun. Another server still has the task's last run in hands, so this one waits in line.
            !await predecessorSettlingElsewhere(tx, newRun, issue.id)
          ) {
            const directQueuedCommentIds = queuedCommentIdsFromRunContext(newRun.contextSnapshot);
            const singleInitiatingUserCommentOnly =
              directQueuedCommentIds.length === 0 ||
              (directQueuedCommentIds.length === 1 &&
                Boolean(wakeCommentId) &&
                directQueuedCommentIds[0] === wakeCommentId);
            let chatControlProfilePatch: Record<string, unknown> = {};
            if (singleInitiatingUserCommentOnly) {
              const [proof, directCommentRows] = await Promise.all([
                newRun.invocationSource === "automation"
                  ? readChatControlRecoveryStop(
                      tx as unknown as Db,
                      {
                        companyId: agent.companyId,
                        issueId: issue.id,
                        agentId,
                        sourceRunId: newRun.id,
                      },
                      true,
                      { lockedInTransaction: true, run: newRun },
                    )
                  : Promise.resolve({ kind: "clear" as const }),
                directQueuedCommentIds.length === 1
                  ? tx
                      .select({
                        id: issueComments.id,
                        deletedAt: issueComments.deletedAt,
                        authorUserId: issueComments.authorUserId,
                        authorAgentId: issueComments.authorAgentId,
                      })
                      .from(issueComments)
                      .where(
                        and(
                          eq(issueComments.companyId, agent.companyId),
                          eq(issueComments.issueId, issue.id),
                          inArray(issueComments.id, directQueuedCommentIds),
                        ),
                      )
                  : Promise.resolve([]),
              ]);
              const liveUserCommentIds = new Set(
                directCommentRows
                  .filter(
                    (row) =>
                      !row.deletedAt &&
                      row.authorAgentId == null &&
                      row.authorUserId === opts.requestedByActorId,
                  )
                  .map((row) => row.id),
              );
              const queuedCommentsLive = directQueuedCommentIds.every((id) =>
                liveUserCommentIds.has(id),
              );
              const chatControlClear = proof.kind === "clear" && queuedCommentsLive;
              if (chatControlClear && newRun.invocationSource === "automation") {
                chatControlProfilePatch = {
                  [CHAT_CONTROL_RECOVERY_ADMISSION_KEY]: chatControlRecoveryAdmission(newRun, "required"),
                };
              }
              if (chatControlClear) {
                let slotAvailable = true;
                try {
                  await withExternalAdmissionGuard(
                    tx as unknown as Parameters<Parameters<Db["transaction"]>[0]>[0],
                    agent.companyId,
                    agentId,
                    async () => {
                      await assertNoExternalOverlapAndRunSlotFree(
                        tx as unknown as Parameters<Parameters<Db["transaction"]>[0]>[0],
                        newRun,
                      );
                    },
                  );
                } catch (err) {
                  if (err instanceof AgentRunSlotsFull || err instanceof HttpError) {
                    slotAvailable = false;
                  } else {
                    throw err;
                  }
                }
                if (slotAvailable) {
                  const claimedAt = new Date();
                  const directProfilePatchJson = JSON.stringify({
                    ...chatControlProfilePatch,
                    adapterDispatch: { adapterType: agent.adapterType },
                  });
                  await Promise.all([
                    notifyChatRunMilestones(tx, {
                      companyId: newRun.companyId,
                      runId: newRun.id,
                      issueId: issue.id,
                    }),
                    notifyStatusCardIssueChange(tx, newRun.companyId),
                    notifyExternalConversationSettlement(tx, {
                      companyId: newRun.companyId,
                      issueId: issue.id,
                      runId: newRun.id,
                    }),
                    notifyStrandedAgentStatus(tx, {
                      companyId: newRun.companyId,
                      agentId: newRun.agentId,
                    }),
                  ]);
                  const [, [claimedRun]] = await Promise.all([
                    tx
                      .update(agentWakeupRequests)
                      .set({ status: "claimed", claimedAt, updatedAt: claimedAt })
                      .where(
                        and(
                          eq(agentWakeupRequests.id, newRun.wakeupRequestId!),
                          eq(agentWakeupRequests.companyId, newRun.companyId),
                          eq(agentWakeupRequests.agentId, newRun.agentId),
                          ne(agentWakeupRequests.status, "cancelled"),
                        ),
                      ),
                    tx
                      .update(heartbeatRuns)
                      .set({
                        status: "running",
                        runnerProfileJson: sql`(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object' then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) || ${directProfilePatchJson}::jsonb`,
                        ...legacyControllerClaim(newRun.runtimeMode),
                        startedAt: claimedAt,
                        updatedAt: claimedAt,
                      })
                      .where(and(eq(heartbeatRuns.id, newRun.id), eq(heartbeatRuns.status, "queued")))
                      .returning(),
                    tx
                      .update(issues)
                      .set({
                        executionRunId: newRun.id,
                        executionAgentNameKey: agentNameKey,
                        executionLockedAt: claimedAt,
                        updatedAt: claimedAt,
                      })
                      .where(and(eq(issues.id, issue.id), eq(issues.companyId, agent.companyId))),
                  ]);
                  if (claimedRun) {
                    await stampReadTrackedRun(tx as unknown as Db, { companyId: newRun.companyId, runId: newRun.id });
                    directClaimedRun = claimedRun;
                    return { kind: "queued" as const, run: claimedRun };
                  }
                }
              }
            }
          }

          return { kind: "queued" as const, run: newRun };
        },
        {
          saved: () => admission?.saved?.(),
          publishIssueActivity() {
            for (const publication of issueActivityPublications) publishActivity(publication);
          },
          publishQueuedComments() {
            if (issueId) publishQueuedCommentsUpdated(issueId);
          },
          async executeIssueActions() {
            // Input and the opening fence are durable. Never wait for a
            // sandbox or provider acknowledgement while holding the issue.
            if (openingCapToStop) await cancelRunInternal(openingCapToStop, CAP_START_MESSAGE, {
              expectedStatus: "running", finishRecordedStop: true, errorCode: CAP_START_REFUSED,
            });
            await executeIssuePostCommitActions(db, issuePostCommitActions);
            // Agent-authored comments from either HTTP or plugin callers use
            // one post-commit door. admitIssueWake awaits its transaction before
            // executing these effects; comment creation has already committed.
            // Never steer under admission's issue lock: this use case owns it.
            if (wakeCommentId && isAutomaticSteeringWake(reason, enrichedContextSnapshot) &&
                !opts.idempotencyKey?.startsWith(CONVERSATION_COMMENT_KEY_PREFIX)) {
              try {
                const { reconsiderQueuedCommentSteering } = await import("../../modules/wake-queue/index.js");
                await reconsiderQueuedCommentSteering(db, { companyId: agent.companyId, issueId: issueId!, agentId });
              } catch (err) {
                logger.warn({ err, issueId, commentId: wakeCommentId }, "automatic comment steering left message queued");
              }
            }
            if (!oldestPersonWake) return;
            // The newer receipt is committed before retrying the oldest. Normal
            // admission rechecks ownership/recovery and consumes that exact
            // receipt, so concurrent promoters cannot deliver it twice. Keep
            // its context (especially forceFreshSession), never the new wake's.
            const wake = oldestPersonWake;
            try {
              if (await stillHeldByRecovery(db, wake, issueId!)) return;
              if (wake.idempotencyKey?.startsWith("chat-inbound:")) {
                await resumeDeferredChatWake(db, { companyId: wake.companyId, issueId: issueId!,
                  requestId: wake.id, agentId: wake.agentId });
              } else {
                await resumeSavedPersonWake(wake);
              }
            } catch (err) {
              logger.warn({ err, requestId: wake.id, issueId }, "oldest saved person message could not resume");
            }
          },
          cancelledRuns: cancelledRunsToEmit,
          emitCancelledRun: (run) => emitAgentTaskRun(db, run),
          readRun: getRun,
          publishQueuedRun(run) {
            publishLiveEvent({
              companyId: run.companyId,
              type: "heartbeat.run.queued",
              payload: {
                runId: run.id,
                agentId: run.agentId,
                invocationSource: run.invocationSource,
                triggerDetail: run.triggerDetail,
                wakeupRequestId: run.wakeupRequestId,
              },
            });
          },
          attachSetupRequest: () => attachQueuedSetupRequest(agent),
          dispatch: async () => {
            if (directClaimedRun) {
              const claimed = directClaimedRun;
              if (isRunAdmissionClosed(agentId)) {
                await releaseRunClaimedJustBeforeSuppression(claimed.id);
                return;
              }
              publishLiveEvent({
                companyId: claimed.companyId,
                type: "heartbeat.run.status",
                payload: {
                  runId: claimed.id,
                  agentId: claimed.agentId,
                  status: claimed.status,
                  invocationSource: claimed.invocationSource,
                  triggerDetail: claimed.triggerDetail,
                  error: claimed.error ?? null,
                  errorCode: claimed.errorCode ?? null,
                  startedAt: claimed.startedAt
                    ? new Date(claimed.startedAt).toISOString()
                    : null,
                  finishedAt: claimed.finishedAt
                    ? new Date(claimed.finishedAt).toISOString()
                    : null,
                },
              });
              publishRunLifecyclePluginEvent(claimed);
              startClaimedRun(claimed, agent);
              return;
            }
            return startNextQueuedRunForAgent(
              agent.id,
              false,
              false,
              newlyQueuedRun ? { run: newlyQueuedRun, agent } : undefined,
            );
          },
        },
      ));
    }

    if (durableRequest) throw new Error("chat_inbound_wakeup_binding_denied");

    const activeRuns = await db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, agent.companyId),
          eq(heartbeatRuns.agentId, agentId),
          sql`${heartbeatRuns.status} IN ('queued', 'running', 'scheduled_retry')`,
        ),
      )
      .orderBy(desc(heartbeatRuns.createdAt));

    const sameScopeQueuedRun = activeRuns.find(
      (candidate) =>
        candidate.status === "queued" &&
        isSameTaskScope(runTaskKey(candidate), taskKey),
    );
    const sameScopeScheduledRetryRun = activeRuns.find(
      (candidate) =>
        candidate.status === "scheduled_retry" &&
        isSameTaskScope(runTaskKey(candidate), taskKey),
    );
    const sameScopeRunningRun = activeRuns.find(
      (candidate) =>
        candidate.status === "running" &&
        isSameTaskScope(runTaskKey(candidate), taskKey),
    );
    const shouldQueueFollowupForRunningWake =
      Boolean(sameScopeRunningRun) &&
      !sameScopeQueuedRun &&
      shouldQueueFollowupForRunningIssueWake({
        contextSnapshot: enrichedContextSnapshot,
        wakeCommentId,
      });
    // Unscoped manual wakes need their own receipt and execution identity too.
    const rawCoalescedTarget =
      opts.allowRunCoalescing === false || opts.manualUserWake
        ? null
        : (sameScopeQueuedRun ??
          sameScopeScheduledRetryRun ??
          (shouldQueueFollowupForRunningWake
            ? null
            : (sameScopeRunningRun ?? null)));

    // A reviewed chat run attests one conversation, so never fold another
    // conversation's reply into it; that reply queues its own run instead.
    const coalescedTargetRun = rawCoalescedTarget &&
      (beforeCapTurn(rawCoalescedTarget) || hasRetainedExternalChatRetry(rawCoalescedTarget.contextSnapshot) ||
        wakeChatConversationsConflict(rawCoalescedTarget.contextSnapshot, enrichedContextSnapshot))
      ? null
      : filterZombieCoalesceTarget(rawCoalescedTarget, await liveHereOrElsewhere(db, rawCoalescedTarget, liveRunExecutions)); // Fork: another server's run

    if (coalescedTargetRun) {
      const mergedContextSnapshot = mergeCoalescedContextSnapshot(
        coalescedTargetRun.contextSnapshot,
        enrichedContextSnapshot,
        {
          preserveExistingInteractionContinuation:
            coalescedTargetRun.status === "queued" ||
            coalescedTargetRun.status === "scheduled_retry",
        },
      );
      const mergedRun = await db
        .update(heartbeatRuns)
        .set({
          contextSnapshot: runContextWithRedactionHistory(mergedContextSnapshot),
          updatedAt: new Date(),
        })
        .where(eq(heartbeatRuns.id, coalescedTargetRun.id))
        .returning()
        .then((rows) => rows[0] ?? coalescedTargetRun);

      await db.insert(agentWakeupRequests).values({
        ...durableReceiptFields,
        companyId: agent.companyId,
        agentId,
        source,
        triggerDetail,
        reason,
        payload,
        status: "coalesced",
        coalescedCount: 1,
        requestedByActorType: opts.requestedByActorType ?? null,
        requestedByActorId: opts.requestedByActorId ?? null,
        idempotencyKey: opts.idempotencyKey ?? null,
        runId: mergedRun.id,
        finishedAt: new Date(),
      });
      return recheckUsageWaitOnReply(mergedRun);
    }

    const queuedRunId = randomUUID();
    const queueOutcome = await db.transaction<ReturnType<typeof skippedWake> | { kind: "queued"; run: HeartbeatRun }>(async (tx) => {
      await assertPrimaryAgentLinkAuthority(tx as unknown as Db);
      await notifyRunDispatch(tx, { companyId: agent.companyId, agentId, issueId: readNonEmptyString(enrichedContextSnapshot.issueId),
        runId: readNonEmptyString(enrichedContextSnapshot.issueId) ? undefined : queuedRunId });
      await tx.execute(
        sql`select id from agents where id = ${agentId} and company_id = ${agent.companyId} for update`,
      );
      // A company that is not active admits no run, and a deletion archives its company first (see deleteCompany). The unlocked
      // status read above is only the cheap path.
      if (!(await companyAdmitsRuns(tx, agent.companyId))) return skippedWake("company.inactive");

      const dailyCapBlock = await getHeartbeatDailyCapBlock(
        agent,
        policy,
        {},
        tx,
      );
      if (dailyCapBlock) {
        if (opts.idempotencyKey?.startsWith(CONVERSATION_COMMENT_KEY_PREFIX)) throw dailyLimitConversationRefusal(dailyCapBlock);
        const now = new Date();
        await tx.insert(agentWakeupRequests).values({
          ...durableReceiptFields,
          companyId: agent.companyId,
          agentId,
          source,
          triggerDetail,
          reason: dailyCapBlock.reason,
          payload: {
            ...(payload ?? {}),
            heartbeatSkip: {
              reason:
                "Per-agent heartbeat daily cap reached before adapter invocation.",
              observed: dailyCapBlock.observed,
              limit: dailyCapBlock.limit,
            },
          },
          status: "skipped",
          requestedByActorType: opts.requestedByActorType ?? null,
          requestedByActorId: opts.requestedByActorId ?? null,
          idempotencyKey: opts.idempotencyKey ?? null,
          finishedAt: now,
        });
        if (source === "timer") {
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
          await tx
            .update(agents)
            .set({
              lastHeartbeatAt: now,
              updatedAt: now,
            })
            .where(eq(agents.id, agentId));
        }
        return skippedWake(dailyCapBlock.reason);
      }

      const wakeupRequest = await tx
        .insert(agentWakeupRequests)
        .values({
          ...durableReceiptFields,
          companyId: agent.companyId,
          agentId,
          source,
          triggerDetail,
          reason,
          payload,
          status: "queued",
          requestedByActorType: opts.requestedByActorType ?? null,
          requestedByActorId: opts.requestedByActorId ?? null,
          idempotencyKey: opts.idempotencyKey ?? null,
        })
        .returning()
        .then((rows) => rows[0]);

      const newRun = await tx
        .insert(heartbeatRuns)
        .values({
          id: queuedRunId,
          companyId: agent.companyId,
          agentId,
          scopeKind: readNonEmptyString(enrichedContextSnapshot.issueId) ? "issue" : "company",
          issueId: readNonEmptyString(enrichedContextSnapshot.issueId),
          invocationSource: source,
          triggerDetail,
          status: "queued",
          responsibleUserId: await resolveQueuedResponsibleUserId(null, tx),
          wakeupRequestId: wakeupRequest.id,
          contextSnapshot: enrichedContextSnapshot,
          sessionIdBefore: await resolveSessionBefore(tx),
          continuationAttempt,
        })
        .returning()
        .then((rows) => rows[0]);

      const continuedIssueId = readNonEmptyString(enrichedContextSnapshot.issueId);
      if (continuedIssueId && readNonEmptyString(enrichedContextSnapshot.freshContinuationIsolation)) {
        await tx.execute(sql`select id from issues where company_id = ${agent.companyId} and id = ${continuedIssueId} for update`);
        await foldWaitingRetriesIntoContinuation(tx as unknown as Db, { companyId: agent.companyId, issueId: continuedIssueId, runId: newRun.id,
          sourceRunId: readNonEmptyString(enrichedContextSnapshot.previousRunId) });
      }

      await tx
        .update(agentWakeupRequests)
        .set({
          runId: newRun.id,
          updatedAt: new Date(),
        })
        .where(eq(agentWakeupRequests.id, wakeupRequest.id));

      return { kind: "queued" as const, run: newRun };
    });

    if (queueOutcome.kind === "skipped") return null;
    admission?.saved?.();
    const newRun = queueOutcome.run;

    publishLiveEvent({
      companyId: newRun.companyId,
      type: "heartbeat.run.queued",
      payload: {
        runId: newRun.id,
        agentId: newRun.agentId,
        invocationSource: newRun.invocationSource,
        triggerDetail: newRun.triggerDetail,
        wakeupRequestId: newRun.wakeupRequestId,
      },
    });

    await attachQueuedSetupRequest(agent);
    await startNextQueuedRunForAgent(agent.id, false, false, { run: newRun, agent });

    return newRun;
  }

  /**
   * Native status commitment deliberately persists dependency/parent wake
   * intents in the same transaction as the authoritative status projection.
   * Those rows are not runnable until the heartbeat scheduler has applied its
   * normal policy, workspace, concurrency, and responsible-user checks. Bridge
   * the durable intent into that scheduler here instead of treating a bare
   * `agent_wakeup_requests` row as if it were already a queued heartbeat run.
   *
   * The intent is claimed before dispatch. A deterministic dispatcher actor id
   * lets a later sweep recover the narrow process-crash window after the real
   * wake was inserted but before the intent was linked to it. Dispatch failure
   * only requeues the intent; it never changes the provider run outcome.
   */
  type NativeStatusWakeDispatchInput = {
    companyId?: string;
    limit?: number;
    staleClaimMs?: number;
    requestId?: string;
    onDeferredDeadline?: (at: number) => void;
    onError?: (error: unknown) => void;
  };
  type NativeStatusWakeDelivery = { runId: string | null; status: string };

  function createNativeStatusWakeBatch() {
    const deliveredByIssueScope = new Map<string, NativeStatusWakeDelivery>();
    return (input: NativeStatusWakeDispatchInput = {}) => dispatchNativeStatusWakeBatch(input, deliveredByIssueScope);
  }

  function throttledDispatchUntil(
    dispatch: Pick<typeof agentWakeupRequests.$inferSelect, "status" | "reason"> & {
      payload?: unknown;
      throttledNextAllowedAt?: string | null;
    },
  ): number | null {
    if (dispatch.status !== "skipped" || dispatch.reason !== "issue_rewake_throttled") return null;
    const raw = dispatch.throttledNextAllowedAt !== undefined
      ? (dispatch.throttledNextAllowedAt ?? "")
      : String(parseObject(parseObject(dispatch.payload).heartbeatSkip).nextAllowedAt ?? "");
    const at = Date.parse(raw);
    return Number.isFinite(at) ? at : null;
  }

  function dispatchPendingNativeStatusWakeups(input: NativeStatusWakeDispatchInput = {}) {
    return createNativeStatusWakeBatch()(input);
  }

  async function dispatchNativeStatusWakeBatch(input: NativeStatusWakeDispatchInput,
    deliveredByIssueScope: Map<string, NativeStatusWakeDelivery>,
  ) {
    const now = new Date();
    const usePrepared = supportsPreparedStatements(db);
    const staleClaimMs = Math.max(1_000, input.staleClaimMs ?? 60_000);
    const candidateLimit = Math.max(1, Math.min(input.limit ?? 100, 500));
    const candidates: Array<{ candidate: typeof agentWakeupRequests.$inferSelect; nativeReviewRepair: boolean }> = usePrepared
      ? await nativeStatusWakeCandidatesStatements(
          db,
          deferredScopeNoCutoffShape(input.companyId, input.requestId),
        ).execute({
          ...(input.companyId ? { companyId: input.companyId } : {}),
          ...(input.requestId ? { requestId: input.requestId } : {}),
          limit: candidateLimit,
        })
      : await db
          .select(nativeStatusWakeFields)
          .from(agentWakeupRequests)
          .where(
            and(
              input.companyId
                ? eq(agentWakeupRequests.companyId, input.companyId)
                : undefined,
              input.requestId ? eq(agentWakeupRequests.id, input.requestId) : undefined,
              eq(agentWakeupRequests.requestedByActorType, "system"),
              eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
              sql`${agentWakeupRequests.status} IN ('queued', 'claimed')`,
              isNull(agentWakeupRequests.runId),
              nativeStatusWakeNotHeldByCompanyPauseSql,
            ),
          )
          .orderBy(...wakeDispatchOrder)
          .limit(candidateLimit);

    let dispatched = 0;
    let recovered = 0;
    let deferred = 0;

    type NativeDispatchRow = Pick<
      typeof agentWakeupRequests.$inferSelect,
      "status" | "reason" | "runId" | "finishedAt" | "error"
    > & { payload?: unknown; throttledNextAllowedAt?: string | null };

    for (const { candidate, nativeReviewRepair } of candidates) {
      const refusal = refusalIntent(candidate);
      const payload = parseObject(candidate.payload);
      const wakeContext = parseObject(payload._paperclipWakeContext);
      const issueId =
        readNonEmptyString(payload.issueId) ??
        readNonEmptyString(payload.taskId) ??
        readNonEmptyString(wakeContext.issueId) ??
        null;
      const dispatchActorId = `native-status-wake-dispatch:${candidate.id}`;
      // Fork: the run that a stalled turn owes stays here, in this outbox, until the stalled run has ended (its executor
      // then calls again). Admitted earlier it would wait behind that run's lock, and a restart would strand it there.
      const stalledRunId = stalledTurnContinuationSource(payload);
      if (stalledRunId) {
        const [stalled] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, candidate.companyId), eq(heartbeatRuns.id, stalledRunId)));
        if (stalled?.status === "running") {
          input.onDeferredDeadline?.(now.getTime() + 15_000);
          deferred += 1;
          continue;
        }
        // The run ended by itself while its stop was under way, and its server may be gone: that stop's hold is no reason to wait.
        await settleStalledHold(db, { companyId: candidate.companyId, runId: stalledRunId });
      }
      const existingDispatch: NativeDispatchRow | null = usePrepared
        ? await nativeStatusWakeDispatchLookupStatement(db)
            .execute({ companyId: candidate.companyId, dispatchActorId })
            .then((rows: NativeDispatchRow[]) => rows[0] ?? null)
        : await db
            .select()
            .from(agentWakeupRequests)
            .where(
              and(
                eq(agentWakeupRequests.companyId, candidate.companyId),
                sql`${agentWakeupRequests.requestedByActorType} = 'system'`,
                sql`${agentWakeupRequests.requestedByActorId} LIKE 'native-status-wake-dispatch:%'`,
                eq(agentWakeupRequests.requestedByActorId, dispatchActorId),
              ),
            )
            .orderBy(desc(agentWakeupRequests.requestedAt))
            .limit(1)
            .then((rows) => rows[0] ?? null);

      const throttledUntil = existingDispatch ? throttledDispatchUntil(existingDispatch) : null;
      if (throttledUntil !== null && throttledUntil > now.getTime()) {
        input.onDeferredDeadline?.(throttledUntil);
        deferred += 1;
        continue;
      }

      if (existingDispatch && throttledUntil === null) {
        const recoveredStatus = existingDispatch.runId
          ? "coalesced"
          : existingDispatch.status === "deferred_issue_execution"
            ? "coalesced"
            : existingDispatch.status;
        const recoveredFinishedAt = (existingDispatch.runId ?? existingDispatch.finishedAt)
          ? (existingDispatch.finishedAt ?? now)
          : null;
        await db.transaction(async tx => {
          await notifyChatRunMilestones(tx, { companyId: candidate.companyId, issueId: issueId ?? undefined });
          if (supportsPreparedStatements(tx)) {
            await nativeStatusWakeRecoverUpdateStatement(tx).execute({
              id: candidate.id,
              status: recoveredStatus,
              runId: existingDispatch.runId ?? null,
              finishedAt: recoveredFinishedAt ? recoveredFinishedAt.toISOString() : null,
              error: existingDispatch.error ?? null,
              updatedAt: now,
            });
          } else {
            await tx
              .update(agentWakeupRequests)
              .set({
                status: recoveredStatus,
                runId: existingDispatch.runId,
                finishedAt: recoveredFinishedAt,
                error: existingDispatch.error,
                updatedAt: now,
              })
              .where(
                and(
                  eq(agentWakeupRequests.id, candidate.id),
                  isNull(agentWakeupRequests.runId),
                ),
              );
          }
          if (refusal && recoveredStatus === "skipped") {
            await redirectRefusal(tx as unknown as Db, candidate, existingDispatch.reason !== "issue_state_guard_mismatch");
          }
        });
        recovered += 1;
        continue;
      }

      if (
        candidate.status === "claimed" &&
        candidate.claimedAt &&
        now.getTime() - candidate.claimedAt.getTime() < staleClaimMs
      ) {
        input.onDeferredDeadline?.(candidate.claimedAt.getTime() + staleClaimMs);
        deferred += 1;
        continue;
      }

      const claimed: Array<{ id: string }> = usePrepared
        ? await nativeStatusWakeClaimStatements(
            db,
            candidate.status === "claimed" ? "claimed" : "queued",
          ).execute({ id: candidate.id, now })
        : await db
            .update(agentWakeupRequests)
            .set({
              status: "claimed",
              claimedAt: now,
              error: null,
              updatedAt: now,
            })
            .where(
              and(
                eq(agentWakeupRequests.id, candidate.id),
                isNull(agentWakeupRequests.runId),
                candidate.status === "claimed"
                  ? eq(agentWakeupRequests.status, "claimed")
                  : eq(agentWakeupRequests.status, "queued"),
              ),
            )
            .returning({ id: agentWakeupRequests.id });
      if (claimed.length === 0) continue;

      const scopeKey = issueId && !refusal
        ? `${candidate.companyId}:${candidate.agentId}:${issueId}:${readNativeReviewAssignmentContext(wakeContext)?.nativeReviewInteractionId ?? ""}`
        : null;
      const priorDelivery = scopeKey
        ? deliveredByIssueScope.get(scopeKey)
        : null;
      if (priorDelivery) {
        const priorNow = new Date();
        await db.transaction(async tx => {
          await notifyChatRunMilestones(tx, { companyId: candidate.companyId, issueId: issueId ?? undefined });
          if (supportsPreparedStatements(tx)) {
            await nativeStatusWakePriorDeliveryUpdateStatement(tx).execute({
              id: candidate.id,
              runId: priorDelivery.runId ?? null,
              now: priorNow,
            });
          } else {
            await tx
              .update(agentWakeupRequests)
              .set({
                status: "coalesced",
                runId: priorDelivery.runId,
                finishedAt: priorNow,
                error: null,
                updatedAt: priorNow,
              })
              .where(eq(agentWakeupRequests.id, candidate.id));
          }
        });
        recovered += 1;
        continue;
      }

      const removal = isLastBlockerRemoval(candidate);
      let dispatchGuard: WakeupOptions["issueStateGuard"];
      if (issueId) {
        const targetIssue: { status: string; statusVersion: number; assigneeAgentId: string | null } | null = usePrepared
          ? await nativeStatusWakeTargetIssueStatement(db)
              .execute({ issueId, companyId: candidate.companyId })
              .then((rows: Array<{ status: string; statusVersion: number; assigneeAgentId: string | null }>) => rows[0] ?? null)
          : await db
              .select({
                status: issues.status,
                statusVersion: issues.statusVersion,
                assigneeAgentId: issues.assigneeAgentId,
              })
              .from(issues)
              .where(
                and(
                  eq(issues.id, issueId),
                  eq(issues.companyId, candidate.companyId),
                ),
              )
              .limit(1)
              .then((rows) => rows[0] ?? null);
        const nativeReview = candidate.reason === "native_completion_review"
          ? await getNativeReviewAssignment(db, {
              companyId: candidate.companyId, issueId, agentId: candidate.agentId,
              contextSnapshot: wakeContext,
            })
          : null;
        const onboardingResultReport = targetIssue?.status === "done" && await isCompletedOnboardingHandoffWake(db, {
          companyId: candidate.companyId, issueId, agentId: candidate.agentId,
          reason: candidate.reason, contextSnapshot: wakeContext,
        });
        if (onboardingResultReport) dispatchGuard = { assigneeAgentId: candidate.agentId, statuses: ["done"], statusVersion: targetIssue!.statusVersion };
        const staleRemoval = removal && await db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(and(
            eq(issues.companyId, candidate.companyId), eq(issues.id, issueId),
          )).for("update");
          return await settleRemovalReadiness(tx as unknown as Db, candidate, issueId, "pending") !== true;
        });
        if (removal) dispatchGuard = { assigneeAgentId: candidate.agentId, statuses: ["todo"] };
        if (stalledRunId) dispatchGuard = { assigneeAgentId: candidate.agentId, statuses: ["todo", "in_progress"], noRunAfterRunId: stalledRunId };
        if (refusal && targetIssue) dispatchGuard = { assigneeAgentId: candidate.agentId, statuses: [targetIssue.status] };
        if (
          !targetIssue || staleRemoval ||
          (["done", "cancelled"].includes(targetIssue.status) && !onboardingResultReport) ||
          (targetIssue.assigneeAgentId !== candidate.agentId && !nativeReview) ||
          (candidate.reason === "native_completion_review" && !nativeReview)
        ) {
          const skipNow = new Date();
          const skipError = !targetIssue
            ? "Native status wake target no longer exists"
            : staleRemoval ? "The task no longer has this dependency wait"
            : ["done", "cancelled"].includes(targetIssue.status)
              ? `Native status wake target is already ${targetIssue.status}`
              : "Native status wake target has a different assignee";
          await db.transaction(async tx => {
            await notifyChatInboundWakeNotices(tx, { companyId: candidate.companyId, issueId });
            if (supportsPreparedStatements(tx)) {
              await nativeStatusWakeSkipUpdateStatement(tx).execute({
                id: candidate.id,
                now: skipNow,
                error: skipError,
              });
            } else {
              await tx
                .update(agentWakeupRequests)
                .set({
                  status: "skipped",
                  finishedAt: skipNow,
                  error: skipError,
                  updatedAt: skipNow,
                })
                .where(eq(agentWakeupRequests.id, candidate.id));
            }
            if (refusal) await redirectRefusal(tx as unknown as Db, candidate);
          });
          recovered += 1;
          continue;
        }
      }

      const claimedIntent = and(
        eq(agentWakeupRequests.id, candidate.id),
        eq(agentWakeupRequests.status, "claimed"),
        isNull(agentWakeupRequests.runId),
      );
      const matchingClaim = and(claimedIntent,
        eq(agentWakeupRequests.companyId, candidate.companyId), eq(agentWakeupRequests.claimedAt, now));
      let heldForCompanyPause = false;
      try {
        const wakeRun = await enqueueWakeup(candidate.agentId, {
          allowRunCoalescing: false,
          source: candidate.source as WakeupOptions["source"],
          triggerDetail: (candidate.triggerDetail ??
            "system") as WakeupOptions["triggerDetail"],
          reason: candidate.reason,
          payload,
          idempotencyKey: candidate.idempotencyKey,
          requestedByActorType: "system",
          requestedByActorId: dispatchActorId,
          ...(dispatchGuard ? { issueStateGuard: dispatchGuard } : {}),
          contextSnapshot: {
            ...wakeContext,
            ...(issueId ? { issueId, taskId: issueId } : {}),
            wakeReason: candidate.reason,
            source: "native_status_decision",
            statusDecisionSource: "native_status_decision",
            nativeStatusWakeIntentId: candidate.id,
          },
        }, undefined, candidate.payload?.interactionOrigin, nativeReviewRepair
          ? { onCompanyPaused: () => { heldForCompanyPause = true; }, onAgentPaused: () => { heldForCompanyPause = true; } }
          : removal ? { removal: candidate } : undefined);

        if (heldForCompanyPause) {
          await db.transaction(async tx => {
            await notifyNativeStatusWakeWork(tx, { companyId: candidate.companyId, requestId: candidate.id });
            await tx.update(agentWakeupRequests)
              .set({ status: "queued", claimedAt: null, finishedAt: null, error: null, updatedAt: new Date() })
              .where(matchingClaim);
          });
          deferred += 1;
          continue;
        }

        const delivered: NativeDispatchRow | null = usePrepared
          ? await nativeStatusWakeDispatchLookupStatement(db)
              .execute({ companyId: candidate.companyId, dispatchActorId })
              .then((rows: NativeDispatchRow[]) => rows[0] ?? null)
          : await db
              .select()
              .from(agentWakeupRequests)
              .where(
                and(
                  eq(agentWakeupRequests.companyId, candidate.companyId),
                  sql`${agentWakeupRequests.requestedByActorType} = 'system'`,
                  sql`${agentWakeupRequests.requestedByActorId} LIKE 'native-status-wake-dispatch:%'`,
                  eq(agentWakeupRequests.requestedByActorId, dispatchActorId),
                ),
              )
              .orderBy(desc(agentWakeupRequests.requestedAt))
              .limit(1)
              .then((rows) => rows[0] ?? null);

        const throttledDeliveryUntil = !wakeRun && delivered ? throttledDispatchUntil(delivered) : null;
        if (throttledDeliveryUntil !== null) {
          const requeueNow = new Date();
          if (usePrepared) {
            await nativeStatusWakeRequeueThrottledStatement(db).execute({ id: candidate.id, now: requeueNow });
          } else {
            await db
              .update(agentWakeupRequests)
              .set({ status: "queued", claimedAt: null, finishedAt: null, error: null, updatedAt: requeueNow })
              .where(and(eq(agentWakeupRequests.id, candidate.id), isNull(agentWakeupRequests.runId)));
          }
          input.onDeferredDeadline?.(throttledDeliveryUntil);
          deferred += 1;
          continue;
        }

        // The committer intent is the durable outbox entry. When admission is
        // blocked, enqueueWakeup creates a separate deferred dispatch receipt;
        // leave the original intent coalesced so the release drain cannot
        // promote both rows (the original has no nativeStatusWakeIntentId
        // provenance and would otherwise run once before the dispatch receipt).
        const deliveredStatus = delivered?.status ?? "queued";
        const deliverNow = new Date();
        const finalStatus = wakeRun || deliveredStatus === "deferred_issue_execution"
          ? "coalesced"
          : deliveredStatus;
        const finalRunId = wakeRun?.id ?? delivered?.runId ?? null;
        const finalFinishedAt = wakeRun || delivered?.finishedAt
          ? (delivered?.finishedAt ?? deliverNow)
          : null;
        const finalError = delivered?.error ?? null;
        await db.transaction(async tx => {
          await notifyChatRunMilestones(tx, { companyId: candidate.companyId, issueId: issueId ?? undefined });
          if (supportsPreparedStatements(tx)) {
            await nativeStatusWakeDeliverUpdateStatement(tx).execute({
              id: candidate.id,
              status: finalStatus,
              runId: finalRunId,
              finishedAt: finalFinishedAt ? finalFinishedAt.toISOString() : null,
              error: finalError,
              updatedAt: deliverNow,
            });
          } else {
            await tx
              .update(agentWakeupRequests)
              .set({
                status: finalStatus,
                runId: finalRunId,
                finishedAt: finalFinishedAt,
                error: finalError,
                updatedAt: deliverNow,
              })
              .where(eq(agentWakeupRequests.id, candidate.id));
          }
          if (refusal && finalStatus === "skipped") {
            await redirectRefusal(tx as unknown as Db, candidate, delivered?.reason !== "issue_state_guard_mismatch");
          }
        });

        if (!wakeRun && delivered?.status === "cancelled" && delivered.error === "native_status_retry_superseded") {
          recovered += 1;
          continue;
        }
        // A later child report cannot inherit a summary-free removal run.
        // Fork: nor does any later wake join one that was skipped: nothing was delivered that it could stand in.
        if (scopeKey && !removal && (wakeRun || delivered?.status !== "skipped")) {
          deliveredByIssueScope.set(scopeKey, {
            runId: finalRunId,
            status: wakeRun ? "coalesced" : (delivered?.status ?? "queued"),
          });
        }

        if (wakeRun) dispatched += 1;
        else deferred += 1;
      } catch (error) {
        input.onError?.(error);
        const errorNow = new Date();
        const errorText = error instanceof Error
          ? error.message.slice(0, 1_000)
          : String(error).slice(0, 1_000);
        if (!heldForCompanyPause) {
          if (usePrepared) {
            await nativeStatusWakeErrorRequeueStatement(db).execute({ id: candidate.id, error: errorText, now: errorNow });
          } else {
            await db.update(agentWakeupRequests)
              .set({ status: "queued", claimedAt: null, error: errorText, updatedAt: errorNow })
              .where(claimedIntent);
          }
        }
        logger.warn(
          {
            err: error,
            wakeupRequestId: candidate.id,
            agentId: candidate.agentId,
          },
          "failed to dispatch persisted native status wake intent",
        );
        deferred += 1;
      }
    }

    return { scanned: candidates.length, dispatched, recovered, deferred };
  }

  return {
    enqueueWakeup,
    dispatchPendingNativeStatusWakeups,
    createNativeStatusWakeBatch,
    startNextQueuedRunForAgent,
    countRunningRunsForAgent,
    releaseClaimBackoffsForTask,
    releaseRunClaimedJustBeforeSuppression,
    releaseRunForPluginWorker,
    takePluginWorkerFailure,
    stopPluginWorkerRedispatch,
    claimQueuedRun,
    withChatControlRecoveryGate,
    trackWakeup,
    resumeQueuedRuns,
    resumeDeferredExecutionReceipts,
    resumeQueuedRunsAfterDrain,
    resumeFreshQueuedRunsAtStartup,
    parseHeartbeatPolicy,
    nextTimerHeartbeatAt,
    claimDueTimerHeartbeat,
  };
}
