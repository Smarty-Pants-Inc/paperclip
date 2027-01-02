import { normalizePiIssueModelSelection, validatePiRunSelection } from "../adapters/pi-model-selection.js";
import { applyPiChatModelCorrection, readRunPiChatModelCorrection } from "./native-runtime/pi-chat-model-retry.js";
import { accountOpenUntilPrepared, modelAfterRefusalForRun, withServersConnection } from "./native-runtime/model-after-refusal.fork.js";
import { harnessCheckoutStatuses } from "./native-runtime/native-tool-call-limit.js";
import { registerHeldPreparationResumer } from "./interrupted-preparation-hold-settlement.js";
import { getRegisteredPluginWorkerManager } from "./plugin-worker-registry.js";
import { antigravitySwarmQuotaScope } from "./antigravity-swarm.js";
import { configurationChangedBeforeLaunch, ConfigurationSupersededFailure } from "./heartbeat/execution-configuration-fence.js";
import { CONFIGURATION_SUPERSEDED_EVENT, parkConfigurationSupersession, requeueConfigurationSupersession, recoverConfigurationSupersessions } from "./heartbeat/configuration-supersession.js";
import { settlePreDispatchStopRecovery } from "./heartbeat/pre-dispatch-stop-settlement.js";
import { hasRecordedUserStopRequest, recordedStopRequest } from "./acknowledged-native-stop.js";
import { readRunCancellation } from "./run-cancellation.js";
import { isGovernancePauseStop } from "./governance-pause-stop.js";
import { freshAfterUnfinishedRun, freshAskedFor } from "./native-runtime/last-saved-turn-pin.fork.js";
import { registerCompletedTurnCleanupResumer } from "./native-runtime/completed-turn-cleanup-hold-settlement.js";
import { startInOwnScope } from "./outside-run-scope.js";
import { endStorageOutageWaitOn, reportStorageOutageWaitsTo, runInOwnStorageScope } from "../storage/storage-unavailable.js";
import { createStorageWaitNotice } from "./heartbeat/storage-wait-notice.js";
import { createStalledQueuedRunCancel } from "./heartbeat/stalled-queued-run.js";
import { resolveProviderApiPlacement } from "./native-runtime/provider-api-placement.js";
import { isProcessRunAdmissionClosed } from "./heartbeat/run-admission.js";
import { isYieldingRunStarts, refreshRunStartYieldIfStale, RUN_START_YIELD_RECHECK_MS, type RunStartHandover } from "./run-start-handover.js";
import type { StopInvocationOptions } from "./heartbeat/run-control.js";
import { isContextCompactionRun } from "./context-compaction.js";
import { isUnstartedTaskQuestionAnswer } from "./unstarted-task-question-answer.js";
import { agentBlockingQuestionState, endAnsweredCrashHandoff } from "./blocked-question-answer.js";
import { startsLikeMessage } from "./person-answer-start.fork.js";
import { savedDecision } from "./saved-receipt-authority.js";
import { isVerifiedDependencyInteractionResponse } from "./queued-interaction-response.js";
import { registerDeferredReceiptWork } from "./heartbeat/deferred-receipt-work.js";
import { registerProviderLimitResumeWork, type PrepareChatRetry } from "./native-runtime/provider-limit-resume.js";
import { reconcileTaskChatRetryReceipts } from "./task-retry.js";
import { registerIssueRecoveryWork } from "./recovery/work.js";
import { repairLostNativeReviews } from "./recovery/pending-native-review-recovery.js";
import { processRunDispatch } from "./heartbeat/process-run-dispatch.js";
import { registerQueuedRunDispatchWork, registerRunDispatchWork, registerScheduledRetryDispatchWork } from "./heartbeat/dispatch-work.js";
import { listUndispatchedQueuedRuns } from "./queued-run-dispatch-liveness.js";
import { NATIVE_RETAINED_OWNER_WAIT, NATIVE_WARM_OWNER_HANDOVER_UNANSWERED, NativeWarmOwnerHandoverTimeoutError, unansweredWarmOwnerHandoverSeconds } from "./native-runtime/native-controller-recovery.js";
import { describeFailedAttachment } from "./native-runtime/remote-warm-session-recovery.js";
import { createProviderLimitWait } from "./heartbeat/provider-limit-wait.js";
import { externalConversationSettlementWork } from "./external-conversation-settlement-work.js";
import { nativeRecoveryNoticeWork } from "./native-runtime/native-recovery-notice-work.js";
import { nativeRunProjectionWork } from "./native-runtime/native-run-projection-work.js";
import { nativeResultCommitWork } from "./native-runtime/native-result-commit-work.js";
import { nativeStatusReassessmentWork } from "./native-runtime/native-status-reassessment-work.js";
import { publishStoppedNativeSession } from "./native-runtime/native-stopped-session-publication.js";
import type { NativeTaskSessionPublicationContext } from "./native-runtime/native-task-session-publication.js";
import { registerNativeReviewResponseWork } from "./native-runtime/native-review-response-work.js";
import { registerNativeResponsePresentationWork } from "./native-runtime/native-response-presentation-work.js";
import { registerNativePendingEffectWork } from "./native-runtime/native-pending-effect-work.js";
import { registerUnsafeWorkspaceExportWork } from "./native-runtime/native-workspace-export-recovery.js";
import { registerAutomaticCompletionReviewWork } from "./native-runtime/automatic-completion-reviews.js";
import { registerObsoletePolicyReviewWork } from "./native-runtime/obsolete-policy-reviews.js";
import { registerCancelledWorkspacePreservationWork } from "./native-runtime/native-failed-workspace-recovery.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { readUpgradeReadiness } from "./heartbeat/upgrade-readiness.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { writeExecutionControl } from "./execution-control-notifications.js";
import { readFreshWorkspaceReadiness, retiredOpeningReset, savedConversationUntouched, verifyRetryWorkspace, type ContinuationReadiness } from "./fresh-workspace-continuation.js";
import { keptOnceInAnotherFolder } from "./native-runtime/pre-turn-session.js";
import { handBackEarlyFailedReattach } from "./heartbeat/reattach-hand-back.fork.js";
import { settleAcceptanceLeftOpen } from "./open-steering-acceptance.fork.js";
import { errorForLog, prepareTakenOverRun } from "./takeover-preparation.fork.js";
import { isLostSave, isUnreadSave } from "./native-runtime/unread-saved-conversation.fork.js";
import { settleFailedNativeRecoveryPreparation } from "./native-runtime/native-recovery-preparation-failure.js";
import { promptInjectionPreventionService } from "./prompt-injection-prevention.js";
import { responsibilitySummaryModelGenerator } from "./responsibility-summary-generator.js";
import { createHeartbeatAgentStatus } from "./heartbeat/agent-status.js";
import { heartbeatExternalProvider, nativeRuntimeHasInstructionFilesystem } from "./heartbeat/external-provider.js";
import { recordLegacyPreparationSettlement, recordLegacyProcessSettlement, recoverLegacyProcessSettlement } from "./heartbeat/legacy-process-settlement.js";
import { hasStoppedLocalProcessTree, legacyAdapterNeedsLocalProcessSettlement } from "./heartbeat/process-settlement.js";
import { dotRunnerBroker } from "./dot-runner-broker.js";
import { withRunExecutionTiming, measureRunPhase, measureWorkspaceSyncPhase, isWorkspaceSyncDetailPhase, drainRunPreparationPhases } from "./execution-preparation-timing.js";
import { createHeartbeatPreparationTiming } from "./heartbeat/preparation-timing.js";
import { beginRunStartupStages, endRunStartup, finishRunStartupStages } from "./run-startup-stage.js";
import { describeReattachPreparationFailure, type ReattachPreparationFailure } from "./heartbeat/reattach-preparation-failure.js";
import { createHeartbeatInstructionCopyRelease, createHeartbeatInstructionWorkingCopy } from "./heartbeat/instruction-working-copy.js";
import { AgentDirectoryPreparationDeferral, agentDirectoryBusyRetryDelayMs, deferRunForBusyAgentDirectory, prepareWithAgentDirectoryDeferral, REATTACH_AGENT_DIRECTORY_WAIT_MS } from "./heartbeat/agent-directory-busy.js";
import { preparePredecessorRetirementFallback } from "./heartbeat/predecessor-retirement-fallback.js";
import { prepareHeartbeatRuntimeServiceIntents, startHeartbeatRuntimeServices, recordHeartbeatAdapterRuntimeServices } from "./heartbeat/runtime-services.js";
import { bindHeartbeatRunnerHomeMode, buildHeartbeatWorkspaceConfiguration, prepareHeartbeatExecutionConfiguration } from "./heartbeat/execution-configuration.js";
import { prefetchHeartbeatWarmExecutionConfiguration, type WarmPrepareSpeculation } from "./heartbeat/warm-prepare-speculation.js";
import { defaultWarmTurnPrepareCache, type WarmTurnEarlyFingerprintPrefetch } from "./heartbeat/warm-turn-prepare-cache.js";
import {
  createAgentPrewarmCoordinator,
  type AgentPrewarmCoordinator,
  type AgentPrewarmRequest,
} from "./heartbeat/agent-prewarm.js";
import { adoptsLiveRemoteRunner, adoptsLiveRunner } from "./heartbeat/live-runner-adoption.js";
import { createRunLogWriterAuthority } from "./heartbeat/run-log-authority.js";
import { watchShutdownHandoff } from "./heartbeat/shutdown-handoff.js";
import { createHeartbeatRunOutput } from "./heartbeat/run-output.js";
import { readRecoverableRunLog } from "./native-runtime/native-run-log-recovery.js";
import { observabilitySecretValues } from "@paperclipai/adapter-utils/agent-observability";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession } from "./heartbeat/session-preparation.js";
import { assignedToAnotherPerson } from "./heartbeat/conversation-keep-rule.fork.js";
import { runContentDeleted } from "./tool-access/connections/run-session-reset.js";
import { prepareHeartbeatTaskContext } from "./heartbeat/task-context.js";
import { applyConcurrentWorkspaceNoteToContext, executeParallelTaskAndEnvironmentPreparation, selectHeartbeatEnvironment, resolveSshAuthenticationBeforeRouting } from "./heartbeat/environment-selection.js";
import { reconcileMuseNativeTerminalRun } from "./native-runtime/muse-terminal-reconciliation.js";
import { prepareHeartbeatWorkspace, RetryWorkspaceRefused } from "./heartbeat/workspace-preparation.js";
import { handBackFailedReattachPreparation, handBackFailedResumePreparation, nativeRecoveryClaimRelinquished, ownNativeExecutionLeaseLapsed, releaseLapsedNativeRestartClaim, REATTACH_PREPARATION_MAX_HAND_BACKS, RESUME_PREPARATION_MAX_HAND_BACKS, RESUME_PREPARATION_RETIREMENT_BOUND_MS, RESUME_PREPARATION_RETRY_MS, dueHandedBackResumeAfterRetirement } from "./native-runtime/native-execution-lease.js";
import { executeHeartbeatRuntime, NativeSessionResumeScheduledError, NativeWorkspaceFinalizeScheduledError } from "./heartbeat/runtime-execution.js";
import { preserveNativeFailedWorkspace } from "./native-runtime/native-failed-workspace-recovery.js";
import { giveBackClaimOfStoppedStart, nativeRunAskedForNoRunner } from "./native-runtime/stopped-before-runner.fork.js";
import { withdrawnStartLetGo } from "./native-runtime/cap-start.fork.js";
import { firstPreparedSandboxLease, preserveRemoteWorkspacePreparationFailure } from "./native-runtime/native-workspace-finalization-state.js";
import { startOverdueWorkspaceRecovery } from "./workspace-recovery.js";
import { nativeRunHasNoWorkspaceAccess } from "./workspace-restore-recovery-state.js";
import { prepareAndSelectHeartbeatRuntime, resumeAuthorizationsFor, type ResumeAuthorizations } from "./heartbeat/runtime-selection.js";
import { createHeartbeatRunCompletion } from "./heartbeat/run-completion.js";
import { crashPoint } from "@paperclipai/shared/crash-points";
export {
  MAX_TURN_CONTINUATION_WAKE_REASON,
  parseSandboxProviderPluginNotReadyFailureMessage,
  isConfigurationIncompleteFailedRun,
  isWorkspaceSyncConflictFailure,
} from "./heartbeat/run-completion.js";
import {
  createHeartbeatScheduling,
  formatIssueIdentifierLink,
} from "./heartbeat/scheduling.js";
import { canApplyTaskWorkspaceSelectionAtAdmission, taskWorkspaceRuntimeSelectionEnabled } from "./execution-workspace-policy.js";
import { agentExecutionStopBlocker } from "./agent-execution-stop.js";
import { withoutQueuedRunsKeptForCompanyPause } from "./pause-turn-before-cancel.js";
import { createStalledTurnStop, logInterruptedStall, settleStalledHold, stallErrorName, tellOfStalledTurn } from "./stalled-turn.fork.js";
import {
  cancelHeartbeatNativeRun,
  terminateHeartbeatRunProcess,
  providerResourceDispositionForTerminalRun,
  createHeartbeatRunControl,
  type CancelRunOptions,
} from "./heartbeat/run-control.js";
export {
  leaseReleaseStatusForRunStatus,
  providerResourceDispositionForTerminalRun,
  cancelHeartbeatNativeRun,
} from "./heartbeat/run-control.js";
import {
  isHeartbeatRunTerminalStatus,
  decorateHeartbeatRunRuntimeStatus,
  createHeartbeatLifecycle,
  persistHeartbeatRunProcessMetadata,
  retryTransientRunWrite,
  takeDeferredRunStart,
} from "./heartbeat/run-lifecycle.js";
export {
  redactDetectedSuccessfulRunProgressSummaryForBoard,
  redactSuccessfulRunHandoffEvidence,
  persistHeartbeatRunProcessMetadata,
  resolveSkillTestRunCompletionForHeartbeatOutcome,
} from "./heartbeat/run-lifecycle.js";
import {
  shouldDeferFollowupWakeForSameIssue,
  shouldQueueFollowupForRunningIssueWake,
  DEFERRED_WAKE_CONTEXT_KEY,
  createHeartbeatQueue,
  notifyOtherAgentsQueuedOnSettledIssue,
  unsavedWakeAdmissionCount,
} from "./heartbeat/queue.js";
export {
  shouldDeferFollowupWakeForSameIssue,
  shouldQueueFollowupForRunningIssueWake,
} from "./heartbeat/queue.js";
import {
  isProcessAlive,
  createHeartbeatRecovery,
} from "./heartbeat/recovery.js";
import {
  failedPreparationOwnsBoundedRetry,
  failedRunRetryBudgetSpent,
  isWorkspaceBusyDeferral,
  createHeartbeatRetries,
} from "./heartbeat/retries.js";
export {
  BOUNDED_TRANSIENT_HEARTBEAT_RETRY_DELAYS_MS,
  WORKSPACE_BUSY_RETRY_WAKE_REASON,
  WORKSPACE_BUSY_ERROR_CODE,
  WORKSPACE_BUSY_RETRY_BASE_DELAY_MS,
  WORKSPACE_BUSY_RETRY_JITTER_MS,
  WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS,
  type SharedWorkspaceHolder,
  WorkspaceBusyDeferral,
  computeWorkspaceBusyRetryDelayMs,
  computeBoundedTransientHeartbeatRetrySchedule,
} from "./heartbeat/retries.js";
import {
  EXECUTION_REVIEW_PARTICIPANT_RECOVERY_WAKE_REASON,
  deriveTaskKeyWithHeartbeatFallback,
  getAdapterSessionCodec,
  shouldResetTaskSessionForWake,
  normalizeSessionParams,
  normalizeResumeParamsForAdapter,
  truncateDisplayId,
  resolveLedgerScopeForRun,
  resolveNextSessionState,
  resolveCacheAdjustedCostUsd,
  resolveLedgerCostStatus,
  createHeartbeatRunState,
} from "./heartbeat/run-state.js";
export {
  summarizeHeartbeatRunContextSnapshot,
  summarizeHeartbeatRunListResultJson,
  normalizeBilledCostCents,
  resolveLedgerCostStatus,
  resolveCacheAdjustedCostUsd,
  resolveLedgerScopeForRun,
  buildExplicitResumeSessionOverride,
  normalizeAdapterRunUsage,
  parseSessionCompactionPolicy,
  deriveTaskKeyWithHeartbeatFallback,
  shouldResetTaskSessionForWake,
  describeSessionResetReason,
  normalizeSessionParams,
  resolveNextSessionState,
} from "./heartbeat/run-state.js";

import {
  ConfigurationIncompleteFailure,
  classifyManagedProjectAuthFailure,
  deriveTaskKey,
  type WakeupOptions,
  mergeCoalescedContextSnapshot,
  PAPERCLIP_EXTERNAL_CHAT_EXECUTION_BOUND_KEY,
  PAPERCLIP_HARNESS_CHECKOUT_KEY,
  attestReviewedExternalChatRun,
  resolveAcceptedPlanWakeRoutingDecision,
  clearInteractionContinuationWakeContext,
  PAPERCLIP_WAKE_PAYLOAD_KEY,
  MANAGED_GITHUB_TOKEN_KEYS,
  configuredPaperclipApiBaseUrl,
  createHeartbeatRunPreparation,
  revokeHeartbeatRunGatewayTokens,
} from "./heartbeat/run-preparation.js";
export {
  ConfigurationIncompleteFailure,
  resolveExecutionRunAdapterConfig,
  extractMentionedSkillIdsFromSources,
  applyRunScopedMentionedSkillKeys,
  revokeHeartbeatRunGatewayTokens,
  buildPaperclipRuntimeMcpServers,
  createManagedMcpRunConfig,
  mergeCoalescedContextSnapshot,
  resolveExternalChatWakeProvider,
  attestReviewedExternalChatRun,
  buildPaperclipWakePayload,
} from "./heartbeat/run-preparation.js";
import {
  resolveRuntimeSessionParamsForWorkspace,
  buildRunWorkspaceHints,
  buildReferencedProjectRunObservability,
  assertGitSensitiveAdapterWorkspaceValid,
  createHeartbeatWorkspaceResolver,
} from "./heartbeat/workspaces.js";
export {
  WorkspaceValidationFailure,
  requiresPushCapabilityPreflight,
  applyPersistedExecutionWorkspaceConfig,
  mergeExecutionWorkspaceMetadataForPersistence,
  resolveExecutionWorkspaceBranchOwnership,
  stripWorkspaceRuntimeFromExecutionRunConfig,
  preflightLowTrustWorkspaceIsolation,
  resolveWorkspaceAfterLowTrustPreflight,
  ensureManagedProjectWorkspace,
  prepareProjectRepositoryWorkspaces,
  type ResolveAdditionalProjectWorkspaceDeps,
  resolveAdditionalProjectWorkspace,
  assertGitWorktreeBaseWorkspaceReady,
  assertPushCapabilityCheckoutValid,
  reconcileReusedExecutionWorkspaceProjectWorkspaceId,
  assertGitSensitiveAdapterWorkspaceValid,
  type ResolvedAdditionalWorkspace,
  type WorkspaceMaterializationFailure,
  type ResolvedWorkspaceForRun,
  buildAnchorFallbackWorkspaceNotes,
  buildRunWorkspaceHints,
  prioritizeProjectWorkspaceCandidatesForRun,
  MULTI_PROJECT_WORKSPACE_SYNC_ENV,
  isMultiProjectWorkspaceSyncEnabled,
  isRemoteExecutionEnvironmentDriver,
  MULTI_PROJECT_WORKSPACE_SYNC_REMOTE_ENV,
  isMultiProjectWorkspaceSyncRemoteEnabled,
  isConfinedRemoteStagingDriver,
  MAX_RUN_REFERENCED_ADDITIONAL_PROJECTS,
  MAX_RUN_REFERENCED_CANDIDATE_EVALUATIONS,
  type RunReferencedProject,
  type ReferencedProjectFailureReason,
  type ReferencedProjectFailure,
  type ResolvedRunReferencedProjects,
  type ResolveRunReferencedProjectsOptions,
  resolveRunReferencedProjects,
  type ResolveAdditionalRunWorkspacesOptions,
  resolveAdditionalRunWorkspaces,
  type ReferencedProjectRunObservability,
  buildReferencedProjectRunObservability,
  resolveRuntimeSessionParamsForWorkspace,
  type EffectiveRunWorkspaceConfigMetadata,
  type ExecutionWorkspaceReuseRequestForIssue,
  resolveNativeRecoveryExecutionWorkspaceBinding,
  resolveExecutionWorkspaceReuseRequestForIssue,
  resolveExecutionWorkspaceReuseProvisioningPolicy,
  provisionExecutionWorkspaceForFreshnessDecision,
  buildWorkspaceConfigFreshnessOperation,
  buildEffectiveRunSessionConfigMetadata,
  buildEffectiveRunWorkspaceConfigMetadata,
  resolveExecutionWorkspaceConfigFreshness,
  isTaskSessionCredentialCompatible,
  shouldResetTaskSessionForModelChange,
  stripConfiguredModelFromSessionParams,
  stripPaperclipSessionMetadataFromSessionParams,
  resolveTaskSessionConfigFreshness,
} from "./heartbeat/workspaces.js";
import { boundHeartbeatRunEventPayloadForStorage } from "./heartbeat/run-log.js";
export {
  boundHeartbeatRunEventPayloadForStorage,
  compactRunLogChunk,
} from "./heartbeat/run-log.js";
export { buildPaperclipTaskMarkdown } from "./heartbeat/task-markdown.js";

import { decisionModelService } from "./decision-models.js";
import { TASK_QUESTION_GUIDANCE } from "./issue-question-context.js";
import { createAgentIdentityRedactor, secretOutputForms } from "./agent-identity-redaction.js";


import {
  readClaimedNativeStopRecovery,
  startupCancellationFence,
} from "./native-runtime/native-cancellation-request.js";
import {
  prepareChatCompletionTurn,
  chatCompletionAlreadyReported,
  ChatCompletionSupersededError,
} from "./chat-completion-delivery.js";
import {
  createClaimedRunPrefetchCache,
  executePostCheckoutPreparationWave,
  loadInitialRunAttempt,
  loadPostCheckoutWorkspaceReads,
  needsChatCompletionPreparation,
  readIssueConversationIdentity,
  readWakeupActionIsFailedRunRetry,
  runTaskWorkspaceSelectionAtAdmission,
  selectReusablePostCheckoutPrefetch,
  settleWorkspaceAndContextWave,
  startReadOnlyPostCheckoutPrefetch,
} from "./heartbeat/claimed-run-prefetch.js";

import {
  NativeWorkspaceFinalizationBusyError,
  NativeWorkspaceFinalizationOwnershipLostError,
} from "./native-runtime/native-workspace-finalization-ownership.js";

import { reserveRunBudget } from "./budget-reservations.js";
import { accountRunCost, createCostAccountingReconciler } from "./run-cost-accounting.js";

import { toolActionDeliveryService } from "./tool-action-delivery.js";
import { githubBotConnectionIdsForRun } from "./chat-github-tools.js";

import {
  isConversation,
  prepareConversationTurn,
  settleConversationTurn,
} from "./agent-conversations.js";
import { withAdapterExecutionPhase } from "@paperclipai/adapter-utils/execution-phase";
import {
  recordNativeLocalProcessStopInTransaction,
  settleNativeRunProcess,
} from "./native-local-process-stop.js";

import {
  LegacyControllerLeaseLostError,
  legacyControllerBootId,
  watchLegacyControllerLease,
} from "./legacy-controller-lease.js";
import { retryChatControlAdmission } from "./chat-control-admission-retry.js";
import { awaitFailedChatRetrySourceStop } from "./chat-channels/failed-chat-retry-source-stop-wait.js";


import {
  prepareManagedAiRuntime,
  assertManagedAiProjectAuth,
} from "./ai-connection-runtime.js";
import { shouldPreserveLivePluginAiLease } from "./plugin-ai-lease-handover.js";
import { aiConnectionBindingSchema, aiRuntimeConnectionBindingSchema, type AiConnectionRouterSelection } from "@paperclipai/shared";
import { aiConnectionRouterService, AiConnectionPoolExhausted, applyAiConnectionRouterTaskSettings } from "./ai-connection-router.js";
import {
  getExecutionBlocker,
} from "./execution-blocker.js";
import {
  claimedAdapterType,
} from "./conversation-continuation.js";

import {
  settleInterruptedNativeBootstrap,
  settleCancelledLegacyPreparation,
  settleUnstartedCancelledLegacyRun,
  markAdapterCopyBackFailure,
} from "./legacy-execution-recovery.js";
import { resumePauseInterruptedWork, resumeTurnStoppedRun } from "./issue-tree-resume.js";
import { resumeAgentPauseTurnStops } from "./agent-pause-resume.js";
import {
  adapterExecutionControls,
  createAdapterExecutionControl,
  registerPreparationAbortController,
} from "./adapter-execution-control.js";
import { buildHeartbeatRunStatusLiveEventPayload } from "./heartbeat-run-status-payload.js";
export { buildHeartbeatRunStatusLiveEventPayload } from "./heartbeat-run-status-payload.js";
import { StaleExecutionContinuationError } from "./execution-continuation.js";
import { answersBlockedTask, automaticCrashResume } from "./native-runtime/native-terminal-hold.js";
import { handOffChangedCrashProvider } from "./native-interruption-continuation.js";
import { deferUndeliveredCommentsOfStaleRun } from "./heartbeat/stale-comment-continuation.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";

import {
  initializeRunIdentity,
} from "./run-identity.js";
import {
  authorizeFailedChatRunRetryWake,
  refusedInboundChatMessages,
  isReviewedChatRun,
} from "./durable-chat-wakeup.js";
import { prepareHeartbeatGitHubLaunchers } from "./heartbeat-github-launchers.js";
import {
  cleanupGitHubOperationLaunchers,
  hasQualifiedGitHubLauncherTemplates,
  prepareGitHubExecutionEnvironment,
  startAdapterExecutionTargetPaperclipBridge,
  type AdapterExecutionTarget,
} from "@paperclipai/adapter-utils/execution-target";
import { agentInstructionWorkingCopyService } from "./agent-instruction-working-copies.js";

import fs from "node:fs/promises";
import path from "node:path";
import { execFile as execFileCallback } from "node:child_process";
import { promisify } from "node:util";
import {
  and,
  eq,
  exists,
  inArray,
  isNull,
  ne,
  notExists,
  notInArray,
  or,
  sql,
} from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { isOwnComputerAgent } from "../modules/external-agents/index.js";
import {
  ISSUE_BLOCKER_STALLED_WAKE_REASON,
  ISSUE_DISPOSITION_REPAIR_RETRY_REASON,
  isEnvironmentDriverSupportedForAdapter,
} from "@paperclipai/shared";
import {
  accountingDb,
  agents,
  agentWakeupRequests,
  budgetPolicies,
  budgetReservations,
  budgetRunAttempts,
  chatActions,
  heartbeatRuns,
  environmentLeases,
  issueComments,
  issues,
  nativeRunFinalizations,
  projects,
  projectWorkspaces,
} from "@paperclipai/db";
import { conflict, HttpError, notFound } from "../errors.js";

import { boundedErrorFields } from "../lib/bounded-log.js";
import { logger } from "../middleware/logger.js";
import { publishLiveEvent } from "./live-events.js";
import { activeRunExecutions, liveRunExecutions } from "./live-run-executions.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";

import {
  queuedCommentIdsFromRunContext,
} from "./issue-queued-comment-queue.js";

import {
  clearPrefetchedLiveAppsForRun,
  clearPrefetchedPluginTaskDescriptionForRun,
  dispatchNativeSessionResumptions,
  prefetchLiveAppsForRun,
  prefetchPluginTaskDescriptionForRun,
  prepareIdleWarmNativeSessionsForSleep,
  warmReturnPreparationProcess,
  NativeCancellationPendingRecoveryError,
  NativeControllerDetachedForRestartError,
  prepareNativeWorkspaceSync,
  type NativeRestartRecoveryClaim,
  resolveHeartbeatNativeRuntimeMode,
} from "./native-runtime/index.js";
import { usesLiveApps } from "./native-runtime/app-tool-contract.js";
import type { PluginTaskDescription } from "./environment-task-runtime.js";

import { nativeChatWorkspaceCwd } from "./native-runtime/native-chat-workspace.js";
import {
  configuredEnvironmentProjection,
  configuredSecretEnvironment,
  type NativeExecutionInput,
  type NativeSessionBackend,
} from "../vendor/paperclip-runner/index.js";

import { getRunLogStore, isRunLogStoreType } from "./run-log-store.js";
import {
  providerTraceStore,
} from "./provider-trace-store.js";
import { getServerAdapter, runningProcesses } from "../adapters/index.js";

import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import {
  parseObject,
} from "../adapters/utils.js";

import {
  EXTERNAL_CHAT_QUESTION_RESPONSE_KEY,
} from "./native-runtime/external-chat-question-response.js";

import {
  NativeRunnerOwnershipUnverifiedError,
  isNativeRunnerOwnershipHeld,
  NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE,
} from "./native-runtime/native-runner-ownership.js";
import { NativeStartupCleanupPendingError, requestNativeStartupCleanup, verifyNativeStartupCleanup, readNativeStartupCleanup } from "./native-runtime/native-startup-cleanup.js";
import { settleUnstartedNativeSessionResume } from "./native-runtime/native-failed-run-owner-release.js";
import { leaveUnsavedConversation } from "./native-runtime/unsaved-last-turn.fork.js";
import {
  emitAgentTaskRun,
  emitAgentTaskRunById,
} from "./agent-task-run-telemetry.js";
import { reportRunFailure } from "./run-failure-report.js";
import {
  ReviewedChatBindingDeniedError,
  type ReviewedChatBindingDenialReason,
} from "./reviewed-chat-binding-diagnostics.js";

import { collectRunFailureSecretValues, type RunFailureReportOptions } from "./run-failure-diagnostics.js";
import { companySkillService } from "./company-skills.js";
import {
  budgetService,
} from "./budgets.js";
import {
  secretService,
} from "./secrets.js";
import {
  resolveDefaultAgentWorkspaceDir,
} from "../home-paths.js";
import {
  buildHeartbeatRunIssueComment,
} from "./heartbeat-run-summary.js";

import {
  logActivity,
  type LogActivityInput,
} from "./activity-log.js";
import {
  releaseRuntimeServicesForRun,
} from "./workspace-runtime.js";

import { issueService } from "./issues.js";
import { removalForRun } from "./last-blocker-removal.fork.js";
import {
  failRunnerGoalAction,
} from "./runner-goals.js";

import {
  parseIssueExecutionState,
} from "./issue-execution-policy.js";
import {
  issueTreeControlService,
} from "./issue-tree-control.js";
import {
  continuationSummaryParksExecutor,
} from "./issue-continuation-summary.js";

import {
  executionWorkspaceService,
} from "./execution-workspaces.js";
import { readNativeReviewAssignmentContext } from "./native-runtime/native-review-participant.js";
import {
  workspaceOperationService,
} from "./workspace-operations.js";
import {
  isProcessGroupAlive,
} from "./local-service-supervisor.js";

import {
  HEARTBEAT_RUN_SCRATCH_MARKER,
  buildHeartbeatRunScratchEnv,
  cleanupHeartbeatRunScratch,
  prepareHeartbeatRunScratch,
  sweepOrphanedRunScratch,
  type HeartbeatRunScratch,
} from "./run-scratch.js";
import {
  applyDefaultIsolatedExecutionWorkspacePolicy,
  buildExecutionWorkspaceAdapterConfig,
  parseIssueAssigneeAdapterOverrides,
  gateProjectExecutionWorkspacePolicy,
  parseIssueExecutionWorkspaceSettings,
  resolveExecutionWorkspaceMode,
  selectEnvironmentExecutionWorkspaceSettings,
} from "./execution-workspace-policy.js";
import {
  instanceSettingsService,
  resolveWorktreeRunExecutionActivation,
} from "./instance-settings.js";

import {
  buildConfigurationIncompleteRecoveryNoticeSeed,
  buildExecutionReviewParticipantRecoveryNoticeSeed,
  buildImmediateExecutionPathRecoveryNoticeSeed,
  buildWorkspaceValidationRecoveryNoticeSeed,
  type StrandedRecoveryNoticeSeed,
} from "./recovery/stranded-notice.js";
import { readWorkspaceProviderFailure } from "./workspace-provider-failure.js";

import { recoveryService } from "./recovery/service.js";
import {
  createRunDispatch,
  type PostCommitEffect,
  MAX_TURN_CONTINUATION_RETRY_REASON,
  WORKSPACE_BUSY_RETRY_REASON,
  AI_CONNECTION_POOL_WAIT_RETRY_REASON,
  INTERACTION_CONTINUATION_INFRA_RETRY_REASON,
  INTERACTION_CONTINUATION_INFRA_WAKE_REASON,
  isNonAssigneeWorkspaceBusyRetry,
  extractWakeCommentIds,
  deriveCommentId,
  isResolvedInteractionContinuationWakeContext,
} from "../modules/run-dispatch/index.js";
import {
  createWakeQueue,
  type IssueSnapshot as WakeQueueIssueSnapshot,
  type PostCommitEffect as WakeQueuePostCommitEffect,
  type ReleaseRecoveryBlockedNoticeKind,
  type RunSnapshot as WakeQueueRunSnapshot,
} from "../modules/wake-queue/index.js";

import { taskWatchdogService } from "./task-watchdogs.js";

import {
  evaluateAgentInvokabilityFromDb,
  DIRECT_NON_INVOKABLE_STATUSES,
} from "./agent-invokability.js";


import { createRunOutputSecretStore, createRunSecretRedactionRegistry, runContextWithRedactionHistory } from "./run-secret-redaction.js";
import { endMaskedTexts, keepMaskedTexts, maskProviderInputAfterEnvironment, type ProviderExcerpts } from "./provider-input-redaction.js";
import { preparedContextSnapshot, withholdAfterEnvironment } from "./withheld-answers.js";
import { registerStoredRunProtectedText } from "./run-protected-text.js";


import { environmentService } from "./environments.js";
import { isBorrowedReusableSandboxLease } from "./sandbox-creation-operations.js";

import {
  environmentRuntimeService,
  replacedUnsavedWriter,
  type ProviderResourceDisposition,
} from "./environment-runtime.js";
import { awaitEnvironmentPluginWorker, prepareEnvironmentPluginWorker } from "./plugin-worker-sync.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { runAttemptOwner, runInRunAttemptScope } from "./run-attempt-owner.js";
import { environmentRunOrchestrator } from "./environment-run-orchestrator.js";

import {
  clearHeartbeatRunRuntimeStatus,
} from "./heartbeat-run-runtime-status.js";

import { resolveAndRetainRunTrustPreset } from "./run-trust-preset.js";

import { effectiveProjectWorkspacePolicy, sourcelessProjectWorkspacePolicy } from "./project-workspace-provider.js";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import { recordPreparedPersonScopedContext } from "./managed-ai-session-personal-use.js";

import { computeTaskDrain, applyTaskDrain, startTaskDrain, stopTaskDrain, readTaskDrain, isControllerLeaseQuiesced, subscribeTaskDrainChanges,
  subscribeTaskDrainExpiry } from "./task-admission.js";

const execFile = promisify(execFileCallback);
const UNSUCCESSFUL_HEARTBEAT_RUN_TERMINAL_STATUSES = [
  "failed",
  "cancelled",
  "timed_out",
] as const;

export {
  ACTIVE_RUN_OUTPUT_CONTINUE_REARM_MS,
  ACTIVE_RUN_OUTPUT_CRITICAL_THRESHOLD_MS,
  ACTIVE_RUN_OUTPUT_SUSPICION_THRESHOLD_MS,
} from "./recovery/service.js";
export { ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS, ACTIVE_RUN_LOG_RUNTIME_STATUS_REFRESH_INTERVAL_MS } from "./heartbeat/run-output.js";

export {
  INTERACTION_CONTINUATION_INFRA_RETRY_REASON,
  INTERACTION_CONTINUATION_INFRA_WAKE_REASON,
};
const WORKSPACE_VALIDATION_RECOVERY_CAUSE = "workspace_validation_failed";

const CONFIGURATION_INCOMPLETE_RECOVERY_CAUSE = "configuration_incomplete";
const EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON =
  "execution_review_participant_recovery";

const EXECUTION_REVIEW_PARTICIPANT_RECOVERY_CAUSE =
  "execution_review_participant_recovery";

export { MAX_TURN_CONTINUATION_RETRY_REASON };

export { WORKSPACE_BUSY_RETRY_REASON };

export { isNonAssigneeWorkspaceBusyRetry };

// Covers executor entry/exit gaps too, after active execution teardown and
// before a same-wake queue handoff. Recovery may clean only when all scopes end.
const activeRunEntryScopes = new Map<string, number>();
// A legacy process adapter's signal exit can race the operator cancellation CAS while
// its owned process group is still being joined. Keep that exit from becoming
// a successful result (or a competing failure) before Stop settles. This is an
// in-process ordering barrier, not durable cancellation or provider authority.
// Embedded adapters use their own cancellation control and acknowledgement.
const processRunCancellationSettlements = new Map<
  string,
  {
    settled: Promise<void>;
    failed: boolean;
    error?: unknown;
  }
>();
// Keep failed Stop evidence until the exact executor exits, independently of
// the active owner barrier. A later Stop may retry a still-owned live child.
const failedProcessRunCancellations = new Map<
  string,
  { settled: Promise<void>; failed: boolean; error?: unknown }
>();
// Background heartbeat executions are dispatched fire-and-forget (see
// startNextQueuedRunForAgent), so the promise that resolves once a run's DB
// writes are fully flushed is otherwise unobservable. Track those promises here
// — shared across service instances like activeRunExecutions above — so callers
// that must guarantee no run write is still in flight (graceful shutdown, and
// tests tearing down a shared database) can await drainActiveRunExecutions().
const activeRunExecutionPromises = new Set<Promise<void>>();
// Routes dispatch a wakeup fire-and-forget (void heartbeat.wakeup(...)). The
// wakeup promise stays pending through its asynchronous prologue, and it
// resolves only after it inserts the queued run and registers the run
// execution in activeRunExecutionPromises. Before that point neither
// activeRunExecutionPromises nor the run table shows the pending run, so a
// caller cannot observe the wake. Track each wakeup promise here — shared
// across service instances like the two sets above — so drainActiveRunExecutions
// can await a wake that is still before run registration. A caller that tears
// down a shared database (a test afterEach) then cannot race a late wake.
const activeWakeupPromises = new Set<Promise<unknown>>();
// A native resume dispatch whose timer has fired reads and claims run state
// before it registers an execution. Track that work too, so a drain cannot
// return while it is still writing.
const activeNativeResumeDispatches = new Set<Promise<void>>();
// When each armed resume timer is due, so a drain can tell a dispatch that is
// already due (pending work) from one scheduled for later.
const nativeSessionResumeDispatchDueAt = new WeakMap<object, number>();
const nativeSessionResumeDispatchTimers = new Map<
  string,
  ReturnType<typeof setTimeout>
>();
// Routes and the scheduler can drain/resume through different service facades.
// Rearm through the original owner so its database and dispatch mode survive.
const nativeRecoveryDeadlines = new Map<string, { rearm: () => void }>();
// Why a timed same-run resume dispatch ended without claiming its run, said once per run and reason.
const resumeDispatchExitsSaid = new Set<string>();
function warnResumeDispatchExitOnce(runId: string, reason: "suppressed" | "deadline_replaced" | "cleared_by_drain" | "not_a_candidate") {
  const key = `${runId}:${reason}`;
  if (resumeDispatchExitsSaid.has(key)) return;
  if (resumeDispatchExitsSaid.size >= 10_000) resumeDispatchExitsSaid.clear();
  resumeDispatchExitsSaid.add(key);
  logger.warn({ runId, reason }, "a timed native session resume dispatch ended without claiming its run");
}
// Shared with HTTP admission so an idle hold fences work before inspection.
export { computeTaskDrain, applyTaskDrain, startTaskDrain, stopTaskDrain } from "./task-admission.js";

/**
 * Report the task-drain state for this process only. `activeRuns` and
 * `pendingWakes` count in-process work. A process restart clears both
 * counters, even when the database still holds `running` rows for runs
 * this process did not finish.
 */
export function getTaskDrainStatus(): {
  draining: boolean;
  startedAt: Date | null;
  expiresAt: Date | null;
  activeRuns: number;
  pendingWakes: number;
  quiescent: boolean;
  ownerId?: string;
} {
  const state = readTaskDrain(new Date());
  const activeRuns = activeRunExecutionPromises.size;
  const pendingWakes = activeWakeupPromises.size;
  return {
    ...(state?.ownerId ? { ownerId: state.ownerId } : {}),
    draining: state !== null,
    startedAt: state?.startedAt ?? null,
    expiresAt: state?.expiresAt ?? null,
    activeRuns,
    pendingWakes,
    quiescent: activeRuns === 0 && pendingWakes === 0,
  };
}

export { type NativeSandboxLifecycle } from "./heartbeat/runtime-selection.js";

export { resolveReusableSandboxLifecycle } from "./heartbeat/runtime-selection.js";

export { resolveNativeSandboxLifecycle } from "./heartbeat/runtime-selection.js";

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

export function formatRuntimeWorkspaceWarningLog(warning: string) {
  return {
    stream: "stdout" as const,
    chunk: `[paperclip] ${warning}\n`,
  };
}

/**
 * A run is a "zombie" if it's marked as running in the DB but has no live
 * execution tracked in memory. This happens when the server restarts and the
 * execution is lost, or when the DB row outlives the in-memory run state.
 *
 * Queued runs are never zombies — they don't have processes yet.
 */
export function isZombieRun(
  run: { status: string; id: string },
  tracked: { has(id: string): boolean },
): boolean {
  return run.status === "running" && !tracked.has(run.id);
}

/**
 * Filter a coalesce target — if it's a zombie run, return null so the
 * wakeup falls through to create a new queued run instead of coalescing
 * into the dead process (which would refresh updatedAt and make it immortal).
 *
 * Queued runs pass through unchanged (they have no process yet).
 * Null targets pass through unchanged.
 */
export function filterZombieCoalesceTarget<
  T extends { status: string; id: string },
>(target: T | null, tracked: { has(id: string): boolean }): T | null {
  return target && isZombieRun(target, tracked) ? null : target;
}

export function shouldAutoCheckoutIssueForWake(input: {
  contextSnapshot: Record<string, unknown> | null | undefined;
  issueStatus: string | null;
  issueAssigneeAgentId: string | null;
  issueExecutionState?: unknown;
  isDependencyReady: boolean;
  agentId: string;
}) {
  if (input.issueAssigneeAgentId !== input.agentId) return false;
  if (!input.isDependencyReady) return false;
  const executionState = parseIssueExecutionState(input.issueExecutionState);
  if (executionState?.status === "pending") return false;

  const issueStatus = readNonEmptyString(input.issueStatus);
  if (
    issueStatus !== "todo" &&
    issueStatus !== "backlog" &&
    issueStatus !== "blocked" &&
    issueStatus !== "in_progress"
  ) {
    return false;
  }

  // A compaction run does no task work, so it never claims a parked task.
  if (isContextCompactionRun(input.contextSnapshot)) return false;
  const wakeReason = readNonEmptyString(input.contextSnapshot?.wakeReason);
  if (!wakeReason) return false;
  // Losing the last explicit blocker during handover does not turn a child stall notice into a checkout.
  if (wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON && input.contextSnapshot?.dependencyBlockedInteraction === true) return false;
  if (wakeReason === "issue_comment_mentioned") return false;
  if (wakeReason === "source_scoped_recovery_action") return false;
  if (wakeReason.startsWith("execution_")) return false;

  return true;
}

export function resolvedInteractionCheckoutExpectedStatuses() {
  // A resolved interaction authorizes a new provider turn. Review describes
  // the idle handoff state; once this turn acquires execution it must become
  // in_progress in the same guarded checkout update.
  return ["in_progress", "in_review"] as const;
}

function isCheckoutConflictError(error: unknown): boolean {
  return (
    error instanceof HttpError &&
    error.status === 409 &&
    error.message === "Issue checkout conflict"
  );
}

export { extractWakeCommentIds };

function runTaskKey(run: typeof heartbeatRuns.$inferSelect) {
  return deriveTaskKey(
    run.contextSnapshot as Record<string, unknown> | null,
    null,
  );
}

function isSameTaskScope(left: string | null, right: string | null) {
  return (left ?? null) === (right ?? null);
}

export type HeartbeatEnvironmentRuntime = ReturnType<
  typeof environmentRuntimeService
>;

export interface HeartbeatServiceOptions {
  /** This server's run-start hand-over; defaults to the process's registered one. */
  runStartHandover?: Pick<RunStartHandover, "isYielding" | "refreshIfStale">;
  /** Test seam before the atomic native runtime handoff. */
  beforeNativeRuntimeSelection?: (runId: string) => Promise<void>;
  /**
   * Test seam at the executor's entry: after the queue committed its claim and
   * before the executor first reads the run. Unset in production.
   */
  beforeRunAttempt?: (runId: string) => Promise<void>;
  /** Test seam immediately before the durable chat-control admission check. */
  beforeChatControlRecoveryCheck?: (input: {
    runId: string;
    issueId: string;
    stage: "claim" | "dispatch";
  }) => Promise<void>;
  pluginWorkerManager?: PluginWorkerManager;
  environmentRuntime?: HeartbeatEnvironmentRuntime;
  agentPrewarmCoordinator?: AgentPrewarmCoordinator;
  runtimeEnv?: Record<string, string | undefined>;
  /**
   * Provider-boundary seam for persisted native-run recovery tests. Keeping
   * the seam here exercises the production reaper, claim, execution, package
   * session loop, persistence port, and finalizer without spawning a provider.
   */
  nativeSessionBackendFactory?: (
    execution: NativeExecutionInput,
    /** runnerEnvironment: the environment the Runner of this execution is launched with (read at launch). */
    context?: { recoveryPurpose: "execution" | "stop_cleanup"; runnerEnvironment?: () => Readonly<Record<string, string>> },
  ) => NativeSessionBackend;
  /** Test seam for observing the native-session shutdown boundary before lease destruction. */
  closeWarmNativeSessionsForRun?: (input: {
    runId: string;
    reason: string;
  }) => Promise<{ closed: number; busy: number; failed: number }>;
  /** Test seam for changing a continuation issue at the final pre-dispatch boundary. */
  beforeResolvedInteractionContinuationDispatchCheck?: (input: {
    runId: string;
    issueId: string;
  }) => Promise<void>;
  /** Test seam for racing an issue mutation immediately before the final dispatch gate. */
  afterResolvedInteractionContinuationDispatchCheck?: (input: {
    runId: string;
    issueId: string;
  }) => Promise<void>;
}

export { postWorkspaceReadyComment } from "./heartbeat/runtime-services.js";

export { postNativeModelFallbackWarning } from "./heartbeat/runtime-selection.js";

function isTruthyRuntimeEnvValue(value: string | undefined) {
  return value === "true" || value === "1" || value === "yes" || value === "on";
}

export function resolveHeartbeatSchedulingSuppression(
  env: Record<string, string | undefined> = process.env,
  overrides: { allowWorktreeRunExecution?: boolean } = {},
): {
  suppressed: boolean;
  reason:
    "worktree_instance" | "database_restore_in_progress" | "task_drain" | null;
} {
  if (
    isTruthyRuntimeEnvValue(env.PAPERCLIP_IN_WORKTREE) &&
    !overrides.allowWorktreeRunExecution
  ) {
    return { suppressed: true, reason: "worktree_instance" };
  }
  if (
    isTruthyRuntimeEnvValue(env.PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS) ||
    isTruthyRuntimeEnvValue(env.PAPERCLIP_RESTORE_IN_PROGRESS)
  ) {
    return { suppressed: true, reason: "database_restore_in_progress" };
  }
  if (readTaskDrain(new Date()) !== null) {
    return { suppressed: true, reason: "task_drain" };
  }
  return { suppressed: false, reason: null };
}

/**
 * What a preparation puts in a run's context from its task's project: the workspace, environment, secrets, skills,
 * services, guidance and rendered task text. A run that was never prepared holds these only as copies from the run
 * before it, and its own preparation makes them again.
 */
const PROJECT_PREPARED_CONTEXT_PATHS = [
  ["projectWorkspaceId"], ["executionWorkspaceId"], ["paperclipWorkspace"], ["paperclipWorkspaces"], ["priorWorkspace"],
  ["executionContinuation", "priorWorkspace"], ["paperclipWake", "executionContinuation", "priorWorkspace"], ["paperclipWake", "executionWorkspace"],
  ["paperclipEnvironment"], ["paperclipSecrets"], ["paperclipSecretIdentity"],
  ["paperclipRuntimeServiceIntents"], ["paperclipRuntimeServices"], ["paperclipRuntimePrimaryUrl"],
  ["skillVersions"], ["skillSelectionSnapshot"], ["shadowedSkills"],
  ["connectionInstructions"], ["paperclipWake", "connectionInstructions"],
  ["paperclipWake", "connectorSkillInstructions"], ["paperclipWake", "mcpAppContext"],
  ["paperclipTaskMarkdown"], ["paperclipTaskMarkdownCompact"], ["paperclipTaskMarkdownAssignment"],
  ["paperclipTaskMarkdownAssignmentCompact"], ["paperclipTaskBriefSha256"], ["paperclipTurnContext"],
];
/** A session that a person chose to resume, with its directory. The run after that one goes on with the task's session. */
const RESUMED_SESSION_CONTEXT_PATHS = [["resumeFromRunId"], ["resumeSessionDisplayId"], ["resumeSessionParams"]];
/** Limits a run must keep: its trust policy, and the workspaces that a run before it refused. They can name the old project. */
const KEPT_LIMIT_CONTEXT_KEYS = sql`array['executionPolicy', 'workspaceValidationRecovery', 'retryWorkspaceRefusal']`;

/**
 * A run queued before its task moved still names the old project, and its setup is refused. When its first
 * preparation starts, give it the project its task is in, as a run woken after the move has.
 *
 * One statement decides and writes. It matches only the start that claimed the run and still holds its lease, on a
 * run that was never prepared, handed off or stopped, that holds no budget and no limit it must keep, and that every
 * attempted-run cap of the project has counted. Any other start is left as it is.
 */
async function takeTaskProjectBeforeFirstPreparation(db: Db, input: {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "startedAt" | "contextSnapshot">;
  context: Record<string, unknown>;
  issueId: string;
  projectId: string | null;
}): Promise<boolean> {
  const { run, context, issueId, projectId } = input;
  if (readNonEmptyString(context.projectId) === projectId || !run.startedAt) return false;
  const droppedPaths = [["projectId"], ...PROJECT_PREPARED_CONTEXT_PATHS, ...(context.retryOfRunId ? RESUMED_SESSION_CONTEXT_PATHS : [])];
  const attempts = and(eq(budgetRunAttempts.companyId, run.companyId), eq(budgetRunAttempts.heartbeatRunId, run.id));
  const noStop = (key: string) =>
    sql`coalesce(${heartbeatRuns.resultJson} -> ${key}::text, '{}'::jsonb) in ('{}'::jsonb, 'null'::jsonb)`;
  const [written] = await db.update(heartbeatRuns).set({
    contextSnapshot: sql`${droppedPaths.reduce((kept, path) => sql`${kept} #- ${`{${path.join(",")}}`}::text[]`,
      sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb)`)} || ${JSON.stringify(projectId ? { projectId } : {})}::jsonb`,
    updatedAt: new Date(),
  }).where(and(
    eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.id, run.id),
    // The start that claimed the run, while its lease is live: a shutdown handoff changes only the expiry.
    eq(heartbeatRuns.status, "running"),
    eq(heartbeatRuns.controllerBootId, legacyControllerBootId),
    eq(heartbeatRuns.startedAt, run.startedAt),
    or(eq(heartbeatRuns.executionStage, "preparing"), isNull(heartbeatRuns.executionStage)),
    sql`${heartbeatRuns.controllerLeaseExpiresAt} > clock_timestamp()`,
    // Never prepared.
    eq(heartbeatRuns.processLossRetryCount, 0),
    sql`${heartbeatRuns.usageJson} -> 'ledgerScope' is null`,
    sql`${heartbeatRuns.usageJson} -> 'budgetDispatch' is null`,
    sql`${heartbeatRuns.resultJson} -> 'configurationSupersession' is null`,
    notExists(db.select({ id: budgetReservations.id }).from(budgetReservations)
      .where(and(eq(budgetReservations.companyId, run.companyId), eq(budgetReservations.runId, run.id)))),
    sql`not (coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) ?| ${KEPT_LIMIT_CONTEXT_KEYS})`,
    // The claim counted the run's attempt under its stored project. It must not be on another project's cap, nor
    // missing from this project's.
    notExists(db.select({ id: budgetRunAttempts.id }).from(budgetRunAttempts)
      .where(and(attempts, sql`${budgetRunAttempts.projectId} is distinct from ${projectId}::uuid`))),
    projectId ? or(
      notExists(db.select({ id: budgetPolicies.id }).from(budgetPolicies).where(and(eq(budgetPolicies.companyId, run.companyId),
        eq(budgetPolicies.scopeType, "project"), eq(budgetPolicies.scopeId, projectId), eq(budgetPolicies.isActive, true),
        eq(budgetPolicies.metric, "attempted_runs"), sql`${budgetPolicies.amount} > 0`))),
      exists(db.select({ id: budgetRunAttempts.id }).from(budgetRunAttempts).where(and(attempts, ne(budgetRunAttempts.outcome, "blocked")))),
    ) : undefined,
    // Never handed off. A retry copies the first-turn receipt of the run before it, which names that run.
    sql`${heartbeatRuns.runnerProfileJson} -> 'nativeExecutionInput' is null`,
    sql`${heartbeatRuns.resultJson} -> 'firstTurnDispatchCommitted' is null`,
    sql`${heartbeatRuns.contextSnapshot} #>> '{firstTurnQueuedInput,runId}' is distinct from ${run.id}::text`,
    notExists(db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)))),
    // No Stop, as run control reads one.
    noStop("cancellation"), noStop("startupCancellation"), noStop("nativeCancellation"),
    sql`coalesce(${heartbeatRuns.resultJson} #>> '{executionCancellation,state}', '') not in ('requested', 'acknowledged')`,
    // The task is still in this project.
    exists(db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId),
      projectId ? eq(issues.projectId, projectId) : isNull(issues.projectId)))),
  )).returning({ id: heartbeatRuns.id });
  if (!written) return false;
  // Change the context this start holds; it already carries changes that the stored row does not have.
  for (const held of new Set([context, parseObject(run.contextSnapshot)])) {
    for (const path of droppedPaths) delete path.slice(0, -1).reduce((at, key) => parseObject(at[key]), held)[path.at(-1)!];
    if (projectId) held.projectId = projectId;
  }
  return true;
}

export function heartbeatService(
  db: Db,
  options: HeartbeatServiceOptions = {},
) {
  const localDispatch = processRunDispatch(db);
  const { finalizeAgentStatus } = createHeartbeatAgentStatus(db);
  const agentPrewarm =
    options.agentPrewarmCoordinator ??
    createAgentPrewarmCoordinator(db, {
      pluginWorkerManager: options.pluginWorkerManager,
    });
  const {
    getAgent,
    resolveSessionBeforeForWakeup,
    getRun,
    getRunCleanupState,
    getRunExecutionWait,
    getRunWorkspaceSettlement,
    getRunStatus,
    ensureRuntimeState,
    getTaskSession,
    getLatestAgentConfigRevision,
    evaluateSessionCompaction,
    upsertTaskSession,
    resolveNormalizedUsageForSession,
    clearTaskSessions,
    resolveExplicitResumeSessionOverride,
    hasResolvablePriorSessionWorkspaceForWake,
    getRunReadAccess,
    getRunLogAccess,
    getRunWorkspaceAccess,
    listRuns,
    getRuntimeStateWithSessions,
    listTaskSessions,
    resetRuntimeSession,
    listEvents,
    getRetryExhaustedReason,
    getRunIssueSummary,
    getRunIssueControl,
    getActiveRunIssueControlForAgent,
    getActiveRunForAgent,
    getQueuedAssignmentRunForIssue,
    getActiveRunIssueSummaryForAgent,
  } = createHeartbeatRunState(db);
  const {
    toAgentOrgRow,
    listCompanyAgentOrgRows,
    groupAgentOrgRowsByCompany,
    getIssueExecutionContext,
    mergeCheckedOutIssueIntoExecutionContext,
    getPinnedSkillTestContext,
    getRoutineEnvForExecutionIssue,
    getRoutineEnvForExecutionIssueWithFence,
    resolveResponsibleUserIdForRunSeed,
    resolveResponsibleUserIdForRun,
    resolveResponsibleUserIdForRunContext,
  } = createHeartbeatRunPreparation(db);
  let shutdownInProgress = false;
  const instanceSettings = instanceSettingsService(db);
  const getCurrentUserRedactionOptions = async () => ({
    enabled: (await instanceSettings.getGeneral()).censorUsernameInLogs,
  });
  const runtimeEnv = options.runtimeEnv ?? process.env;
  const inWorktreeRuntime = isTruthyRuntimeEnvValue(
    runtimeEnv.PAPERCLIP_IN_WORKTREE,
  );
  // Preview worktree instances suppress the run engine by default. Users can lift
  // that per-worktree via the `enableWorktreeRunExecution` experimental setting
  // (worktree instances have their own isolated DB, so it can't affect the parent).
  // Only worktree runtimes ever read the setting; a short TTL keeps the hot-path
  // suppression checks off the DB, and a read failure falls back to prior/default
  // (fail closed to suppression).
  let cachedWorktreeRunExecutionOverride: {
    allowed: boolean;
    cutoff: Date | null;
    at: number;
  } = {
    allowed: false,
    cutoff: null,
    at: 0,
  };
  const WORKTREE_RUN_EXECUTION_OVERRIDE_TTL_MS = 3_000;
  const resolveWorktreeRunExecutionOverride = async (fresh = false) => {
    if (!inWorktreeRuntime) return { allowed: false, cutoff: null };
    const now = Date.now();
    if (
      !fresh && now - cachedWorktreeRunExecutionOverride.at <
      WORKTREE_RUN_EXECUTION_OVERRIDE_TTL_MS
    ) {
      return cachedWorktreeRunExecutionOverride;
    }
    try {
      const activation = resolveWorktreeRunExecutionActivation(
        await instanceSettings.getExperimental(),
        runtimeEnv.PAPERCLIP_INSTANCE_ID?.trim() || null,
      );
      const cutoff = activation.armed ? new Date(activation.cutoff) : null;
      cachedWorktreeRunExecutionOverride = {
        allowed: Boolean(
          activation.armed && cutoff && !Number.isNaN(cutoff.getTime()),
        ),
        cutoff: cutoff && !Number.isNaN(cutoff.getTime()) ? cutoff : null,
        at: now,
      };
    } catch (error) {
      if (fresh) throw error;
      // Keep the prior (default-false) value so a settings read failure fails
      // closed to the safe suppressed state.
    }
    return cachedWorktreeRunExecutionOverride;
  };
  const getSchedulingSuppression = async (fresh = false) => {
    const override = await resolveWorktreeRunExecutionOverride(fresh);
    return resolveHeartbeatSchedulingSuppression(runtimeEnv, {
      allowWorktreeRunExecution: override.allowed,
    });
  };
  const getWorktreeExecutionCutoff = async () => {
    const override = await resolveWorktreeRunExecutionOverride();
    return override.allowed ? override.cutoff : null;
  };

  const runLogStore = getRunLogStore();
  const traceStore = providerTraceStore(db);
  const secretsSvc = secretService(db);
  const companySkills = companySkillService(db);
  const issuesSvc = issueService(db);
  const treeControlSvc = issueTreeControlService(db);
  const pluginWorkerManager = options.pluginWorkerManager ?? getRegisteredPluginWorkerManager(db);
  const executionWorkspacesSvc = executionWorkspaceService(db, { pluginWorkerManager });
  const environmentsSvc = environmentService(db);
  const environmentRuntime =
    options.environmentRuntime ??
    environmentRuntimeService(db, {
      pluginWorkerManager,
    });
  const instructionCopies = agentInstructionWorkingCopyService(db, { environmentRuntime });
  const envOrchestrator = environmentRunOrchestrator(db, {
    pluginWorkerManager,
    environmentRuntime,
  });
  const workspaceOperationsSvc = workspaceOperationService(db);
  const budgetHooks = {
    cancelWorkForScope: cancelBudgetScopeWork,
  };
  const recoverLegacyAccountingReceipt = (companyId: string, runId: string) =>
    recoverLegacyProcessSettlement(db, companyId, runId, id =>
      !activeRunExecutions.has(id) && !runningProcesses.has(id) && !adapterExecutionControls.has(id)
      && !processRunCancellationSettlements.has(id) && !failedProcessRunCancellations.has(id));
  const accountingRecoveryDb = accountingDb(db);
  const reconcileCostAccounting = createCostAccountingReconciler(accountingRecoveryDb, budgetHooks, async () => {
    const outcomes = await Promise.allSettled([
      decisionModelService(accountingRecoveryDb, { budgetHooks }).recoverInterrupted(),
      promptInjectionPreventionService(accountingRecoveryDb, { budgetHooks }).recoverInterrupted(),
      responsibilitySummaryModelGenerator(accountingRecoveryDb).recoverInterrupted(),
    ]);
    const failed = outcomes.find(outcome => outcome.status === "rejected");
    if (failed?.status === "rejected") throw failed.reason;
  });
  const budgets = budgetService(db, budgetHooks);
  const recovery = recoveryService(db, {
    enqueueWakeup,
    liveRunExecutions,
    // Bound at call time: the heartbeat recovery module is created below.
    settleLostRunProcess: scope => recoverActiveExecutions(scope),
    startSavedWorkRecovery: source => startOverdueWorkspaceRecovery(db, environmentRuntime, resumeRemoteStopComments, source),
    cancelStalledQueuedRun: createStalledQueuedRunCancel({ setRunStatusFromLive, setWakeupStatus, appendRunEvent, releaseIssueExecutionAndPromote }),
    withdrawRun: (runId, expectedStatus) => cancelRunInternal(runId, "Cancelled because the task changed hands before this run started",
      { expectedStatus, errorCode: "issue_reassigned", suppressImmediateRecovery: true }),
    settleExplicitContinuationRetry: releaseIssueExecutionAndPromote,
    scheduleRecoveryRetry: async (runId, outcome, workspaceWait, latestRunSeenId = runId) => {
      const [run] = await db
        .select()
        .from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId));
      if (!run) return null;
      const agent = await getAgent(run.agentId);
      if (!agent || agent.companyId !== run.companyId) return null;
      const result = await scheduleBoundedRetryForRun(run, agent, { workspaceWait, latestRunSeenId: workspaceWait ? undefined : latestRunSeenId });
      // The scheduler's own lane verdict, so the sweep reports exhaustion even
      // when its lane (for example interrupted_preparation after cleanup)
      // differs from the synchronous budget check below.
      if (outcome && result.outcome === "retry_exhausted") {
        outcome.retryExhausted = true;
        // The task-wide cap can refuse an attempt that still fits this chain.
        outcome.retryChainExhausted = result.attempt > result.maxAttempts;
      }
      if (outcome && result.outcome === "not_scheduled" && "errorCode" in result) {
        if (result.errorCode === "continuation_user_authorization_missing") outcome.continuationRefused = true;
        if (result.errorCode === "person_stopped") outcome.personStopped = true;
        if (result.errorCode === "workspace_wait_changed") outcome.workspaceWaitChanged = true;
      }
      return result.outcome === "scheduled" ? result.run : null;
    },
    // Mirrors scheduleBoundedRetryForRun's transient budget check: a failed
    // or interrupted run that has already consumed every bounded transient
    // attempt cannot be retried again through this lane.
    transientRetryBudgetSpent: failedRunRetryBudgetSpent,
    ownsPreparationRetry: failedPreparationOwnsBoundedRetry,
  });
  const runDispatch = createRunDispatch(db);
  const {
    scheduleBoundedRetryForRun,
    timerClaimWasFirstHeartbeat,
    scheduleInteractionContinuationInfrastructureRetryIfEligible,
    findSharedWorkspaceHolder,
    findExecutionWorkspaceHolder,
    finalizeAiConnectionBusyDeferral,
    finalizeWorkspaceBusyDeferral,
    finalizeAgentDirectoryBusyDeferral,
    promoteDueScheduledRetries,
    nextScheduledRetryAt,
    retryScheduledRetryNow,
    scheduleBoundedRetry,
  } = createHeartbeatRetries(db, {
    appendRunEvent,
    escalatePlanApprovalResumeFailureNeedsAttention,
    getAgentInvokability,
    runDispatch,
    resolveSessionBeforeForWakeup,
    resolveResponsibleUserIdForRunContext,
    recordPlanApprovalResumeFailureRetry,
    setRunStatusIfRunning,
    setWakeupStatus,
    getRun,
    getAgent,
    releaseIssueExecutionAndPromote,
    finalizeAgentStatus,
    getWorktreeExecutionCutoff,
    applyRunDispatchPostCommitEffects,
  });

  const {
    registerResidualRecoveryWork: registerResidualRecoveryOwner,
    sweepPendingCleanupLeases,
    markNativeOwnershipUnverified,
    prepareHotRestartShutdown,
    closeIdleWarmSessionsForShutdown,
    reconcileHotRestartAdoption,
    recoverNativeRunsAfterRestart,
    recoverActiveExecutions,
    reapOrphanedRuns,
    sweepOrphanedActiveLeases,
    drainRunningRunsForShutdown,
    handOffNativeRunsForShutdown,
    registerScheduledRetryCancellationWork,
    registerRetainedNativeSessionCleanupWork,
    registerNativeWorkspaceFinalizationWork,
    registerNativeEnvironmentSettlementWork,
  } = createHeartbeatRecovery(db, {
    pluginWorkerManager,
    resumeTurnStoppedRun: (runId) => resumeTurnStoppedRun(db, runId, enqueueWakeup),
    resumeAgentPauseTurnStop: (run) => resumeAgentPauseTurnStops(db, run, enqueueWakeup),
    enterShutdown: () => {
      shutdownInProgress = true;
      if (crossProcessWorkEnabled()) heartbeatQueue.stopPluginWorkerRedispatch();
    },
    scheduleBoundedRetryForRun,
    appendRunEvent,
    environmentRuntime,
    scheduleNativeSessionResumeDispatch,
    getRun,
    getRunWorkspaceSettlement,
    executeRun,
    activeRunExecutionPromises,
    cancelHeartbeatNativeRun,
    terminateHeartbeatRunProcess,
    setRunStatusIfRunning,
    mergeRunStopMetadataForAgent,
    setWakeupStatus,
    classifyAndPersistRunLiveness,
    releaseEnvironmentLeasesForRun,
    releaseIssueExecutionAndPromote,
    finalizeAgentStatus,
    timerClaimWasFirstHeartbeat,
    environmentsSvc,
    acknowledgeRemoteStop,
    resumeRemoteStopComments,
    setRunStatusFromLive,
    instructionCopies,
    dispatchPendingNativeStatusWakeups,
    runtimeEnv,
    cancelRunInternal,
    activeRunExecutions,
    setRunStatus,
    getAgent,
    scheduleInteractionContinuationInfrastructureRetryIfEligible,
    startNextQueuedRunForAgent,
  });

  // Applies the post-commit effects a run-dispatch operation returns, on a
  // best-effort basis, exactly as this service publishes them for every
  // other run write. A publish failure never rolls back the write that
  // already committed.
  function applyRunDispatchPostCommitEffects(effects: PostCommitEffect[]) {
    for (const effect of effects) {
      if (effect.kind === "run_queued") {
        publishLiveEvent({
          companyId: effect.companyId,
          type: "heartbeat.run.queued",
          payload: {
            runId: effect.runId,
            agentId: effect.agentId,
            invocationSource: effect.invocationSource,
            triggerDetail: effect.triggerDetail,
            wakeupRequestId: effect.wakeupRequestId,
          },
        });
      } else {
        publishLiveEvent({
          companyId: effect.companyId,
          type: "heartbeat.run.status",
          payload: buildHeartbeatRunStatusLiveEventPayload({
            id: effect.runId,
            agentId: effect.agentId,
            status: effect.status,
            invocationSource: effect.invocationSource,
            triggerDetail: effect.triggerDetail,
            error: effect.error,
            errorCode: effect.errorCode,
            startedAt: effect.startedAt,
            finishedAt: effect.finishedAt,
            resultJson: effect.result,
            contextSnapshot: { source: effect.contextSource },
          }),
        });
        publishRunLifecyclePluginEventData(effect);
        if (
          isHeartbeatRunTerminalStatus(effect.status) &&
          effect.previousStatus !== effect.status
        ) {
          clearHeartbeatRunRuntimeStatus(effect.runId);
          void emitAgentTaskRunById(db, {
            runId: effect.runId,
            companyId: effect.companyId,
          });
        }
      }
    }
  }

  // The wake-queue module's plain snapshots hold only the fields the release
  // decision needs; escalation needs the full row, so this re-reads both by
  // id after the release transaction has committed. Returns null when either
  // row is gone, so both escalation adapters below skip the escalation call.
  async function loadStrandedEscalationRows(input: {
    issue: WakeQueueIssueSnapshot;
    latestRun: WakeQueueRunSnapshot;
  }) {
    const [issueRow] = await db
      .select()
      .from(issues)
      .where(and(eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId)));
    const [runRow] = await db
      .select()
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.latestRun.id), eq(heartbeatRuns.companyId, input.latestRun.companyId)));
    if (!issueRow || !runRow) return null;
    return { issueRow, runRow };
  }

  // Reproduces `adapters/postgres.ts`'s former `buildBlockedRecoveryNotice`
  // four-arm switch, now built once here from the full run row this file
  // already re-reads through `loadStrandedEscalationRows`.
  function buildStrandedRecoveryNoticeForKind(
    noticeKind: ReleaseRecoveryBlockedNoticeKind,
    input: { issueStatus: "todo" | "in_progress"; runRow: typeof heartbeatRuns.$inferSelect },
  ): {
    notice: StrandedRecoveryNoticeSeed;
    recoveryCause:
      | typeof WORKSPACE_VALIDATION_RECOVERY_CAUSE
      | typeof CONFIGURATION_INCOMPLETE_RECOVERY_CAUSE
      | typeof EXECUTION_REVIEW_PARTICIPANT_RECOVERY_CAUSE
      | undefined;
  } {
    if (noticeKind === "workspace_validation") {
      return { notice: buildWorkspaceValidationRecoveryNoticeSeed(), recoveryCause: WORKSPACE_VALIDATION_RECOVERY_CAUSE };
    }
    if (noticeKind === "configuration_incomplete") {
      const configurationIncomplete = parseObject(parseObject(input.runRow.resultJson).configurationIncomplete);
      return {
        notice: buildConfigurationIncompleteRecoveryNoticeSeed(
          Object.keys(configurationIncomplete).length > 0 ? configurationIncomplete : null,
        ),
        recoveryCause: CONFIGURATION_INCOMPLETE_RECOVERY_CAUSE,
      };
    }
    if (noticeKind === "execution_review_participant") {
      return {
        notice: buildExecutionReviewParticipantRecoveryNoticeSeed(),
        recoveryCause: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_CAUSE,
      };
    }
    return {
      notice: buildImmediateExecutionPathRecoveryNoticeSeed({
        status: input.issueStatus,
        workspaceProviderFailure: readWorkspaceProviderFailure(input.runRow.resultJson),
      }),
      recoveryCause: undefined,
    };
  }

  const wakeQueue = createWakeQueue(db, {
    resolveResponsibleUserId: async (input, reader) => {
      // `input.issue` is the wake-queue module's own transaction-scoped
      // snapshot; using it here, instead of re-reading the issue through
      // `getIssueExecutionContext`, keeps this read off a second connection
      // while the module's transaction is open, and keeps it seeing the
      // in-transaction issue status rather than a stale one.
      return resolveResponsibleUserIdForRunSeed({
        companyId: input.companyId,
        contextSnapshot: input.contextSnapshot,
        issueContext: input.issue,
        // The wake-queue module's port type widens `env` to `unknown` so its
        // application layer stays free of this file's routine env type; the
        // value always comes from this file's own getRoutineEnvForExecutionIssue.
        routineEnvContext: input.routineEnvContext as Awaited<
          ReturnType<typeof getRoutineEnvForExecutionIssue>
        >,
        requestedByActorType: input.requestedByActorType,
        requestedByActorId: input.requestedByActorId,
        source: input.source as WakeupOptions["source"],
        triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"],
        existingRunResponsibleUserId: input.existingRunResponsibleUserId,
      }, reader);
    },
    getRoutineEnv: async (input, reader) => {
      // Same reason as `resolveResponsibleUserId` above: use the passed-in
      // transaction-scoped issue snapshot instead of reading the issue again.
      return getRoutineEnvForExecutionIssue(input.companyId, input.issue, reader);
    },
    resolveSessionBeforeForWakeup: async (input, reader) => {
      // Scoped to this port only, so a wake-queue agent id can never resolve
      // a session against another company's agent row. The shared `getAgent`
      // helper below has no company predicate, so this reads the agent
      // directly with the company named in its own `WHERE` clause.
      const agent = await reader
        .select()
        .from(agents)
        .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)))
        .then((rows) => rows[0] ?? null);
      if (!agent) return null;
      return resolveSessionBeforeForWakeup(agent, input.taskKey, reader);
    },
    // These four helpers stay in this file today; the wake-queue module
    // receives them here so it never imports this file, the service it is
    // extracted from.
    wakeAdmissionHelpers: {
      filterZombieCoalesceTarget,
      mergeCoalescedContextSnapshot,
      shouldDeferFollowupWakeForSameIssue,
      shouldQueueFollowupForRunningIssueWake,
    },
    recovery: {
      escalateStrandedAssignedIssue: async (input) => {
        const rows = await loadStrandedEscalationRows(input);
        if (!rows) return;
        const { notice, recoveryCause } = buildStrandedRecoveryNoticeForKind(input.noticeKind, {
          issueStatus: input.issue.status === "todo" ? "todo" : "in_progress",
          runRow: rows.runRow,
        });
        await recovery.escalateStrandedAssignedIssue({
          issue: rows.issueRow,
          previousStatus: input.previousStatus,
          latestRun: rows.runRow,
          notice,
          recoveryCause,
        });
      },
      escalateStrandedRecoveryIssueInPlace: async (input) => {
        const rows = await loadStrandedEscalationRows(input);
        if (!rows) return;
        await recovery.escalateStrandedRecoveryIssueInPlace({
          issue: rows.issueRow,
          previousStatus: input.previousStatus,
          latestRun: rows.runRow,
        });
      },
    },
  });

  const claimedRunPrefetchCache = createClaimedRunPrefetchCache();

  const heartbeatQueue = createHeartbeatQueue(db, {
    onClaimedRunPrefetch: (claimedRun, claimedAgent) => {
      claimedRunPrefetchCache.capture(claimedRun, claimedAgent);
    },
    canStartNewExternalBotWork: async agent => {
      if (agent.adapterType !== "paperclip_runner" || agent.adapterConfig.provider !== "grok_bot") return true;
      const aiConnection = aiRuntimeConnectionBindingSchema.safeParse(agent.runtimeConfig?.aiConnection);
      if (aiConnection.success && aiConnection.data.mode === "router") return true;
      return dotRunnerBroker(db).canStartNewWork(agent.companyId, agent.id,
        readNonEmptyString(agent.adapterConfig.externalBindingId) ?? "");
    },
    applyWakeQueuePostCommitEffects,
    setRunStatusFromLive,
    setWakeupStatus,
    appendRunEvent,
    releaseIssueExecutionAndPromote,
    resumeTaskRetry: (companyId: string, requestId: string) => runControl.resumeTaskRetry(companyId, requestId),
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
    localDispatch,
    // A newer server that already starts runs takes new run starts during a deploy overlap.
    isRunAdmissionClosed: () => shutdownInProgress || isProcessRunAdmissionClosed()
      || (options.runStartHandover ? options.runStartHandover.isYielding() : isYieldingRunStarts()),
    refreshRunAdmission: () => options.runStartHandover ? options.runStartHandover.refreshIfStale() : refreshRunStartYieldIfStale(),
    resumeExecutionWaitComments,
    getWorktreeExecutionCutoff,
    resumeQueuedCommentInterrupt,
    resumeSavedLegacyComments,
    cancelActiveForAgentInternal,
    listCompanyAgentOrgRows,
    executeRun,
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
  });

  const {
    releaseRunClaimedJustBeforeSuppression,
    claimQueuedRun,
    withChatControlRecoveryGate,
    trackWakeup,
    resumeQueuedRuns,
    parseHeartbeatPolicy,
    nextTimerHeartbeatAt,
    claimDueTimerHeartbeat,
  } = heartbeatQueue;

  // Earlier factories capture these callbacks before queue construction.
  function enqueueWakeup(...args: Parameters<typeof heartbeatQueue.enqueueWakeup>) {
    return heartbeatQueue.enqueueWakeup(...args);
  }

  function startNextQueuedRunForAgent(...args: Parameters<typeof heartbeatQueue.startNextQueuedRunForAgent>) {
    return heartbeatQueue.startNextQueuedRunForAgent(...args);
  }

  function dispatchPendingNativeStatusWakeups(...args: Parameters<typeof heartbeatQueue.dispatchPendingNativeStatusWakeups>) {
    return heartbeatQueue.dispatchPendingNativeStatusWakeups(...args);
  }

  function resumeQueuedRunsAfterDrain(...args: Parameters<typeof heartbeatQueue.resumeQueuedRunsAfterDrain>) {
    for (const pending of nativeRecoveryDeadlines.values()) {
      pending.rearm();
    }
    const promise = heartbeatQueue.resumeQueuedRunsAfterDrain(...args);
    activeWakeupPromises.add(promise);
    void promise.then(
      () => { activeWakeupPromises.delete(promise); },
      () => { activeWakeupPromises.delete(promise); },
    );
    return promise;
  }

  // Counted as a pending wake so drain and upgrade readiness see it in flight.
  function resumeFreshQueuedRunsAtStartup() {
    const promise = heartbeatQueue.resumeFreshQueuedRunsAtStartup();
    activeWakeupPromises.add(promise);
    void promise.then(
      () => { activeWakeupPromises.delete(promise); },
      () => { activeWakeupPromises.delete(promise); },
    );
    return promise;
  }

  const runLifecycle = createHeartbeatLifecycle(db, {
    issuesSvc,
    recovery,
    companySkills,
    getRunStatus,
    emitTerminalAgentTaskRun,
    getIssueExecutionContext,
    budgets,
    enqueueWakeup,
    getCurrentUserRedactionOptions,
    treeControlSvc,
    getAgentInvokability,
    resolveSessionBeforeForWakeup,
    resolveResponsibleUserIdForRunContext,
    ensureRuntimeState,
    budgetHooks,
  });

  const {
    persistRunProcessMetadata,
    recordCurrentHeartbeatRunRuntimeProgress,
    completeSkillTestRunForHeartbeatOutcome,
    refreshContinuationSummaryForRun,
    findRunIssueComment,
    findLatestCompletedFinalAgentMessage,
    parseMaxTurnContinuationPolicy,
    finalizeIssueCommentPolicy,
    handleIssueReviewPathDisposition,
    handleRunLivenessContinuation,
    handleSuccessfulRunHandoff,
    updateRuntimeState,
    terminalizeRunOnLeaseRelease,
    clearDetachedRunWarning,
  } = runLifecycle;

  // Earlier factories capture these callbacks before lifecycle construction.
  function appendRunEvent(...args: Parameters<typeof runLifecycle.appendRunEvent>) {
    return runLifecycle.appendRunEvent(...args);
  }

  function appendRunEventBatch(...args: Parameters<typeof runLifecycle.appendRunEventBatch>) {
    return runLifecycle.appendRunEventBatch(...args);
  }

  function escalatePlanApprovalResumeFailureNeedsAttention(...args: Parameters<typeof runLifecycle.escalatePlanApprovalResumeFailureNeedsAttention>) {
    return runLifecycle.escalatePlanApprovalResumeFailureNeedsAttention(...args);
  }

  function recordPlanApprovalResumeFailureRetry(...args: Parameters<typeof runLifecycle.recordPlanApprovalResumeFailureRetry>) {
    return runLifecycle.recordPlanApprovalResumeFailureRetry(...args);
  }

  function setRunStatusIfRunning(...args: Parameters<typeof runLifecycle.setRunStatusIfRunning>) {
    return runLifecycle.setRunStatusIfRunning(...args);
  }

  function setWakeupStatus(...args: Parameters<typeof runLifecycle.setWakeupStatus>) {
    return runLifecycle.setWakeupStatus(...args);
  }

  function mergeRunStopMetadataForAgent(...args: Parameters<typeof runLifecycle.mergeRunStopMetadataForAgent>) {
    return runLifecycle.mergeRunStopMetadataForAgent(...args);
  }

  function classifyAndPersistRunLiveness(...args: Parameters<typeof runLifecycle.classifyAndPersistRunLiveness>) {
    return runLifecycle.classifyAndPersistRunLiveness(...args);
  }

  function setRunStatusFromLive(...args: Parameters<typeof runLifecycle.setRunStatusFromLive>) {
    return runLifecycle.setRunStatusFromLive(...args);
  }

  function setRunStatus(...args: Parameters<typeof runLifecycle.setRunStatus>) {
    return runLifecycle.setRunStatus(...args);
  }

  function publishRunLifecyclePluginEventData(...args: Parameters<typeof runLifecycle.publishRunLifecyclePluginEventData>) {
    return runLifecycle.publishRunLifecyclePluginEventData(...args);
  }

  function publishRunLifecyclePluginEvent(...args: Parameters<typeof runLifecycle.publishRunLifecyclePluginEvent>) {
    return runLifecycle.publishRunLifecyclePluginEvent(...args);
  }

  const runControl = createHeartbeatRunControl(db, {
    scheduleBoundedRetry,
    verifyStartupCleanup: async run => {
      const marker = readNativeStartupCleanup(run);
      const [lease] = marker ? await db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
        eq(environmentLeases.id, marker.leaseId),
      )) : [];
      // Startup owns its task, not a borrowed idle conversation's box. Stop
      // that task with verified receipts; destroy only a newly created box.
      const borrowed = lease ? await isBorrowedReusableSandboxLease(db, lease) : false;
      await verifyNativeStartupCleanup(db, run, () => envOrchestrator.releaseForRun({
        heartbeatRunId: run.id, companyId: run.companyId, agentId: run.agentId, status: "expired",
        cancelActiveWork: true, providerResourceDisposition: borrowed ? "stop_and_retain" : "destroy",
      }));
      if (marker) await pluginWorkerManager?.retireStartup?.(marker.contextId);
    },
    getRun,
    getRunCleanupState,
    getRunExecutionWait,
    options,
    envOrchestrator,
    activeRunExecutions,
    enqueueWakeup,
    getAgent,
    sweepPendingCleanupLeases,
    getSchedulingSuppression,
    wakeQueue,
    applyWakeQueuePostCommitEffects,
    processRunCancellationSettlements,
    mergeRunStopMetadataForAgent,
    setRunStatusFromLive,
    failedProcessRunCancellations,
    setWakeupStatus,
    appendRunEvent,
    finalizeAgentStatus,
    timerClaimWasFirstHeartbeat,
    startNextQueuedRunForAgent,
    setRunStatus,
  });

  const {
    cancelInvocationsForAgentsInternal,
  } = runControl;

  // Earlier factories capture these callbacks before run-control construction.
  function cancelBudgetScopeWork(...args: Parameters<typeof runControl.cancelBudgetScopeWork>) {
    return runControl.cancelBudgetScopeWork(...args);
  }

  function releaseIssueExecutionAndPromote(...args: Parameters<typeof runControl.releaseIssueExecutionAndPromote>) {
    return runControl.releaseIssueExecutionAndPromote(...args);
  }

  function releaseEnvironmentLeasesForRun(...args: Parameters<typeof runControl.releaseEnvironmentLeasesForRun>) {
    return runControl.releaseEnvironmentLeasesForRun(...args);
  }

  function acknowledgeRemoteStop(...args: Parameters<typeof runControl.acknowledgeRemoteStop>) {
    return runControl.acknowledgeRemoteStop(...args);
  }

  function resumeRemoteStopComments(...args: Parameters<typeof runControl.resumeRemoteStopComments>) {
    return runControl.resumeRemoteStopComments(...args);
  }
  // The interrupted-preparation ownership kind settles a hold, then replays the
  // preparation through this same resume path (bounded, uncharged retry).
  const resumeSettledRun = async ({ companyId, runId }: { companyId: string; runId: string }) => {
    const run = await getRun(runId);
    if (run && run.companyId === companyId) await resumeRemoteStopComments(run);
  };
  registerHeldPreparationResumer(resumeSettledRun);
  registerCompletedTurnCleanupResumer(resumeSettledRun);

  function cancelRunInternal(...args: Parameters<typeof runControl.cancelRunInternal>) {
    return runControl.cancelRunInternal(...args);
  }

  function resumeExecutionWaitComments(...args: Parameters<typeof runControl.resumeExecutionWaitComments>) {
    return runControl.resumeExecutionWaitComments(...args);
  }

  function resumeQueuedCommentInterrupt(...args: Parameters<typeof runControl.resumeQueuedCommentInterrupt>) {
    return runControl.resumeQueuedCommentInterrupt(...args);
  }

  function resumeSavedLegacyComments(...args: Parameters<typeof runControl.resumeSavedLegacyComments>) {
    return runControl.resumeSavedLegacyComments(...args);
  }

  function cancelActiveForAgentInternal(...args: Parameters<typeof runControl.cancelActiveForAgentInternal>) {
    return runControl.cancelActiveForAgentInternal(...args);
  }

  // Applies the post-commit effects a wake-queue release returns, exactly as
  // the original release function did before its writes moved into that
  // module: publish + dispatch a promoted or recovery run, log a reopened
  // issue's activity entry.
  async function applyWakeQueuePostCommitEffects(effects: WakeQueuePostCommitEffect[]) {
    for (const effect of effects) {
      if (effect.kind === "conversation_retry_requested") {
        const [source] = await db.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, effect.companyId), eq(heartbeatRuns.id, effect.runId),
        ));
        const agent = source ? await getAgent(source.agentId) : null;
        if (source && agent && agent.companyId === source.companyId) {
          const retry = await scheduleBoundedRetryForRun(source, agent, effect.reviewParticipant ? {
            retryReason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_RETRY_REASON,
            wakeReason: EXECUTION_REVIEW_PARTICIPANT_RECOVERY_WAKE_REASON,
          } : undefined);
          const issueId = readNonEmptyString(source.contextSnapshot?.issueId);
          if (retry.outcome !== "scheduled" && source.contextSnapshot?.explicitUserContinuation && issueId &&
              !adapterExecutionControls.has(source.id) && !(await getExecutionBlocker(db, source.companyId, issueId))) {
            // Cleanup has settled, so exhaustion or revoked/missing authority
            // must not retain a terminal claim. Do not request another retry.
            const settled = await wakeQueue.releaseIssueExecution({ companyId: source.companyId,
              runId: source.id, now: new Date(), suppressImmediateRecovery: true });
            await applyWakeQueuePostCommitEffects(settled.postCommitEffects);
          }
        }
      } else if (effect.kind === "run_queued") {
        publishLiveEvent({
          companyId: effect.run.companyId,
          type: "heartbeat.run.queued",
          payload: {
            runId: effect.run.id,
            agentId: effect.run.agentId,
            invocationSource: effect.run.invocationSource,
            triggerDetail: effect.run.triggerDetail,
            wakeupRequestId: effect.run.wakeupRequestId,
          },
        });
        await startNextQueuedRunForAgent(effect.run.agentId);
      } else {
        await logActivity(db, {
          companyId: effect.companyId,
          actorType: "system",
          actorId: "heartbeat",
          agentId: effect.agentId,
          runId: effect.runId,
          action: "issue.updated",
          entityType: "issue",
          entityId: effect.issueId,
          details: {
            status: "todo",
            reopened: true,
            reopenedFrom: effect.reopenedFrom,
            source: "deferred_comment_wake",
            identifier: effect.identifier,
          },
        });
      }
    }
  }

  const taskWatchdogs = taskWatchdogService(db, { enqueueWakeup });
  async function getAgentInvokability(
    agent: typeof agents.$inferSelect | null | undefined,
  ) {
    return evaluateAgentInvokabilityFromDb(db, agent);
  }

  const {
    triggerIssueMonitor,
    tickTimers,
    tickAgentTimers,
    nextAgentTimerAt,
    tickIssueMonitors,
    nextIssueMonitorAt,
    recoverActiveSessionGoals,
    recoverPendingSessionGoalActions,
  } = createHeartbeatScheduling(db, {
    issuesSvc,
    enqueueWakeup,
    getRun,
    getAgent,
    scheduleBoundedRetryForRun,
    getSchedulingSuppression,
    getWorktreeExecutionCutoff,
    toAgentOrgRow,
    groupAgentOrgRowsByCompany,
    parseHeartbeatPolicy,
    nextTimerHeartbeatAt,
    claimDueTimerHeartbeat,
  });

  const {
    resolveReusedGitWorkspaceAnchor,
    resolveWorkspaceForRun,
  } = createHeartbeatWorkspaceResolver(db);

  // Emits agent.task_run for a run write that just reached a terminal
  // status, unless the write only re-set a status the run already had (a
  // status-preserving patch, such as a livenessReason update on a run that
  // finished earlier). Only a genuine transition into a terminal status
  // emits. The emission runs in the background: it never blocks the
  // caller's remaining lifecycle work, because emitAgentTaskRun never
  // throws (it logs and swallows its own failures).
  function emitTerminalAgentTaskRun(
    updated: typeof heartbeatRuns.$inferSelect,
    previousStatus: string | null,
    failureReport?: RunFailureReportOptions,
  ) {
    if (!isHeartbeatRunTerminalStatus(updated.status)) return;
    if (previousStatus === updated.status) return;
    clearHeartbeatRunRuntimeStatus(updated.id);
    void emitAgentTaskRun(db, updated);
    void reportRunFailure(db, updated, failureReport);
  }

  async function reconcileStrandedAssignedIssues(opts?: Parameters<typeof recovery.reconcileStrandedAssignedIssues>[0]) {
    // One repair wake for a pending agent completion review whose only review turn was lost (the bounded form of #21044's pass).
    if (opts?.companyId && opts.issueId) await repairLostNativeReviews(db, { companyId: opts.companyId, issueId: opts.issueId,
      onDeferredDeadline: opts.onDeferredDeadline }).catch(err => logger.warn({ err, issueId: opts.issueId }, "Pending completion review repair failed; will retry"));
    return recovery.reconcileStrandedAssignedIssues({
      ...opts,
      issueCreatedAtGte: await getWorktreeExecutionCutoff(),
    });
  }

  async function sweepStaleIssueLocks(opts?: Parameters<typeof recovery.sweepStaleIssueLocks>[0]) {
    return recovery.sweepStaleIssueLocks(opts);
  }

  function issueIdFromRunContext(contextSnapshot: unknown) {
    const context = parseObject(contextSnapshot);
    return (
      readNonEmptyString(context.issueId) ?? readNonEmptyString(context.taskId)
    );
  }

  function issueIdFromWakePayload(payload: unknown) {
    const parsed = parseObject(payload);
    const nestedContext = parseObject(parsed[DEFERRED_WAKE_CONTEXT_KEY]);
    return (
      readNonEmptyString(parsed.issueId) ??
      readNonEmptyString(nestedContext.issueId) ??
      readNonEmptyString(nestedContext.taskId)
    );
  }

  async function scanSilentActiveRuns(opts?: {
    now?: Date;
    companyId?: string;
  }) {
    return recovery.scanSilentActiveRuns({
      ...opts,
      issueCreatedAtGte: await getWorktreeExecutionCutoff(),
    });
  }

  async function reconcileTaskWatchdogs(opts?: Parameters<typeof taskWatchdogs.reconcileTaskWatchdogs>[0]) {
    return taskWatchdogs.reconcileTaskWatchdogs({
      ...opts,
      issueCreatedAtGte: await getWorktreeExecutionCutoff(),
    });
  }

  async function buildRunOutputSilence(
    run: Pick<
      typeof heartbeatRuns.$inferSelect,
      | "id"
      | "companyId"
      | "status"
      | "lastOutputAt"
      | "lastOutputSeq"
      | "lastOutputStream"
      | "processStartedAt"
      | "startedAt"
      | "createdAt"
    >,
    now = new Date(),
  ) {
    return recovery.buildRunOutputSilence(run, now);
  }

  async function buildRunOutputSilences(
    runs: ReadonlyArray<Pick<
      typeof heartbeatRuns.$inferSelect,
      | "id"
      | "companyId"
      | "status"
      | "lastOutputAt"
      | "lastOutputSeq"
      | "lastOutputStream"
      | "processStartedAt"
      | "startedAt"
      | "createdAt"
    >>,
    now = new Date(),
    options?: Parameters<typeof recovery.buildRunOutputSilences>[2],
  ) {
    return recovery.buildRunOutputSilences(runs, now, options);
  }

  async function reconcileResolvedDependencyWakes(opts?: Parameters<typeof recovery.reconcileResolvedDependencyWakeBackstop>[0]) {
    return recovery.reconcileResolvedDependencyWakeBackstop(opts);
  }

  // Await every background heartbeat execution that is currently in flight. A
  // draining run can, in its finally block, promote and dispatch the next queued
  // run for the same agent — that follow-up execution is registered in the set
  // before the parent promise settles, so we loop until the set is empty rather
  // than snapshotting once. Callers use this to guarantee no run is still
  // writing rows/events (graceful shutdown, deterministic test teardown).
  //
  // Await in-flight wakeup promises first. A wakeup resolves only after it
  // registers its run execution, so a wake that is still before run registration
  // is invisible to activeRunExecutionPromises alone. Awaiting the wakeup promise
  // closes that window: once it settles, any run it dispatched is already in
  // activeRunExecutionPromises, and the second await drains that run. A wakeup or
  // a run can add more entries as it settles, so loop until both sets are empty.
  async function drainActiveRunExecutions() {
    for (const [runId, timer] of nativeSessionResumeDispatchTimers) {
      clearTimeout(timer);
      warnResumeDispatchExitOnce(runId, "cleared_by_drain");
    }
    nativeSessionResumeDispatchTimers.clear();
    const resumeDispatchDue = () => [...nativeSessionResumeDispatchTimers.values()]
      .some((timer) => (nativeSessionResumeDispatchDueAt.get(timer) ?? Infinity) <= Date.now());
    for (;;) {
      if (
        activeWakeupPromises.size > 0 ||
        activeNativeResumeDispatches.size > 0 ||
        activeRunExecutionPromises.size > 0
      ) {
        await Promise.allSettled([...activeWakeupPromises]);
        await Promise.allSettled([...activeNativeResumeDispatches]);
        await Promise.all([...activeRunExecutionPromises]);
        continue;
      }
      // Work that settled during the drain can arm an immediate resume
      // dispatch. It is pending work: let it fire, then drain what it starts.
      if (!resumeDispatchDue()) return;
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
    }
  }

  // Native ownership waits survive a temporary drain without adding a polling
  // loop. A process restart rediscovers the same deadlines from coordinator rows.
  function scheduleNativeSessionResumeDispatch(
    runId: string,
    nextAttemptAt: Date,
    mode?: "restart",
  ) {
    const pending = { rearm: () => scheduleNativeSessionResumeDispatch(runId, nextAttemptAt, mode) };
    nativeRecoveryDeadlines.set(runId, pending);
    const prior = nativeSessionResumeDispatchTimers.get(runId);
    if (prior) clearTimeout(prior);
    const delayMs = Math.max(0, nextAttemptAt.getTime() - Date.now());
    const timer = setTimeout(() => {
      if (nativeSessionResumeDispatchTimers.get(runId) !== timer) return;
      nativeSessionResumeDispatchTimers.delete(runId);
      const dispatchWork: Promise<void> = (async () => {
        if ((await getSchedulingSuppression()).suppressed) { warnResumeDispatchExitOnce(runId, "suppressed"); return; }
        if (nativeRecoveryDeadlines.get(runId) !== pending) { warnResumeDispatchExitOnce(runId, "deadline_replaced"); return; }
        if (options.runStartHandover ? options.runStartHandover.isYielding() : isYieldingRunStarts()) {
          scheduleNativeSessionResumeDispatch(runId, new Date(Date.now() + RUN_START_YIELD_RECHECK_MS), mode);
          return;
        }
        nativeRecoveryDeadlines.delete(runId);
        // A timer can fire just before its deadline. The claim must see the retry as due:
        // there is no second timer if it skips this run.
        const dueNow = new Date(Math.max(Date.now(), nextAttemptAt.getTime()));
        if (mode === "restart") {
          await recoverNativeRunsAfterRestart(dueNow, [runId]);
          return;
        }
        let deferred = false;
        const claims = await dispatchNativeSessionResumptions({
          db,
          runnerInstanceId:
            runtimeEnv.PAPERCLIP_INSTANCE_ID?.trim() || "paperclip-heartbeat",
          now: dueNow,
          runIds: [runId],
          onDeferred: () => { deferred = true; },
          dispatch: (claim) => {
            const execution = executeRun(claim.runId, {
              nativeLeaseOwner: claim.leaseOwner,
              nativeResumeClaim: { leaseOwner: claim.leaseOwner, attempt: claim.attempt },
            }).catch((error) => {
              logger.error(
                { err: error, runId: claim.runId },
                "scheduled native session resume failed",
              );
            }).finally(() => settleUnstartedNativeSessionResume(db, claim));
            activeRunExecutionPromises.add(execution);
            void execution.finally(() =>
              activeRunExecutionPromises.delete(execution),
            );
          },
        });
        // The claim refusing an ineligible run defers it and says why; a run it never saw says nothing there.
        if (!claims.length && !deferred) warnResumeDispatchExitOnce(runId, "not_a_candidate");
      })().catch((error) => {
        if (!nativeRecoveryDeadlines.has(runId) || nativeRecoveryDeadlines.get(runId) === pending) {
          scheduleNativeSessionResumeDispatch(runId, new Date(Date.now() + 30_000), mode);
        }
        logger.error(
          { err: error, runId },
          "failed to dispatch scheduled native session resume",
        );
      });
      activeNativeResumeDispatches.add(dispatchWork);
      void dispatchWork.finally(() => activeNativeResumeDispatches.delete(dispatchWork));
    }, delayMs);
    timer.unref?.();
    nativeSessionResumeDispatchDueAt.set(timer, Date.now() + delayMs);
    nativeSessionResumeDispatchTimers.set(runId, timer);
  }

  const runCompletion = createHeartbeatRunCompletion(db, {
    getRun,
    getAgent,
    resolveNormalizedUsageForSession,
    clearTaskSessions,
    upsertTaskSession,
    mergeRunStopMetadataForAgent,
    setRunStatusIfRunning,
    setWakeupStatus,
    appendRunEvent,
    classifyAndPersistRunLiveness,
    completeSkillTestRunForHeartbeatOutcome,
    refreshContinuationSummaryForRun,
    findRunIssueComment,
    findLatestCompletedFinalAgentMessage,
    parseMaxTurnContinuationPolicy,
    finalizeIssueCommentPolicy,
    handleIssueReviewPathDisposition,
    handleRunLivenessContinuation,
    handleSuccessfulRunHandoff,
    updateRuntimeState,
    scheduleBoundedRetryForRun,
    scheduleInteractionContinuationInfrastructureRetryIfEligible,
    timerClaimWasFirstHeartbeat,
    releaseIssueExecutionAndPromote,
    finalizeAgentStatus,
    enqueueWakeup,
    issuesSvc,
    recovery,
    getCurrentUserRedactionOptions,
    budgetHooks,
    runLogStore,
    traceStore,
    processRunCancellationSettlements,
    failedProcessRunCancellations,
    pluginWorkerManager,
  });

  async function executeRun(
    runId: string,
    runOptions: {
      nativeLeaseOwner?: string;
      nativeResumeClaim?: { leaseOwner: string; attempt: number };
      nativeRestartRecovery?: NativeRestartRecoveryClaim;
      portablePreparationLeaseId?: string;
      onNativeExecutionLeaseAcquired?: () => Promise<void>;
      claim?: typeof heartbeatRuns.$inferSelect;
    } = {},
  ) {
    // Fork: a run inherits nothing of what woke it. Inside a live run's own server call, every transaction of the new run
    // would lock the row of the calling run's lease until its commit, its preparation for as long as that takes.
    const execution = startInOwnScope(() => withRunExecutionTiming(runId, () => runInOwnStorageScope(async () => {
      activeRunEntryScopes.set(runId, (activeRunEntryScopes.get(runId) ?? 0) + 1);
      const attempt = () => runInRunAttemptScope(() => executeRunAttempt(runId, runOptions));
      const takenOver = Boolean(runOptions.nativeRestartRecovery || runOptions.nativeResumeClaim || runOptions.nativeLeaseOwner);
      try {
        // Fork: whether a message its earlier owner steered in is part of this run is settled first.
        const leftOpen = takenOver ? await settleAcceptanceLeftOpen(db, runId)
          .catch(error => { logger.warn({ ...errorForLog(error), runId }, "could not settle a steered message left unconfirmed"); return null; }) : null;
        await (takenOver ? prepareTakenOverRun(runId, leftOpen, attempt) : attempt());
      }
      finally {
        const remaining = (activeRunEntryScopes.get(runId) ?? 1) - 1;
        if (remaining) activeRunEntryScopes.set(runId, remaining);
        else activeRunEntryScopes.delete(runId);
      }
    })));
    return localDispatch ? execution.finally(localDispatch.settled) : execution;
  }

  const { deferRunForProviderLimit } = createProviderLimitWait(db, {
    accountUndecided: (agent, run) => accountOpenUntilPrepared(db, run, agent), // Fork.
    setRunStatusIfRunning,
    setWakeupStatus,
    appendRunEvent,
    scheduleBoundedRetryForRun,
    releaseIssueExecutionAndPromote,
    finalizeAgentStatus,
    // A task that names its own environment may run there as a low-trust
    // review; only workspace preparation decides that, so dispatch checks then.
    sshAuthentication: async (agent, run) => {
      const issueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
      const [task] = issueId ? await db.select({ settings: issues.executionWorkspaceSettings }).from(issues)
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))) : [];
      if (parseIssueExecutionWorkspaceSettings(task?.settings, { includeEnvironmentId: true })?.environmentId) return "undecided";
      return resolveSshAuthenticationBeforeRouting({
        agentDefaultEnvironmentId: agent.defaultEnvironmentId, lowTrustIssueEnvironmentId: null,
        environmentsSvc, instanceSettings,
      });
    },
    // A recorded, unfulfilled /swarm draws on the Antigravity CLI's own quota.
    providerQuotaScope: async (agent, run) => {
      const issueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
      return issueId ? antigravitySwarmQuotaScope(db, { companyId: run.companyId, issueId, runId: run.id, agent, context: run.contextSnapshot }) : null;
    },
  });

  /** Record the never-dispatched proof for a cancelled legacy run nobody can still be preparing. */
  async function settleUnstartedCancelledRun(run: typeof heartbeatRuns.$inferSelect,
    owner: { bootId: string } | "lease_expired") {
    const { settled } = await settleUnstartedCancelledLegacyRun(db, run, owner);
    const settledIssueId = settled?.issueId ?? settled?.contextSnapshot?.issueId;
    if (typeof settledIssueId === "string") {
      await resumePauseInterruptedWork(db, { companyId: settled!.companyId, issueIds: [settledIssueId],
        actor: { actorType: "system", actorId: "system" }, wakeup: enqueueWakeup,
      }).catch(error => logger.warn({ err: error, runId: run.id }, "Could not resume work after a released pause"));
    }
  }

  /** The claim's own executor proves nothing started: it never entered preparation. */
  async function settleCancelledBeforeExecutorStart(run: typeof heartbeatRuns.$inferSelect) {
    if (activeRunExecutions.has(run.id)) return;
    await settleUnstartedCancelledRun(run, { bootId: legacyControllerBootId });
  }

  async function executeRunAttempt(
    runId: string,
    runOptions: { nativeLeaseOwner?: string; nativeResumeClaim?: { leaseOwner: string; attempt: number }; nativeRestartRecovery?: NativeRestartRecoveryClaim; portablePreparationLeaseId?: string;
      onNativeExecutionLeaseAcquired?: () => Promise<void>; claim?: typeof heartbeatRuns.$inferSelect },
  ) {
    await options.beforeRunAttempt?.(runId);
    const attemptStartedAtMs = Date.now();
    const measurePreparation = createHeartbeatPreparationTiming(runId);
    let failedPreparation: { error: unknown; step: Parameters<typeof measurePreparation>[0] } | undefined;
    const timePreparation: typeof measurePreparation = async (step, work) => {
      try { return await measurePreparation(step, work); }
      catch (error) {
        // Keep the innermost measured step, and associate it with this exact
        // error so a handled failure cannot label an unrelated later failure.
        if (!failedPreparation || failedPreparation.error !== error) failedPreparation = { error, step };
        throw error;
      }
    };
    let attestedQuestionResponseAtMs: number | null = null;
    let legacyAdapterEntered = false;
    let legacyLocalAdapterEntered = false;
    let legacyPreparationFailedBeforeDispatch = false;
    let configurationSuperseded = false;
    let configurationSupersessionClaimLost = false;
    let configurationSupersessionClaimReleased = false;
    let persistUsageCaptureFailure: (() => Promise<void>) | undefined;
    const initialAttempt = await loadInitialRunAttempt({
      db,
      runId,
      attemptStartedAtMs,
      nativeLeaseOwner: Boolean(runOptions.nativeLeaseOwner),
      nativeRestartRecovery: Boolean(runOptions.nativeRestartRecovery),
      prefetchCache: claimedRunPrefetchCache,
      getSchedulingSuppression,
      releaseSuppressedRun: async (suppressedRunId) => {
        // With cross-process work another controller may hold the run by now. Release only the claim this
        // execution was given, by its exact identity, or, given none, a run this boot still owns.
        const shared = crossProcessWorkEnabled();
        try {
          if (shared && runOptions.claim) await releaseRunClaimedJustBeforeSuppression(suppressedRunId, runOptions.claim);
          else if (shared) await releaseRunClaimedJustBeforeSuppression(suppressedRunId, undefined, legacyControllerBootId);
          else await releaseRunClaimedJustBeforeSuppression(suppressedRunId);
        } catch (err) {
          logger.error(
            { err, runId: suppressedRunId },
            "failed to release run claimed just before task-drain suppression; the run row stays running, and the orphan reaper finalizes it and releases the issue lock on its next cycle",
          );
        }
      },
      getRun,
      timeInitialWave: (work) => timePreparation("agent_read", work),
    });
    if (initialAttempt.status !== "ready") return;
    let run = initialAttempt.run;
    if (run.status !== "queued" && run.status !== "running") {
      // A Stop or Pause can land after the queue committed this boot's claim and
      // before this executor first read the run. No teardown below will run, so
      // record the same never-dispatched proof that teardown records.
      // A failed write leaves the run to the lifecycle self-heal.
      if (run.status === "cancelled") await settleCancelledBeforeExecutorStart(run)
        .catch(error => logger.warn({ err: error, runId }, "Could not record the stop proof of a run cancelled before its executor started"));
      return;
    }

    if (run.status === "queued") {
      const claimed = await claimQueuedRun(run);
      if (!claimed) {
        // claimQueuedRun can also leave the run queued when dependencies are unresolved.
        return;
      }
      run = claimed;
    }

    const releaseInstructionCopy = createHeartbeatInstructionCopyRelease(run, instructionCopies, appendRunEvent);

    if (
      runOptions.nativeLeaseOwner &&
      run.runtimeMode === "native" &&
      runOptions.nativeRestartRecovery?.kind !== "reattach_existing_runner" &&
      runOptions.nativeRestartRecovery?.kind !== "reattach_remote_runner"
    ) {
      // A numeric PID or process-group ID is a liveness signal, never an
      // ownership capability: the OS may have recycled it after the service
      // restart. A still-active in-memory child handle is also insufficient to
      // authorize recovery to kill it. Any live or active-looking process
      // therefore blocks replacement recovery without receiving a signal.
      const tracked = runningProcesses.get(run.id);
      const trackedChildIsActive =
        !!tracked &&
        tracked.child.exitCode === null &&
        tracked.child.signalCode === null;
      const trackedPid = tracked?.child.pid ?? null;
      const trackedProcessGroupId = tracked?.processGroupId ?? null;
      const trackedPidAlive = trackedPid ? isProcessAlive(trackedPid) : false;
      const trackedProcessGroupAlive = trackedProcessGroupId
        ? isProcessGroupAlive(trackedProcessGroupId)
        : false;
      const persistedPidAlive =
        !!run.processPid && isProcessAlive(run.processPid);
      const persistedProcessGroupAlive =
        !!run.processGroupId && isProcessGroupAlive(run.processGroupId);
      if (
        trackedChildIsActive ||
        trackedPidAlive ||
        trackedProcessGroupAlive ||
        persistedPidAlive ||
        persistedProcessGroupAlive
      ) {
        await markNativeOwnershipUnverified(run, {
          reason: "live_process_identifier",
          processPidAlive: trackedPidAlive || persistedPidAlive,
          processGroupAlive:
            trackedProcessGroupAlive || persistedProcessGroupAlive,
        });
        throw new Error(NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE);
      }
      runningProcesses.delete(run.id);
      if (run.processPid || run.processGroupId || run.processStartedAt) {
        const cleared = await db.transaction(async tx => {
          const cleared = await tx
            .update(heartbeatRuns)
            .set({
              processPid: null,
              processGroupId: null,
              processStartedAt: null,
              updatedAt: new Date(),
            })
            .where(
              and(
                eq(heartbeatRuns.id, run.id),
                eq(heartbeatRuns.runtimeMode, "native"),
                run.processPid === null
                  ? isNull(heartbeatRuns.processPid)
                  : eq(heartbeatRuns.processPid, run.processPid),
                run.processGroupId === null
                  ? isNull(heartbeatRuns.processGroupId)
                  : eq(heartbeatRuns.processGroupId, run.processGroupId),
                run.processStartedAt === null
                  ? isNull(heartbeatRuns.processStartedAt)
                  : eq(heartbeatRuns.processStartedAt, run.processStartedAt),
              ),
            )
            .returning()
            .then((rows) => rows[0] ?? null);
          if (cleared) await recordNativeLocalProcessStopInTransaction(tx as unknown as Db, run);
          return cleared;
        });
        if (!cleared) {
          const current = await getRun(run.id);
          if (current) {
            await markNativeOwnershipUnverified(current, {
              reason: "live_process_identifier",
            });
          }
          throw new Error(NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE);
        }
        run = cleared;
      }
    }
    // A failed session close (this run's own, or a finished predecessor's) may
    // still hold this process's cleanup gate for the task. When its runner and
    // providers are proven stopped, retire it so admission is not refused.
    const cleanupGateIssueId = run.nativeIssueId ?? (typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null);
    if (cleanupGateIssueId) {
      const { retireStoppedSessionCleanupGates } = await import("./native-runtime/native-session-executor.js");
      await retireStoppedSessionCleanupGates(db, { companyId: run.companyId, issueId: cleanupGateIssueId,
        ...(run.runtimeMode === "native" ? { run } : {}) });
    }

    if (run.runtimeMode === "legacy" && run.controllerBootId &&
        run.controllerBootId !== legacyControllerBootId) return;
    activeRunExecutions.add(run.id);
    try {
      beginRunStartupStages({ id: run.id, companyId: run.companyId, agentId: run.agentId,
        issueId: run.issueId ?? (typeof run.contextSnapshot?.issueId === "string" ? run.contextSnapshot.issueId : null) });
    } catch (error) { logger.warn({ runId: run.id, error }, "Could not start run startup status"); }
    const executionControl = createAdapterExecutionControl();
    const unregisterPreparationAbort = registerPreparationAbortController(run.id, executionControl.controller);
    endStorageOutageWaitOn(executionControl.controller.signal);
    reportStorageOutageWaitsTo(createStorageWaitNotice({ run, appendRunEvent }));
    // This coarse scope also covers host finalization after the adapter returns.
    // Nested scopes refine the label without making any termination claim.
    executionControl.phases.enter("host_execution");
    const executionPhaseContext = { onExecutionPhase: executionControl.phases.enter };
    const controllerLease = watchLegacyControllerLease(db, run, executionControl.controller);
    let runScratch: HeartbeatRunScratch | null = null;
    let githubLauncherLocation:
      Parameters<typeof cleanupGitHubOperationLaunchers>[0] | null = null;
    let nativeSessionResumeScheduled = false;
    let restartClaimLapsed = false;
    // Set when a failed re-attach preparation handed this same run back to
    // restart recovery: the time its re-attach is dispatched again.
    let reattachPreparationHandBackAt: Date | null = null;
    // The executor detached for "the next controller" because its own lease
    // lapsed (for example after a stall), with no shutdown or hot-restart
    // handoff. The next controller is this process: recover the run here once
    // the executor has exited. A shutdown detach leaves it to the next server.
    let detachedWithoutHandoff = false;
    const shutdownHandedOff = watchShutdownHandoff(run.id);
    let nativeOwnershipHeld = false;
    let nativeStartupCleanupScheduled = false;
    let nativeStartupCleanupError: NativeStartupCleanupPendingError | undefined;
    const retirementRetry: { finish?: (cleanupSettled: boolean) => Promise<void> } = {};
    const requestStartupCleanup = async (error: NativeStartupCleanupPendingError) => {
      nativeStartupCleanupError = error;
      try {
        nativeStartupCleanupScheduled = await requestNativeStartupCleanup(db, { companyId: run.companyId, agentId: run.agentId, runId: run.id,
          contextId: error.contextId, deadlineAtMs: error.deadlineAtMs, leaseOwner: error.leaseOwner,
          leaseId: error.leaseId, requiresPreparationStop: error.requiresPreparationStop });
      } catch (writeError) {
        scheduleNativeSessionResumeDispatch(run.id, new Date(Date.now() + 30_000), "restart");
        throw writeError;
      }
    };
    let instructionWorkingCopy: ReturnType<typeof createHeartbeatInstructionWorkingCopy> | null = null;
    let nativeDispatchStarted = false;
    // Set once the dispatch gate enters the adapter or native executor. Unlike
    // nativeDispatchStarted it also covers a gate that fails after entering.
    let dispatchGateEntered = false;
    const nativeDispatchMayHaveStarted = () => nativeDispatchStarted || dispatchGateEntered || nativeOwnershipHeld
      || Boolean(runOptions.nativeRestartRecovery || runOptions.nativeLeaseOwner);
    const stillPreparing = () => !legacyAdapterEntered && !nativeDispatchStarted && !dispatchGateEntered;
    // A person's Stop records its request first and ends the run a moment later. When preparation fails in between,
    // the failure is not written (yieldToRecordedUserStop) and the Stop is settled here. A failure in its place would
    // lose the Stop, and recovery would continue the work the person stopped.
    const settleRecordedUserStop = async () => {
      // The plain read drops the Stop's record on SQL_ASCII and when the saved result is oversized.
      const stopped = stillPreparing() ? await getRun(run.id, { includeExecutionEvidence: true }).catch(() => null) : null;
      if (stopped?.status !== "running" || !hasRecordedUserStopRequest(stopped)) return;
      const request = recordedStopRequest(stopped);
      await cancelRunInternal(run.id, request?.reason ?? "Cancelled by a user", { ...request,
        nativeStopRecovery: { exitedBeforeDispatch: !nativeDispatchMayHaveStarted() },
        resultJson: { ...request?.resultJson, cancelledByActorType: "user", cancelledByUserId: stopped.resultJson?.cancelledByUserId },
      }).catch(error => logger.warn({ err: error, runId: run.id },
        "a Stop recorded during a failed preparation is left to its own request and recovery"));
    };
    const preparationHandedOff = () => shutdownHandedOff() && !legacyAdapterEntered && !nativeDispatchStarted;
    const leaveToNextController = async (error: unknown) => {
      if (!preparationHandedOff()) return false;
      nativeSessionResumeScheduled = true;
      const reason = error instanceof Error ? error.message : String(error);
      const errorCode = /^[a-z][a-z0-9_]{0,80}$/.test(reason) ? reason : null;
      logger.info({ runId: run.id, err: reason }, "run preparation stopped after a graceful shutdown handed the run to the next controller");
      await appendRunEvent(run, {
        eventType: "lifecycle",
        stream: "system",
        level: "info",
        message: "Run preparation stopped; a graceful shutdown handed the run to the next controller",
        payload: { disposition: "left_to_next_controller", errorCode, processPid: process.pid },
      }).catch(() => undefined);
      return true;
    };
    // Fork: the inner catch below hands back what fails after the run's log is open; this is for everything before it.
    const leaveToReattach = async (error: unknown) => {
      if (legacyAdapterEntered || nativeDispatchStarted || dispatchGateEntered) return false;
      reattachPreparationHandBackAt = await handBackEarlyFailedReattach(db, run, runOptions.nativeRestartRecovery, error,
        failedPreparation?.error === error ? failedPreparation?.step : undefined);
      return nativeSessionResumeScheduled = reattachPreparationHandBackAt !== null;
    };
    let nativeWorkspaceFinalizeScheduled = false;
    let taskSessionPublication: NativeTaskSessionPublicationContext | undefined;
    let nativeWorkspaceSync: Awaited<
      ReturnType<typeof prepareNativeWorkspaceSync>
    > = null;
    let requiredWorkspaceRestoreEvidence: Record<string, unknown> | null = null;
    let providerResourceDispositionForRun:
      ProviderResourceDisposition | undefined;
    const preserveNativeWorkspaceOnFailure = async (preparationFailure?: { error: unknown }) => {
      const failureRun = await getRun(run.id);
      if (failureRun?.runtimeMode === "native"
        && (parseObject(failureRun.runnerProfileJson?.nativeWorkspaceSync).state === "prepared"
          || parseObject(failureRun.runnerProfileJson?.remoteWorkspace).state === "prepared")) {
        if (!nativeRunHasNoWorkspaceAccess(failureRun)) providerResourceDispositionForRun = "stop_and_retain";
        // Workspace preservation ends an owned retry. Give an unstarted session its bounded
        // preparation retry first; checkpoint resumes still use the original failure path.
        if (preparationFailure && runOptions.nativeResumeClaim && !runOptions.nativeRestartRecovery
          && !legacyAdapterEntered && !nativeDispatchStarted && !dispatchGateEntered) {
          const outcome = await handBackFailedResumeClaim(preparationFailure.error, runOptions.nativeResumeClaim);
          // Fork: a Stop ended the run meanwhile. Then there is nothing to hand back, and no other owner to leave it to.
          if (outcome === "handed_back" || (outcome === "not_owned" && (await getRun(run.id))?.status !== "cancelled")) {
            nativeOwnershipHeld = true;
            return false;
          }
        }
        try {
          await preserveNativeFailedWorkspace(db, failureRun, {
            allowPreterminal: true,
            restartRecovery: runOptions.nativeRestartRecovery,
            resumeClaim: runOptions.nativeResumeClaim,
          });
        } catch (recoveryError) {
          const busy = recoveryError instanceof NativeWorkspaceFinalizationBusyError;
          if (busy || runOptions.nativeResumeClaim) nativeOwnershipHeld = true;
          if (!busy) logger.error({ err: recoveryError, runId: run.id }, "failed to record retained native workspace recovery");
          // The durable preservation work records the save once its owner or the contention is gone.
          await db.transaction(tx => notifyCancelledWorkspacePreservation(tx, { companyId: failureRun.companyId, runId: failureRun.id }))
            .catch(() => logger.warn({ runId: run.id }, "could not hand the failed run's workspace save to the durable preservation work"));
        }
      }
      return !nativeOwnershipHeld;
    };
    let resumeHandedBack = false, awaitingPredecessorRetirement = false;
    // Fork: this start's own table of masked texts. It ends when the runtime is selected, or with the attempt.
    const startExcerpts: ProviderExcerpts = new WeakMap();
    const handBackFailedResumeClaim = async (failureError: unknown, claim: { leaseOwner: string; attempt: number }) => {
      const failure = describeReattachPreparationFailure(failureError,
        failedPreparation && failedPreparation.error === failureError ? failedPreparation.step : undefined);
      // The attempt may still hold its warm predecessor's agent directory, released (and the predecessor retired)
      // only in this attempt's cleanup: the retry is due once that is confirmed, and at the latest past its bound.
      awaitingPredecessorRetirement = Boolean(instructionWorkingCopy?.nativeInstructionReservation);
      const nextAttemptAt = new Date(Date.now()
        + (awaitingPredecessorRetirement ? RESUME_PREPARATION_RETIREMENT_BOUND_MS : RESUME_PREPARATION_RETRY_MS));
      const handBack = await handBackFailedResumePreparation({ db, companyId: run.companyId, runId: run.id,
        ...claim, failure, nextAttemptAt }).catch(handBackError => {
        logger.warn({ err: handBackError, runId: run.id }, "a failed same-run retry could not be handed back");
        return null;
      });
      if (handBack?.outcome === "preserve_workspace") return handBack.outcome;
      if (handBack?.outcome === "handed_back") {
        nativeSessionResumeScheduled = true;
        // Due when the hand-back made it due: never past the bound of an owner wait the retry carries.
        const dueAt = handBack.nextAttemptAt;
        logger.warn({ runId: run.id, handBack: handBack.count, maxHandBacks: RESUME_PREPARATION_MAX_HAND_BACKS, ...failure,
          nextAttemptAt: dueAt.toISOString() }, "preparation failed on a same-run retry before provider work; the same run is retried");
        try {
          publishLiveEvent({ companyId: run.companyId, type: "heartbeat.run.event",
            payload: { runId: run.id, agentId: run.agentId, issueId: readNonEmptyString(parseObject(run.contextSnapshot).issueId),
              seq: handBack.event.seq, eventType: handBack.event.eventType,
              stream: handBack.event.stream, level: handBack.event.level, color: handBack.event.color,
              message: handBack.event.message, payload: handBack.event.payload, transcriptBody: false,
              currentToolName: null, lastAssistantSnippet: null, lastEventAt: handBack.event.createdAt.toISOString() } });
        } catch { /* Notification remains best-effort; the run event is already durable. */ }
        resumeHandedBack = true;
        if (!awaitingPredecessorRetirement) scheduleNativeSessionResumeDispatch(run.id, dueAt);
        return "handed_back";
      }
      if (handBack?.outcome === "released") {
        logger.warn({ runId: run.id, reason: handBack.reason, handBacks: handBack.count, ...failure },
          "a failed same-run retry released its own lease; the run fails the ordinary way");
        // The hold that stopped the workspace from being preserved was this attempt's own lease.
        nativeOwnershipHeld = false;
        return "released";
      }
      return "not_owned";
    };
    let nativeLifecycleTelemetryForRun:
      | {
          provider: string;
          harness: string;
          lifecycleMode: "per_turn" | "warm";
          sandboxResource:
            "keep_running" | "stop_and_reuse" | "destroy_after_turn";
        }
      | undefined;
    let pluginWorkerWait: { pending: Promise<boolean> } | null = null;
    let managedAiRuntime: Awaited<ReturnType<typeof prepareManagedAiRuntime>> | undefined;
    let cloudTrialRuntimeCleanup: (() => Promise<void>) | undefined;
    let earlyWarmFingerprintPrefetch: WarmTurnEarlyFingerprintPrefetch | null = null;
    let providerTraceCapture: Awaited<
      ReturnType<typeof traceStore.prepare>
    > | null = null;
    let providerTraceFinalized = false;
    let readFailureReportSecrets: () => string[] = () => [];
    let identityRedactor = createAgentIdentityRedactor();

    try {
      const dispatchIssueId = readNonEmptyString(parseObject(run.contextSnapshot).issueId);
      const resumingAdmittedConversationTurn = !!runOptions.nativeLeaseOwner
        && typeof run.contextSnapshot?.conversationSessionGeneration === "number";
      const [loadedAgent, conversationIdentity] = await Promise.all([
        initialAttempt.prefetchedAgent
          ? Promise.resolve(initialAttempt.prefetchedAgent)
          : timePreparation("agent_read", () => getAgent(run.agentId)),
        initialAttempt.conversationIdentity !== undefined
          ? Promise.resolve(initialAttempt.conversationIdentity)
          : dispatchIssueId && !resumingAdmittedConversationTurn
            ? readIssueConversationIdentity(db, run.companyId, dispatchIssueId)
            : Promise.resolve(null),
      ]);
      if (!loadedAgent) {
        await setRunStatus(runId, "failed", {
          error: "Agent not found",
          errorCode: "agent_not_found",
          finishedAt: new Date(),
        });
        await setWakeupStatus(run.wakeupRequestId, "failed", {
          finishedAt: new Date(),
          error: "Agent not found",
        });
        const failedRun = await getRun(runId);
        if (failedRun) await releaseIssueExecutionAndPromote(failedRun);
        return;
      }
      let agent = loadedAgent;

      // The claimed adapter identity is immutable recovery evidence. Do not
      // execute a newly selected adapter under a previous adapter's claim.
      const selectedAdapter = claimedAdapterType(run);
      // A direct adapter never enters native selection. Reject a changed provider
      // before either path can prepare work or publish a different session.
      if (dispatchIssueId && (run.contextSnapshot?.requireSameSession === true || run.contextSnapshot?.preTurnRetrySession != null)
        && run.runtimeMode !== "native" &&
        (agent.adapterType !== "paperclip_runner" || (run.contextSnapshot.requireSameSession === true && agent.adapterConfig?.provider !== "pi_rpc") ||
          (selectedAdapter && selectedAdapter !== agent.adapterType) || run.runtimeModeResolvedAt)) {
        throw new StaleExecutionContinuationError("continuation_provider_changed");
      }
      if (selectedAdapter && selectedAdapter !== agent.adapterType) {
        throw new Error("Agent adapter changed during startup; start a new turn with the updated agent.");
      }

      if (await deferRunForProviderLimit(run, agent, {
        resumingAdmittedRun: !!runOptions.nativeLeaseOwner,
        conversation: isConversation(conversationIdentity),
      })) return;
      if (needsChatCompletionPreparation(run)) {
        run = await timePreparation("chat_completion", () => prepareChatCompletionTurn(db, run, runOptions.nativeRestartRecovery));
      }
      if (chatCompletionAlreadyReported(run)) {
        // An earlier reply in this conversation already reported each completion.
        await setRunStatus(run.id, "succeeded", { finishedAt: new Date(), resultJson: { chatCompletionAlreadyReported: true }, issueCommentStatus: "not_applicable" });
        await setWakeupStatus(run.wakeupRequestId, "completed", { finishedAt: new Date() });
        await releaseIssueExecutionAndPromote((await getRun(run.id))!, { suppressImmediateRecovery: true });
        await finalizeAgentStatus(agent.id, "succeeded");
        return;
      }
      // Fork: not in a task where a message waits because its start failed: the preparation opens this turn with it.
      const skipNonConversationPrepare = conversationIdentity !== null && !isConversation(conversationIdentity) && !conversationIdentity.inputWaits;
      const preparedConversation = skipNonConversationPrepare
        ? { context: { ...(run.contextSnapshot ?? {}) }, reset: false, conversation: false }
        : await timePreparation("conversation", () => prepareConversationTurn(db, run));
      run = { ...run, contextSnapshot: preparedConversation.context };
      if (preparedConversation.reset) {
        const contextSnapshot = { ...preparedConversation.context, conversationReset: true };
        await setRunStatus(run.id, "succeeded", { finishedAt: new Date(), contextSnapshot, resultJson: { conversationReset: true }, issueCommentStatus: "not_applicable" });
        await setWakeupStatus(run.wakeupRequestId, "completed", { finishedAt: new Date() });
        const resetRun = (await getRun(run.id))!;
        await settleConversationTurn(db, resetRun);
        await appendRunEvent(resetRun, { eventType: "lifecycle", stream: "system", level: "info", message: "New conversation session" });
        await releaseIssueExecutionAndPromote(resetRun, { suppressImmediateRecovery: true });
        await finalizeAgentStatus(agent.id, "succeeded");
        return;
      }
      const context = parseObject(run.contextSnapshot);
      const hasChatFailedRunRetryKey = Object.hasOwn(context, "chatFailedRunRetry");
      const providerTraceRequested =
        parseObject(context.debug).providerTrace === "raw";
      const taskKey = deriveTaskKeyWithHeartbeatFallback(context, null);
      const sessionCodec = getAdapterSessionCodec(agent.adapterType);
      const issueId = readNonEmptyString(context.issueId);
      const runWorkspaceAndContextWave = () =>
        settleWorkspaceAndContextWave({
          loadWorkspaceSelection: () =>
            timePreparation("workspace_selection", async () => {
              const { readiness, selectionChanged } = await runTaskWorkspaceSelectionAtAdmission({
                db,
                companyId: agent.companyId,
                issueId,
                processLossRetryCount: run.processLossRetryCount,
                canApplyWorkspaceSelection: Boolean(
                  issueId &&
                  canApplyTaskWorkspaceSelectionAtAdmission({
                    admittedInput: parseObject(run.runnerProfileJson).nativeExecutionInput,
                    restarting: Boolean(runOptions.nativeRestartRecovery),
                    hasLeaseOwner: Boolean(runOptions.nativeLeaseOwner),
                    nativeReview: Boolean(readNativeReviewAssignmentContext(context)),
                  }),
                ),
                readReadiness: () => readFreshWorkspaceReadiness(db, run),
                applyPendingSelection: () =>
                  executionWorkspacesSvc.applyPendingTaskWorkspaceSelection({
                    companyId: agent.companyId,
                    issueId: issueId!,
                    runId: run.id,
                    actor: { type: "agent", agentId: agent.id, companyId: agent.companyId, source: "agent_key", linkThreadId: issueId! },
                  }),
                releaseAncestorBinding: () =>
                  executionWorkspacesSvc.releaseAncestorWorkspaceBindingAtAdmission({
                    companyId: agent.companyId,
                    issueId: issueId!,
                    runId: run.id,
                  }),
                reconcileStaleProjectWorkspace: () =>
                  executionWorkspacesSvc.reconcileStaleProjectWorkspaceAtAdmission({
                    companyId: agent.companyId,
                    issueId: issueId!,
                    runId: run.id,
                  }),
              });
              if (selectionChanged) {
                delete context.resumeSessionParams;
                delete context.resumeSessionDisplayId;
                context.workspaceSelectionChanged = true;
              }
              return readiness;
            }),
          loadIssueContext: () =>
            issueId
              ? timePreparation("issue_context", () => getIssueExecutionContext(agent.companyId, issueId))
              : Promise.resolve(null),
          loadDependencyReadiness: () =>
            issueId
              ? timePreparation("dependency_readiness", () => issuesSvc
                  .listDependencyReadiness(agent.companyId, [issueId])
                  .then((rows) => rows.get(issueId) ?? null))
              : Promise.resolve(null),
          loadExperimentalSettings: () =>
            timePreparation("instance_settings", () => instanceSettings.getExperimental()),
          loadTaskSession: () =>
            taskKey
              ? getTaskSession(agent.companyId, agent.id, agent.adapterType, taskKey)
              : Promise.resolve(null),
          shouldRefetchIssueContext: () => Boolean(issueId && context.workspaceSelectionChanged === true),
        });
      const canOverlapRuntimeAndWorkspaceWave =
        !hasChatFailedRunRetryKey &&
        initialAttempt.wakeupActionIsFailedRunRetry === false &&
        !providerTraceRequested;
      let runtime: Awaited<ReturnType<typeof ensureRuntimeState>>;
      let wakeupActionIsFailedRunRetry: boolean;
      let prefetchedWorkspaceWave: Awaited<ReturnType<typeof runWorkspaceAndContextWave>> | undefined;
      if (canOverlapRuntimeAndWorkspaceWave) {
        delete context[PAPERCLIP_EXTERNAL_CHAT_EXECUTION_BOUND_KEY];
        delete context[EXTERNAL_CHAT_QUESTION_RESPONSE_KEY];
        const [runtimeResult, workspaceWaveResult] = await Promise.allSettled([
          (async () => {
            const loadedRuntime = await timePreparation("runtime_state", () => ensureRuntimeState(agent));
            if (loadedRuntime.sessionId && await runContentDeleted(db, agent.companyId, loadedRuntime.lastRunId)) {
              loadedRuntime.sessionId = null;
            }
            return loadedRuntime;
          })(),
          runWorkspaceAndContextWave(),
        ]);
        if (runtimeResult.status === "rejected") throw runtimeResult.reason;
        if (workspaceWaveResult.status === "rejected") throw workspaceWaveResult.reason;
        runtime = runtimeResult.value;
        wakeupActionIsFailedRunRetry = false;
        prefetchedWorkspaceWave = workspaceWaveResult.value;
      } else {
        const [loadedRuntime, loadedWakeupActionIsFailedRunRetry] = await Promise.all([
          timePreparation("runtime_state", () => ensureRuntimeState(agent)),
          initialAttempt.wakeupActionIsFailedRunRetry !== undefined && !hasChatFailedRunRetryKey
            ? Promise.resolve(initialAttempt.wakeupActionIsFailedRunRetry)
            : !hasChatFailedRunRetryKey
              ? readWakeupActionIsFailedRunRetry(db, run.wakeupRequestId)
              : Promise.resolve(false),
        ]);
        runtime = loadedRuntime;
        wakeupActionIsFailedRunRetry = loadedWakeupActionIsFailedRunRetry;
        if (runtime.sessionId && await runContentDeleted(db, agent.companyId, runtime.lastRunId)) runtime.sessionId = null;
      }
      const needsFailedChatRetryAuthorization =
        hasChatFailedRunRetryKey || wakeupActionIsFailedRunRetry;
      // Workspace recovery can restart the failed run's sandbox to save its
      // files while this replay prepares. Wait for that stop to settle; the
      // retry authority still decides each attempt.
      const authorizeFailedChatRetryExecution = (stage?: "dispatching") => {
        if (!needsFailedChatRetryAuthorization) {
          if (stage === "dispatching") {
            return (async () => {
              executionControl.controller.signal.throwIfAborted();
              await controllerLease.assertOwned(stage);
              return false;
            })();
          }
          return Promise.resolve(false);
        }
        return awaitFailedChatRetrySourceStop(db, {
          companyId: run.companyId,
          sourceRunId: hasChatFailedRunRetryKey ? readNonEmptyString(context.retryOfRunId) : null,
          signal: executionControl.controller.signal,
          onWait: () => appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info",
            message: "Waiting for the failed run's sandbox to stop before repeating the chat request" }),
        }, () => retryChatControlAdmission(async () => {
          executionControl.controller.signal.throwIfAborted();
          await controllerLease.assertOwned(stage);
          return db.transaction((tx) =>
            authorizeFailedChatRunRetryWake(db, tx as unknown as Db, {
              phase: "execution",
              wakeupRequestId: run.wakeupRequestId,
              companyId: run.companyId,
              agentId: run.agentId,
              issueId: readNonEmptyString(context.issueId),
              runId: run.id,
              contextSnapshot: context,
            }));
        }));
      };
      const isFailedChatRunRetry = await timePreparation("chat_retry_admission", () =>
        authorizeFailedChatRetryExecution(),
      );
      // Never adopt a chat-execution attestation supplied in a wake payload.
      // Reviewed chat turns rebuild it from the current durable owner below.
      delete context[PAPERCLIP_EXTERNAL_CHAT_EXECUTION_BOUND_KEY];
      delete context[EXTERNAL_CHAT_QUESTION_RESPONSE_KEY];
      if (providerTraceRequested) {
        if (context.providerTraceRequestSource === "agent_debug_setting") {
          try {
            await logActivity(db, {
              companyId: run.companyId,
              actorType: "system",
              actorId: "system",
              agentId: run.agentId,
              runId: run.id,
              action: "provider_trace.capture_requested",
              entityType: "heartbeat_run",
              entityId: run.id,
              details: {
                mode: "raw",
                source: "agent_debug_setting",
                retentionHours: 24,
                maxBytes: 64 * 1024 * 1024,
              },
            });
          } catch (error) {
            logger.warn(
              { error, runId: run.id },
              "provider trace capture audit could not be recorded",
            );
          }
        }
        try {
          providerTraceCapture = await traceStore.prepare({
            assertWriterAuthority: createRunLogWriterAuthority(db, run, runOptions.nativeLeaseOwner),
            runId: run.id,
            companyId: run.companyId,
            provider:
              readNonEmptyString(parseObject(agent.adapterConfig).provider) ??
              agent.adapterType,
            requestedBy:
              readNonEmptyString(context.providerTraceRequestedBy) ??
              "local-admin",
          });
        } catch (error) {
          logger.warn(
            { error, runId: run.id },
            "provider trace sidecar could not be prepared",
          );
        }
      }
      let { freshWorkspace, issueContext, issueDependencyReadiness, experimentalInstanceSettings, taskSession } =
        prefetchedWorkspaceWave ?? await runWorkspaceAndContextWave();
      // A verified human answer on a task with open blockers is a bounded turn
      // without checkout. A blocked task keeps that turn even if its last
      // blocker finished during preparation. An active task (for example one
      // waiting in review) checks out normally once its blockers are resolved;
      // while they are open, checkout would refuse the answer with a 422.
      const dependencyResponse = issueId && (issueContext?.status === "blocked"
          || issueDependencyReadiness?.isDependencyReady === false)
        && context.dependencyBlockedInteraction === true
        && await isVerifiedDependencyInteractionResponse(db, { companyId: agent.companyId,
          issueId, agentId: agent.id, context });
      const automaticCrash = automaticCrashResume(context);
      const saved = savedDecision(run);
      const dependency = saved?.kind === "dependency" ? saved : null;
      // Fork: a recorded release requires checkout against its original decision.
      const savedCheckout = saved && (dependency || saved.kind === "recorded" || (!dependencyResponse && saved.kind === "answer") ||
        (saved.kind === "comment" && issueContext && shouldAutoCheckoutIssueForWake({ contextSnapshot: context,
          issueStatus: issueContext.status, issueAssigneeAgentId: issueContext.assigneeAgentId,
          issueExecutionState: issueContext.executionState, isDependencyReady: issueDependencyReadiness?.isDependencyReady ?? true,
          agentId: agent.id })));
      const removal = issueId ? await removalForRun(db, run) : null;
      // Fork: the run of a person's words takes the task from where it stands, as their message's run does. A closed task stays closed.
      const personsRun = !saved && !automaticCrash && !removal && isResolvedInteractionContinuationWakeContext(context);
      const lookForPerson = async () => issueId && personsRun ? await startsLikeMessage(db, { companyId: agent.companyId, issueId, context }) : null;
      let taken = await lookForPerson();
      const besideClosedTask = taken !== null && ["done", "cancelled"].includes(taken.status);
      if (
        !besideClosedTask &&
        issueId &&
        issueContext &&
        // Fork: a resumed answer on a blocked task takes no checkout, as the start before it, also when the other task is done by now.
        (savedCheckout || removal || (!dependencyResponse && (automaticCrash && !answersBlockedTask(context) || isResolvedInteractionContinuationWakeContext(context))))
      ) {
        let checkedOutIssue: Awaited<ReturnType<typeof issuesSvc.checkout>> | null = null;
        let answeredBlock = null as number | null; // Fork: the version of the block that a person's answer lifts
        try {
          // Claim the issue under the same active-status predicate used by the
          // queued-run staleness gate. This is the final atomic guard before
          // dispatch: an operator parking the issue after claim but before this
          // checkout must not be overwritten by the continuation. A todo task
          // that has never started has nothing parked, so it may start here.
          const issueStatus = issueContext.status;
          checkedOutIssue = await timePreparation("issue_checkout", async () => {
            if (saved && savedCheckout) {
              if (saved.kind === "answer" && saved.status === "blocked") answeredBlock = saved.statusVersion;
              return issuesSvc.checkout(issueId, agent.id, [saved.status], run.id,
                { companyId: agent.companyId, continuationState: saved, savedRun: run });
            }
            if (automaticCrash) {
              if (removal || typeof context.crashStatusVersion !== "number" ||
                  !(context.crashStatusDecisionId === null || typeof context.crashStatusDecisionId === "string"))
                throw new StaleExecutionContinuationError("continuation_task_ownership_changed");
              return issuesSvc.checkout(issueId, agent.id, ["in_progress"], run.id, { companyId: agent.companyId,
                continuationState: { statusVersion: context.crashStatusVersion, lastStatusDecisionId: context.crashStatusDecisionId } });
            }
            if (removal) {
              const status = removal.payload?.removalCheckedOut === true ? "in_progress" : "todo";
              return issuesSvc.checkout(issueId, agent.id, [status], run.id, { removal, companyId: agent.companyId });
            }
            const startsUnstartedTask = issueStatus === "todo" &&
              await isUnstartedTaskQuestionAnswer(db, { companyId: agent.companyId, issueId, interactionId: context.interactionId });
            const blockedState = issueStatus === "blocked"
              ? await agentBlockingQuestionState(db, { companyId: agent.companyId, issueId, agentId: agent.id, context })
              : null;
            answeredBlock = blockedState?.statusVersion ?? null;
            const start = () => issuesSvc.checkout(
              issueId,
              agent.id,
              [...resolvedInteractionCheckoutExpectedStatuses(), ...(startsUnstartedTask ? ["todo"] : []),
                ...(blockedState ? ["blocked"] : []), ...(taken ? [taken.status] : [])],
              run.id,
              blockedState
                ? { blockedState, companyId: agent.companyId, includeLabels: false }
                : { companyId: agent.companyId, includeLabels: false, ...(taken ? { statusVersion: taken.statusVersion } : {}) },
            );
            // The state can move between the look and the start without anybody parking the task. Then it looks again: a person's words must not fall with it.
            // What was closed since the first look stays closed.
            for (let look = 1; personsRun && look < 4; look++) {
              try { return await start(); } catch (error) { if (!isCheckoutConflictError(error)) throw error; }
              taken = await lookForPerson();
              if (taken && ["done", "cancelled"].includes(taken.status)) taken = null;
            }
            return start();
          });
          context[PAPERCLIP_HARNESS_CHECKOUT_KEY] = true;
          if (answeredBlock !== null) await endAnsweredCrashHandoff(db, { companyId: agent.companyId, issueId, statusVersion: answeredBlock });
        } catch (error) {
          if (!isCheckoutConflictError(error)) throw error;
          const staleness = await runDispatch.cancelStaleQueuedRun({
            runId: run.id,
            companyId: run.companyId,
            expectedStatus: "running",
          });
          if (staleness.outcome === "cancelled") {
            applyRunDispatchPostCommitEffects(staleness.postCommitEffects);
            return;
          }
          throw error;
        }
        issueContext = checkedOutIssue
          ? mergeCheckedOutIssueIntoExecutionContext(issueContext, checkedOutIssue)
          : await timePreparation("issue_context", () => getIssueExecutionContext(agent.companyId, issueId));
      }
      const providerApiPlacement = resolveProviderApiPlacement({ run, agent });
      const externalProvider = heartbeatExternalProvider({ run, agent }) ?? providerApiPlacement?.provider;
      const contextProjectId = readNonEmptyString(context.projectId);
      const loadProjectContext = async (projectId: string | null | undefined) => projectId
        ? await timePreparation("project_context", () => db
            .select({
              id: projects.id,
              executionWorkspacePolicy: projects.executionWorkspacePolicy,
              hasWorkspace: exists(
                db.select({ id: projectWorkspaces.id })
                  .from(projectWorkspaces)
                  .where(and(
                    eq(projectWorkspaces.projectId, projects.id),
                    eq(projectWorkspaces.companyId, agent.companyId),
                    sql`(nullif(btrim(${projectWorkspaces.cwd}), '') is not null
                      or nullif(btrim(${projectWorkspaces.repoUrl}), '') is not null)`,
                  )),
              ).mapWith(Boolean),
              hasGitSource: exists(db.select({ id: projectWorkspaces.id }).from(projectWorkspaces)
                .where(and(eq(projectWorkspaces.projectId, projects.id), eq(projectWorkspaces.companyId, agent.companyId),
                  sql`nullif(btrim(${projectWorkspaces.repoUrl}), '') is not null`))).mapWith(Boolean),
              env: projects.env,
              updatedAt: projects.updatedAt,
            })
            .from(projects)
            .where(
              and(
                eq(projects.id, projectId),
                eq(projects.companyId, agent.companyId),
              ),
            )
            .then((rows) => rows[0] ?? null))
        : null;
      const savedRouterInput = parseObject(parseObject(run.runnerProfileJson).nativeExecutionInput);
      const routerHasPersistedInput = Object.keys(savedRouterInput).length > 0;
      const readPostCheckoutWorkspaceScope = (scope: {
        taskProjectId: string | null;
        executionWorkspaceId: string | null | undefined;
        projectWorkspaceId: string | null | undefined;
      }) =>
        loadPostCheckoutWorkspaceReads({
          db,
          companyId: agent.companyId,
          issueId,
          externalProvider,
          scope,
          timeWorkspaceContext: (work) => timePreparation("workspace_context", work),
          getStoredExecutionWorkspace: (companyId, id) => executionWorkspacesSvc.getStoredById(companyId, id),
          loadProjectContext,
        });
      let checkoutOverlappedPrefetch: ReturnType<typeof startReadOnlyPostCheckoutPrefetch<
        Awaited<ReturnType<typeof getRoutineEnvForExecutionIssueWithFence>>,
        Awaited<ReturnType<typeof readPostCheckoutWorkspaceScope>>,
        Awaited<ReturnType<typeof resolveSshAuthenticationBeforeRouting>>
      >> | null = null;
      // Overlap read-only warm-turn fingerprint validation + local skill-bundle
      // stat checks with `issue_checkout` -> `run_identity` -> `task_context`.
      // Zero DB work when no fresh candidate exists or when the effective
      // environment is inherited (not yet known before `selectHeartbeatEnvironment`);
      // consumers verify exact key/environment match and fall back fail-closed.
      if (issueId && issueContext && issueContext.workMode !== "skill_test") {
        const earlyTaskEnvId =
          parseIssueExecutionWorkspaceSettings(issueContext.executionWorkspaceSettings, {
            includeEnvironmentId: true,
          })?.environmentId ?? null;
        const earlySelectedEnvironmentId = earlyTaskEnvId ?? agent.defaultEnvironmentId ?? null;
        if (earlySelectedEnvironmentId !== null) {
          const earlyDerivedCommentId = deriveCommentId(context);
          const earlyWakeCommentIds = [
            ...new Set([
              ...extractWakeCommentIds(context),
              ...(earlyDerivedCommentId ? [earlyDerivedCommentId] : []),
            ]),
          ];
          earlyWarmFingerprintPrefetch = defaultWarmTurnPrepareCache.startEarlyFingerprintPrefetch(db, {
            key: { companyId: agent.companyId, agentId: agent.id, issueId },
            selectedEnvironmentId: earlySelectedEnvironmentId,
            wakeCommentIds: earlyWakeCommentIds,
          });
        }
      }
      if (
        issueId &&
        issueContext &&
        !saved && !automaticCrash && !removal && !isResolvedInteractionContinuationWakeContext(context) &&
        shouldAutoCheckoutIssueForWake({
          contextSnapshot: context,
          issueStatus: issueContext.status,
          issueAssigneeAgentId: issueContext.assigneeAgentId,
          issueExecutionState: issueContext.executionState,
          isDependencyReady:
            issueDependencyReadiness?.isDependencyReady ?? true,
          agentId: agent.id,
        })
      ) {
        const prefetchScope = {
          taskProjectId: issueContext.projectId,
          executionWorkspaceId: issueContext.executionWorkspaceId,
          projectWorkspaceId: issueContext.projectWorkspaceId,
          taskEnvironmentId: parseIssueExecutionWorkspaceSettings(issueContext.executionWorkspaceSettings, {
            includeEnvironmentId: true,
          })?.environmentId ?? null,
        };
        const sourceIssueForPrefetch = issueContext;
        checkoutOverlappedPrefetch = startReadOnlyPostCheckoutPrefetch({
          scope: prefetchScope,
          loadRoutineEnv: () => timePreparation("routine_environment", () =>
            getRoutineEnvForExecutionIssueWithFence(agent.companyId, sourceIssueForPrefetch)),
          loadWorkspaceReads: () => readPostCheckoutWorkspaceScope(prefetchScope),
          loadEarlySshAuth: !routerHasPersistedInput && !prefetchScope.taskEnvironmentId
            ? () => resolveSshAuthenticationBeforeRouting({
                agentDefaultEnvironmentId: agent.defaultEnvironmentId,
                lowTrustIssueEnvironmentId: null,
                environmentsSvc,
                instanceSettings,
              })
            : undefined,
        });
        const skipRedundantConversationCheckout =
          agent.adapterType === "paperclip_runner" &&
          preparedConversation.conversation === true &&
          context.source === "issue.comment" &&
          context.conversationMode === true &&
          context.wakeReason === "issue_commented" &&
          context.wakeSource === "on_demand" &&
          context.wakeTriggerDetail === "manual" &&
          issueContext.status === "in_progress" &&
          issueContext.assigneeAgentId === agent.id &&
          issueContext.parentId === null &&
          issueContext.executionRunId === run.id &&
          (issueContext.checkoutRunId === null || issueContext.checkoutRunId === run.id);
        // Empty checkout locks still need adopting so the Runner prompt can
        // keep its checked-out marker without the full checkout repair path.
        let checkedOutOnFastPath = false;
        if (
          skipRedundantConversationCheckout &&
          issueContext.checkoutRunId === null
        ) {
          const [adopted] = await db.transaction(async (tx) => {
            await notifyStatusCardIssueChange(tx, agent.companyId);
            return tx
              .update(issues)
              .set({
                checkoutRunId: run.id,
                executionRunId: run.id,
                updatedAt: new Date(),
              })
              .where(
                and(
                  eq(issues.id, issueId),
                  eq(issues.companyId, agent.companyId),
                  eq(issues.status, "in_progress"),
                  eq(issues.assigneeAgentId, agent.id),
                  isNull(issues.checkoutRunId),
                  or(
                    isNull(issues.executionRunId),
                    eq(issues.executionRunId, run.id),
                  ),
                ),
              )
              .returning({ id: issues.id });
          });
          checkedOutOnFastPath = adopted !== undefined;
          if (checkedOutOnFastPath) {
            issueContext.checkoutRunId = run.id;
            issueContext.executionRunId = run.id;
          }
        }

        if (
          skipRedundantConversationCheckout &&
          (checkedOutOnFastPath || issueContext.checkoutRunId === run.id)
        ) {
          context[PAPERCLIP_HARNESS_CHECKOUT_KEY] = true;
        } else {
          let checkedOutIssue: Awaited<ReturnType<typeof issuesSvc.checkout>> | null = null;
          try {
            checkedOutIssue = await timePreparation("issue_checkout", () => issuesSvc.checkout(
              issueId,
              agent.id,
              harnessCheckoutStatuses(context),
              run.id,
              { companyId: agent.companyId, includeLabels: false },
            ));
            context[PAPERCLIP_HARNESS_CHECKOUT_KEY] = true;
          } catch (error) {
            if (!isCheckoutConflictError(error)) {
              await Promise.allSettled([checkoutOverlappedPrefetch.drain(), earlyWarmFingerprintPrefetch?.drain()]);
              throw error;
            }
            context[PAPERCLIP_HARNESS_CHECKOUT_KEY] = false;
          }
          try {
            issueContext = checkedOutIssue
              ? mergeCheckedOutIssueIntoExecutionContext(issueContext, checkedOutIssue)
              : await timePreparation("issue_context", () => getIssueExecutionContext(agent.companyId, issueId));
          } catch (error) {
            await Promise.allSettled([checkoutOverlappedPrefetch.drain(), earlyWarmFingerprintPrefetch?.drain()]);
            throw error;
          }
        }
      }
      if (
        issueId &&
        (isReviewedChatRun(issueContext?.status, context.source) ||
          (context.source === "issue.interaction.respond" &&
            context.externalChatContinuation === true &&
            context.interactionKind === "ask_user_questions" &&
            ["in_progress", "in_review"].includes(issueContext?.status ?? "")))
      ) {
        let denialReason: ReviewedChatBindingDenialReason | null = null;
        const attested = await attestReviewedExternalChatRun({
          db,
          companyId: agent.companyId,
          agentId: agent.id,
          issueId,
          runId: run.id,
          contextSnapshot: context,
          onQuestionResponseAttested: (answeredAtMs) => {
            attestedQuestionResponseAtMs = answeredAtMs;
          },
          onDenied: (reason) => {
            denialReason = reason;
          },
        });
        if (!attested) throw new ReviewedChatBindingDeniedError(denialReason);
        // The claim took out single refused messages. It leaves a reviewed run with no permitted message to this setup.
        if (isReviewedChatRun(issueContext?.status, context.source)) {
          const commentIds = extractWakeCommentIds(context);
          const refused = await refusedInboundChatMessages(db, { companyId: agent.companyId, issueId, commentIds });
          if (commentIds.every((id) => refused.has(id))) throw new ReviewedChatBindingDeniedError("principal_denied");
        }
        context[PAPERCLIP_EXTERNAL_CHAT_EXECUTION_BOUND_KEY] = true;
      }
      const wakeCommentId = deriveCommentId(context, null);
      const modelCorrection = issueId && context.wakeReason === "task_retry"
        ? await timePreparation("issue_context", () => readRunPiChatModelCorrection(db, { run, issueId }))
        : null;
      if (modelCorrection && (!issueContext || issueContext.conversationUserId !== modelCorrection.actorId ||
          issueContext.conversationAgentId !== agent.id || issueContext.assigneeAgentId !== agent.id ||
          issueContext.conversationSessionGeneration !== modelCorrection.sessionGeneration ||
          agent.adapterType !== "paperclip_runner" || agent.adapterConfig?.provider !== "pi_rpc")) {
        throw conflict("The chat or its provider changed before Retry could start.");
      }
      // Fork: a second model that the server chose after a refusal holds for that conversation only, with its connection (model-after-refusal.fork.ts).
      const serverModel = (newConversation: boolean) => modelAfterRefusalForRun(db, { run, agent, issue: issueContext, newConversation });
      const modelAfterRefusal = await serverModel(context.workspaceSelectionChanged === true || shouldResetTaskSessionForWake(context)
        || (!taskSession && !context.resumeSessionParams));
      if (modelAfterRefusal?.ended && issueContext) issueContext = { ...issueContext, assigneeAdapterOverrides: modelAfterRefusal.ended.overrides };
      agent = withServersConnection(agent, modelAfterRefusal?.connection);
      let issueAssigneeOverrides =
        issueContext && issueContext.assigneeAgentId === agent.id
          ? parseIssueAssigneeAdapterOverrides(normalizePiIssueModelSelection(agent, modelCorrection
              ? applyPiChatModelCorrection(issueContext.assigneeAdapterOverrides, modelCorrection.resolvedModel, modelCorrection.effort)
              : issueContext.assigneeAdapterOverrides))
          : null;
      validatePiRunSelection(agent, issueAssigneeOverrides);
      const isolatedWorkspacesEnabled =
        experimentalInstanceSettings.enableIsolatedWorkspaces;
      // Inert on its own: the operator default only reaches the resolver when
      // isolated workspaces are enabled at all, so a stack that has one flag
      // without the other keeps its current behavior.
      const defaultIsolatedWorkspacesEnabled =
        isolatedWorkspacesEnabled &&
        experimentalInstanceSettings.enableIsolatedWorkspacesByDefault;
      const executionWorkspaceId = issueContext?.executionWorkspaceId;
      const projectWorkspaceId = issueContext?.projectWorkspaceId;
      const taskProjectId = issueContext ? issueContext.projectId : contextProjectId;
      if (issueId && issueContext && !runOptions.nativeLeaseOwner && !runOptions.nativeResumeClaim &&
          !runOptions.nativeRestartRecovery && !runOptions.portablePreparationLeaseId) {
        await timePreparation("project_context", () => takeTaskProjectBeforeFirstPreparation(db, {
          run, context, issueId, projectId: issueContext!.projectId }));
      }
      const acceptedPlanContinuationWake = issueContext && !isConversation(issueContext)
        ? readNonEmptyString(context.workspaceRefreshReason) ===
            "accepted_plan_confirmation" ||
          (issueContext.workMode === "planning" &&
            readNonEmptyString(context.interactionKind) ===
              "request_confirmation" &&
            readNonEmptyString(context.interactionStatus) === "accepted")
        : false;
      const taskEnvironmentId = parseIssueExecutionWorkspaceSettings(issueContext?.executionWorkspaceSettings, { includeEnvironmentId: true })?.environmentId ?? null;
      const reusableCheckoutPrefetch = await selectReusablePostCheckoutPrefetch(checkoutOverlappedPrefetch, {
        taskProjectId,
        executionWorkspaceId,
        projectWorkspaceId,
        taskEnvironmentId,
      });
      const applyPlanWakeDecisionToContext = (
        decision: Awaited<ReturnType<typeof resolveAcceptedPlanWakeRoutingDecision>>,
      ) => {
        if (decision) {
          context.forceFreshSession = true;
          context.acceptedPlanWakeRouting = {
            reason: "other_issue_claim_in_flight",
            otherActiveClaimIssueId: decision.otherActiveClaimIssueId,
            otherActiveClaimIdentifier: decision.otherActiveClaimIdentifier,
            otherActiveClaimTitle: decision.otherActiveClaimTitle,
          };
          if (decision.suppressAcceptedContinuation) {
            clearInteractionContinuationWakeContext(context);
            delete context.workspaceRefreshReason;
          }
        } else {
          delete context.acceptedPlanWakeRouting;
        }
      };
      const postCheckoutWave = await executePostCheckoutPreparationWave({
        loadRoutineEnv: () =>
          reusableCheckoutPrefetch
            ? reusableCheckoutPrefetch.routineEnvPromise
            : timePreparation("routine_environment", () =>
                getRoutineEnvForExecutionIssueWithFence(agent.companyId, issueContext),
              ),
        loadPlanWake: () =>
          issueContext
            ? timePreparation("plan_wake_routing", () =>
                resolveAcceptedPlanWakeRoutingDecision({
                  db,
                  companyId: agent.companyId,
                  agentId: agent.id,
                  issueId,
                  acceptedPlanContinuationWake,
                  contextSnapshot: context,
                }),
              )
            : Promise.resolve(null),
        applyPlanWakeBeforeIdentity: applyPlanWakeDecisionToContext,
        waitForPlanWakeBeforeIdentity: acceptedPlanContinuationWake,
        loadIdentity: async (resolvedRoutineEnv) => {
          const resolvedResponsibleUserId = await timePreparation("responsible_user", () =>
            resolveResponsibleUserIdForRun({
              run,
              contextSnapshot: context,
              issueContext,
              routineEnvContext: resolvedRoutineEnv,
            }),
          );
          return timePreparation("run_identity", () =>
            initializeRunIdentity(db, {
              companyId: agent.companyId,
              runId: run.id,
              responsibleUserId: resolvedResponsibleUserId,
              interactionId: readNonEmptyString(context.interactionId),
              issueId,
              messageIds:
                (run.retryOfRunId || context.retryOfRunId) && !isFailedChatRunRetry
                  ? []
                  : queuedCommentIdsFromRunContext(context).length
                    ? queuedCommentIdsFromRunContext(context)
                    : Array.isArray(context.wakeCommentIds)
                      ? context.wakeCommentIds.filter(
                          (id): id is string => typeof id === "string",
                        )
                      : wakeCommentId
                        ? [wakeCommentId]
                        : [],
              parentContextId:
                run.retryOfRunId || context.retryOfRunId
                  ? null
                  : (readNonEmptyString(context.originIdentityContextId) ??
                    (run.triggerDetail === "manual" || context.parentRunId
                      ? null
                      : (issueContext?.continuationIdentityContextId ??
                        issueContext?.originIdentityContextId))),
              parentRunId:
                run.retryOfRunId ??
                readNonEmptyString(context.retryOfRunId) ??
                readNonEmptyString(context.parentRunId),
              cause:
                readNonEmptyString(context.executionIdentityCause) ??
                readNonEmptyString(context.wakeReason) ??
                "dispatch",
            }),
          );
        },
        loadWorkspaceAndTrust: async () => {
          const [
            taskWorkspaceIntentRows,
            boundSourceWorkspace,
            prefetchedWorkspaceSourceRows,
            taskProjectContext,
          ] = reusableCheckoutPrefetch
            ? await reusableCheckoutPrefetch.workspaceReadsPromise
            : await readPostCheckoutWorkspaceScope({
                taskProjectId,
                executionWorkspaceId,
                projectWorkspaceId,
              });
          const [taskWorkspaceIntentRow] = taskWorkspaceIntentRows;
          const [selectedWorkspaceSource] =
            !externalProvider && !boundSourceWorkspace && projectWorkspaceId
              ? executionWorkspaceId
                ? await timePreparation("workspace_context", () =>
                    db
                      .select({ projectId: projectWorkspaces.projectId })
                      .from(projectWorkspaces)
                      .where(and(eq(projectWorkspaces.id, projectWorkspaceId), eq(projectWorkspaces.companyId, agent.companyId))),
                  )
                : prefetchedWorkspaceSourceRows
              : [];
          const executionProjectId = externalProvider
            ? null
            : boundSourceWorkspace
              ? boundSourceWorkspace.projectId
              : taskWorkspaceIntentRow?.intent?.selection.kind === "task_directory"
                ? null
                : selectedWorkspaceSource?.projectId ?? (taskProjectContext?.hasWorkspace ? taskProjectId : null);
          const workspaceProjectContext = externalProvider
            ? null
            : executionProjectId === taskProjectId
              ? taskProjectContext
              : await loadProjectContext(executionProjectId);
          const workspacePolicyContext =
            workspaceProjectContext ??
            (!boundSourceWorkspace && !taskWorkspaceIntentRow?.intent && !issueContext?.projectWorkspaceId
              ? taskProjectContext
              : null);
          const [parsedProjectExecutionWorkspacePolicy, retainedTrust] = await Promise.all([
            workspacePolicyContext?.hasWorkspace
              ? effectiveProjectWorkspacePolicy(
                  db,
                  agent.companyId,
                  workspacePolicyContext.executionWorkspacePolicy,
                  workspacePolicyContext.hasGitSource,
                )
              : Promise.resolve(sourcelessProjectWorkspacePolicy(workspacePolicyContext?.executionWorkspacePolicy)),
            timePreparation("trust_preset", () =>
              resolveAndRetainRunTrustPreset(db, {
                companyId: agent.companyId,
                agentId: agent.id,
                runId: run.id,
                agent: {
                  companyId: agent.companyId,
                  permissions: agent.permissions,
                },
                project: taskProjectContext
                  ? { companyId: agent.companyId, executionWorkspacePolicy: taskProjectContext.executionWorkspacePolicy }
                  : null,
                workspaceSourceProject:
                  workspaceProjectContext && workspaceProjectContext.id !== taskProjectContext?.id
                    ? { companyId: agent.companyId, executionWorkspacePolicy: workspaceProjectContext.executionWorkspacePolicy }
                    : null,
                issue: issueContext
                  ? {
                      companyId: agent.companyId,
                      executionPolicy: issueContext.executionPolicy,
                    }
                  : null,
              }),
            ),
          ]);
          return {
            taskWorkspaceIntentRow,
            boundSourceWorkspace,
            selectedWorkspaceSource,
            taskProjectContext,
            executionProjectId,
            workspaceProjectContext,
            parsedProjectExecutionWorkspacePolicy,
            retainedTrust,
          };
        },
        loadEarlySshAuth: !routerHasPersistedInput && !taskEnvironmentId
          ? () =>
              reusableCheckoutPrefetch?.earlySshAuthPromise ??
              resolveSshAuthenticationBeforeRouting({
                agentDefaultEnvironmentId: agent.defaultEnvironmentId,
                lowTrustIssueEnvironmentId: null,
                environmentsSvc,
                instanceSettings,
              })
          : undefined,
      });
      const {
        routineEnvContext,
        acceptedPlanWakeRoutingDecision,
        identity: identityContext,
        earlySshAuth,
      } = postCheckoutWave;
      const {
        taskWorkspaceIntentRow,
        boundSourceWorkspace,
        selectedWorkspaceSource,
        taskProjectContext,
        executionProjectId,
        workspaceProjectContext,
        parsedProjectExecutionWorkspacePolicy,
        retainedTrust,
      } = postCheckoutWave.workspaceAndTrust;
      if (issueContext) {
        if (taskProjectId) context.projectId = taskProjectId;
        else delete context.projectId;
      }
      let responsibleUserId: string | null = identityContext.responsibleUserId;
      const freshRetryFallback = freshWorkspace?.mode === "fresh_isolated_workspace" ? freshWorkspace : undefined;
      let retryWorkspaceCandidate: Extract<ContinuationReadiness, { mode: "reuse_issue_workspace" }> | undefined;
      if (issueId && freshRetryFallback && !externalProvider &&
          parseObject(context.retryWorkspaceRefusal).intentId !== freshRetryFallback.retryIntentId) {
        let verifyManagedWorkspace = false;
        const retained = await timePreparation("workspace_verification", () =>
          verifyRetryWorkspace(db, pluginWorkerManager, run, issueId, responsibleUserId, freshRetryFallback,
            agent.adapterType === "paperclip_runner" && pluginWorkerManager
              ? { selectCandidate: async () => { verifyManagedWorkspace = true; return true; } } : undefined));
        if (retained.mode === "reuse_issue_workspace") {
          // Fork: the same stopped-start limit governs an owner's reply or Retry. Another person's message keeps the folder only.
          if ((retained.spentSignIn || retained.anotherPerson) && !context.requireSameSession && !run.nativeSessionId) {
            delete context.preTurnRetrySession;
            context.forceFreshSession = true;
          }
          freshWorkspace = retained;
          if (verifyManagedWorkspace)
            retryWorkspaceCandidate = retained;
        }
      }
      // The queue has carried the unanswered words forward. If the save still needs the old
      // folder, start a new conversation here rather than demand its checkpoint in an empty one.
      if (issueId && freshWorkspace?.mode === "fresh_isolated_workspace" && context.preTurnRetrySession &&
          !context.requireSameSession && !run.nativeSessionId) {
        const pin = parseObject(context.preTurnRetrySession);
        const failedStart = pin.failedStartId ?? run.retryOfRunId ?? context.previousRunId;
        if (!pin.refused && pin.receivingRunId === run.id && failedStart === freshWorkspace.sourceRunId &&
            await savedConversationUntouched(db, run.companyId, issueId, freshWorkspace.sourceRunId)) {
          delete context.preTurnRetrySession;
          context.forceFreshSession = true;
        }
      }
      run = {
        ...run,
        activeIdentityContextId: identityContext.id,
        responsibleUserId,
      };
      context.executionIdentityRunId = run.id;
      const shouldPersistIssueResponsibleUser = Boolean(
        responsibleUserId &&
        issueContext &&
        !issueContext.responsibleUserId,
      );
      if (shouldPersistIssueResponsibleUser && issueContext && responsibleUserId) {
        issueContext = { ...issueContext, responsibleUserId };
      }
      const projectExecutionWorkspacePolicy =
        applyDefaultIsolatedExecutionWorkspacePolicy({
          projectPolicy: gateProjectExecutionWorkspacePolicy(
            parsedProjectExecutionWorkspacePolicy,
            isolatedWorkspacesEnabled || Boolean(parsedProjectExecutionWorkspacePolicy?.storageProviderPluginId),
          ),
          defaultIsolatedWorkspacesEnabled,
          hasProjectWorkspace: workspaceProjectContext?.hasWorkspace ?? false,
        });
      const runtimeWorkspaceSelectionEnabled = !externalProvider && (freshWorkspace?.mode === "fresh_isolated_workspace" || taskWorkspaceRuntimeSelectionEnabled({ legacyUiEnabled: isolatedWorkspacesEnabled || Boolean(projectExecutionWorkspacePolicy?.storageProviderPluginId), hasTypedSelection: Boolean(taskWorkspaceIntentRow?.intent), hasBinding: Boolean(issueContext?.executionWorkspaceId) }));
      const parsedIssueExecutionWorkspaceSettings =
        parseIssueExecutionWorkspaceSettings(
          issueContext?.executionWorkspaceSettings,
        );
      const issueExecutionWorkspaceSettings = runtimeWorkspaceSelectionEnabled
        ? parsedIssueExecutionWorkspaceSettings
        : null;
      const environmentExecutionWorkspaceSettings =
        selectEnvironmentExecutionWorkspaceSettings(
          parsedIssueExecutionWorkspaceSettings,
          runtimeWorkspaceSelectionEnabled,
        );
      const trustPreset = retainedTrust.trustPreset;
      if (retainedTrust.executionPolicy !== undefined) {
        context.executionPolicy = retainedTrust.executionPolicy;
      }
      let config = parseObject(agent.adapterConfig);
      if (agent.adapterType === "paperclip_runner") {
        const homeConfig = bindHeartbeatRunnerHomeMode(config, savedRouterInput);
        if ("homeMode" in homeConfig) config = { ...config, homeMode: homeConfig.homeMode };
      }
      const persistedRouterPoolId = routerHasPersistedInput ? readNonEmptyString(parseObject(context.aiRouterSelection).poolId) : null;
      const sshAuthentication = routerHasPersistedInput
        ? null
        : !taskEnvironmentId
          ? earlySshAuth
          : await resolveSshAuthenticationBeforeRouting({
              agentDefaultEnvironmentId: agent.defaultEnvironmentId,
              lowTrustIssueEnvironmentId: trustPreset.kind === "low_trust_review" ? taskEnvironmentId : null,
              environmentsSvc, instanceSettings,
            });
      // A task that names its own environment left the usage-limit check
      // undecided before workspace preparation. Its account is known now.
      if (taskEnvironmentId && !routerHasPersistedInput && await deferRunForProviderLimit(run, agent, {
        resumingAdmittedRun: !!runOptions.nativeLeaseOwner,
        conversation: isConversation(conversationIdentity),
        sshAuthentication,
      })) return;
      if (agent.adapterType === "paperclip_runner" && sshAuthentication) {
        config = { ...config, homeMode: sshAuthentication === "host" ? "preconfigured" : "isolated" };
      }
      const preconfiguredHome = agent.adapterType === "paperclip_runner" && config.homeMode === "preconfigured";
      // Fork: asked before a pool chooses the account, since only a conversation that goes on has to keep its own.
      const assignedToAnother = taskSession != null && await assignedToAnotherPerson(db, { companyId: agent.companyId, agentId: agent.id,
        lastRunId: taskSession.lastRunId, person: responsibleUserId, wakeReason: context.wakeReason,
        repeats: run.retryOfRunId ?? context.previousRunId });
      // A resumed run can have a saved pool selection even after the agent changed runtime.
      const requestedAiBinding = isOwnComputerAgent(agent) || preconfiguredHome || sshAuthentication === "host" ? undefined : persistedRouterPoolId ? { mode: "router" as const, connectionId: persistedRouterPoolId } : agent.runtimeConfig?.aiConnection ? aiRuntimeConnectionBindingSchema.parse(agent.runtimeConfig.aiConnection) : undefined;
      let aiBinding = requestedAiBinding?.mode === "router" ? undefined : requestedAiBinding;
      const originalAiIssueOverrides = issueAssigneeOverrides;
      if (requestedAiBinding?.mode === "router") {
        try {
          const routerTaskKey = readNonEmptyString(context.aiRouterTaskKey) ?? taskKey ?? run.id;
          // A retry must retain the original run-key affinity even if the host
          // crashes after committing a pin but before recording its selection.
          if (routerTaskKey !== run.contextSnapshot?.aiRouterTaskKey) {
            await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ aiRouterTaskKey: routerTaskKey })}::jsonb` }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, agent.companyId)));
          }
          context.aiRouterTaskKey = routerTaskKey;
          const savedIdentity = taskSession?.sessionParamsJson?.paperclipAiCredentialIdentity;
          const selection = await aiConnectionRouterService(db, pluginWorkerManager).resolve({
            companyId: agent.companyId, poolId: requestedAiBinding.connectionId, agentId: agent.id,
            userId: responsibleUserId, adapterType: agent.adapterType, taskKey: String(context.aiRouterTaskKey),
            overrides: issueAssigneeOverrides?.adapterConfig ?? {},
            existingGrantId: typeof savedIdentity === "string" ? savedIdentity.split(":")[0] : undefined,
            requireExisting: Boolean(taskSession?.sessionDisplayId) && !assignedToAnother && !shouldResetTaskSessionForWake(context),
            mayStartAnew: context.wakeReason === "issue_assigned",
            persisted: routerHasPersistedInput ? context.aiRouterSelection as AiConnectionRouterSelection | undefined : undefined,
          });
          aiBinding = selection.binding;
          // Provider-specific fields from the configured harness must not leak into the selected member.
          config = applyAiConnectionRouterTaskSettings(config, selection);
          if (issueAssigneeOverrides) issueAssigneeOverrides = { ...issueAssigneeOverrides, adapterConfig: applyAiConnectionRouterTaskSettings(issueAssigneeOverrides.adapterConfig ?? {}, selection) };
          agent = { ...agent, adapterConfig: config };
          context.aiRouterSelection = selection;
          await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ aiRouterTaskKey: context.aiRouterTaskKey, aiRouterSelection: selection })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
          await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info", message: "Using task-pinned pool account", payload: { poolId: selection.poolId, memberId: selection.memberId, provider: aiBinding.provider, model: config.model, notes: selection.notes } });
        } catch (error) {
          if (error instanceof AiConnectionPoolExhausted && !routerHasPersistedInput) {
            const now = new Date();
            context.aiConnectionBusyDeferredWhileAssignee = issueContext?.assigneeAgentId === agent.id;
            const cancelled = await setRunStatusIfRunning(run.id, "cancelled", {
              error: error.message, errorCode: error.code, finishedAt: now,
              resultJson: {
                executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: false },
                cancellation: {
                  source: "control_plane",
                  expected: true,
                  initiator: { type: "system" },
                  reason: "Waiting for an AI connection pool account",
                  recordedAt: now.toISOString(),
                },
                retryAt: error.retryAt,
              },
              contextSnapshot: context,
            });
            if (cancelled.updated) {
              await setWakeupStatus(run.wakeupRequestId, "cancelled", { finishedAt: now, error: error.message });
              const retry = await scheduleBoundedRetryForRun(cancelled.run ?? run, agent, { now, retryReason: AI_CONNECTION_POOL_WAIT_RETRY_REASON, wakeReason: "ai_connection_pool_retry", maxAttempts: (run.scheduledRetryAttempt ?? 0) + 1, delayMs: Math.max(1000, Date.parse(error.retryAt) - Date.now()) });
              if (retry.outcome !== "scheduled") await releaseIssueExecutionAndPromote(cancelled.run ?? run);
              await finalizeAgentStatus(run.agentId, "cancelled");
            }
            return;
          }
          throw new ConfigurationIncompleteFailure(error instanceof Error ? error.message : "Configure this connection pool", { configurationIncomplete: { reason: "ai_connection_unavailable", companyId: agent.companyId, agentId: agent.id, responsibleUserId, actionUrl: `/agents/${agent.id}/runtime`, fingerprint: `ai-router:${requestedAiBinding.connectionId}` } });
        }
      }
      if (isConversation(issueContext)) {
        delete context.resumeSessionParams;
        delete context.resumeSessionDisplayId;
        delete context.executionContinuation;
        delete context.paperclipContinuationSummary;
      }
      const taskSessionDecodedParams = normalizeSessionParams(
        sessionCodec.deserialize(context.workspaceSelectionChanged ? null : taskSession?.sessionParamsJson ?? null),
      );
      const explicitResumeSessionParams = normalizeResumeParamsForAdapter(
        agent.adapterType,
        sessionCodec.deserialize(parseObject(context.resumeSessionParams)),
      );
      const explicitResumeSessionDisplayId = truncateDisplayId(
        readNonEmptyString(context.resumeSessionDisplayId) ??
          (sessionCodec.getDisplayId
            ? sessionCodec.getDisplayId(explicitResumeSessionParams)
            : null) ??
          readNonEmptyString(explicitResumeSessionParams?.sessionId),
      );
      const resolvedExecutionWorkspaceMode = resolveExecutionWorkspaceMode({
        projectPolicy: projectExecutionWorkspacePolicy,
        issueSettings: issueExecutionWorkspaceSettings,
        legacyUseProjectWorkspace:
          issueAssigneeOverrides?.useProjectWorkspace ?? null,
      });
      const workspaceInputs = () => {
        const requestedExecutionWorkspaceMode = freshWorkspace?.mode === "fresh_isolated_workspace"
          ? "isolated_workspace" : trustPreset.kind === "low_trust_review" &&
          resolvedExecutionWorkspaceMode === "shared_workspace"
            ? "isolated_workspace"
            : resolvedExecutionWorkspaceMode;
        const issueRef = issueContext
          ? {
              id: issueContext.id,
              identifier: issueContext.identifier,
              title: issueContext.title,
              status: issueContext.status,
              priority: issueContext.priority,
              workMode: issueContext.workMode,
              conversationAgentId: issueContext.conversationAgentId,
              conversationUserId: issueContext.conversationUserId,
              reviewPolicy: issueContext.reviewPolicy,
              description: issueContext.description,
              projectId: issueContext.projectId,
              projectWorkspaceId: issueContext.projectWorkspaceId,
              executionWorkspaceId: freshWorkspace?.mode === "fresh_isolated_workspace" ? null : issueContext.executionWorkspaceId,
              executionWorkspacePreference: freshWorkspace?.mode === "fresh_isolated_workspace" ? "create_new" : issueContext.executionWorkspacePreference,
            }
          : null;
        return { requestedExecutionWorkspaceMode, issueRef };
      };
      let { requestedExecutionWorkspaceMode, issueRef } = workspaceInputs();
      const storedLedgerScope = parseObject(parseObject(run.usageJson).ledgerScope);
      const persistLedgerScope = async () => {
        const updateIssueResponsibleUserPromise =
          shouldPersistIssueResponsibleUser && issueContext && responsibleUserId
            ? db
                .update(issues)
                .set({ responsibleUserId, updatedAt: new Date() })
                .where(
                  and(
                    eq(issues.companyId, agent.companyId),
                    eq(issues.id, issueContext.id),
                    isNull(issues.responsibleUserId),
                  ),
                )
            : Promise.resolve(undefined);
        const [scopeResult, responsibleUserResult] = await Promise.allSettled([
          (async () => {
            const scope = Object.keys(storedLedgerScope).length > 0
              ? storedLedgerScope
              : await resolveLedgerScopeForRun(db, agent.companyId, run);
            await db.update(heartbeatRuns).set({
              usageJson: sql`coalesce(${heartbeatRuns.usageJson}, '{}'::jsonb) || ${JSON.stringify({ ledgerScope: scope })}::jsonb`,
            }).where(eq(heartbeatRuns.id, run.id));
            return scope;
          })(),
          updateIssueResponsibleUserPromise,
        ]);
        if (responsibleUserResult.status === "rejected") throw responsibleUserResult.reason;
        if (scopeResult.status === "rejected") throw scopeResult.reason;
        return scopeResult.value;
      };
      const selectWorkspace = async () => {
        const sourceWorkspaceConfig = buildExecutionWorkspaceAdapterConfig({
          agentConfig: config,
          projectPolicy: projectExecutionWorkspacePolicy,
          issueSettings: issueExecutionWorkspaceSettings,
          mode: requestedExecutionWorkspaceMode,
          legacyUseProjectWorkspace:
            issueAssigneeOverrides?.useProjectWorkspace ?? null,
          adapterConfigOverrides: {
            ...Object.fromEntries(Object.entries(issueAssigneeOverrides?.adapterConfig ?? {}).filter(([key]) => requestedAiBinding?.mode !== "router" || !["provider", "acpxAgent", "model", "modelReasoningEffort", "reasoningEffort", "effort", "variant"].includes(key))),
            ...(requestedAiBinding?.mode === "router" ? parseObject(parseObject(context.aiRouterSelection).runtimeConfig) : {}),
          },
        });
        const selection = await timePreparation("environment_selection", () => selectHeartbeatEnvironment(db, {
          run, agent,
          task: { issueRef, issueContext, issueId, context, executionProjectId, workspaceProjectContext, boundSourceWorkspace,
            freshWorkspace, hasSelectedWorkspaceSource: Boolean(selectedWorkspaceSource), taskWorkspaceIntent: taskWorkspaceIntentRow?.intent ?? null, responsibleUserId },
          policy: {
            trustPreset, requestedExecutionWorkspaceMode, isolatedWorkspacesEnabled: runtimeWorkspaceSelectionEnabled,
            projectExecutionWorkspacePolicy, issueExecutionWorkspaceSettings,
          },
          config: { config, sourceWorkspaceConfig, issueAssigneeOverrides },
          services: { executionWorkspacesSvc, environmentsSvc, instanceSettings, findSharedWorkspaceHolder, findExecutionWorkspaceHolder },
        }));
        return { ...selection, sourceWorkspaceConfig };
      };
      const adoptingLiveRunner = adoptsLiveRemoteRunner({
        run,
        restartRecovery: runOptions.nativeRestartRecovery,
        leaseOwner: runOptions.nativeLeaseOwner,
      });
      let prefetchedWarm: WarmPrepareSpeculation | null = null;
      const selectWorkspaceWithWarmPrefetch = async () => {
        const selection = await selectWorkspace();
        // Speculation itself excludes managed runtime acquisition for secret-bearing snapshots.
        if (issueRef?.workMode !== "skill_test") {
          const effectiveRequestedMode = selection.detachedCrossStorageReview
            ? "isolated_workspace"
            : requestedExecutionWorkspaceMode;
          prefetchedWarm = prefetchHeartbeatWarmExecutionConfiguration(db, {
            run,
            agent,
            issueId,
            context,
            responsibleUserId,
            acceptedPlanContinuationWake,
            taskProjectContext,
            routineEnvContext,
            adoptingLiveRunner,
            sourceWorkspaceConfig: selection.sourceWorkspaceConfig,
            aiBinding,
            policy: {
              trustPreset,
              useIsolatedTaskDirectory: selection.useIsolatedTaskDirectory,
              explicitTaskDirectory: selection.explicitTaskDirectory,
              requestedExecutionWorkspaceMode: effectiveRequestedMode,
            },
            environment: selection,
            pluginWorkerManager,
            earlyFingerprintPrefetch: earlyWarmFingerprintPrefetch,
            bindHomeMode: bindHeartbeatRunnerHomeMode,
          });
        }
        return selection;
      };
      let preparedTaskAndEnvironment: Awaited<ReturnType<typeof executeParallelTaskAndEnvironmentPreparation<
        Awaited<ReturnType<typeof prepareHeartbeatTaskContext>>,
        Awaited<ReturnType<typeof persistLedgerScope>>,
        Awaited<ReturnType<typeof selectWorkspace>>
      >>>;
      let workspaceSelection: Awaited<ReturnType<typeof selectWorkspace>>;
      let executionConfiguration: Awaited<ReturnType<typeof prepareHeartbeatExecutionConfiguration>>;
      // The launch fence evaluates adoption after the target has been realized.
      let fenceExecutionTarget: AdapterExecutionTarget | null | undefined;
      try {
        keepMaskedTexts(startExcerpts);
        preparedTaskAndEnvironment = await executeParallelTaskAndEnvironmentPreparation({
          context,
          prepareTaskContext: () => timePreparation("task_context", () => prepareHeartbeatTaskContext(db, {
            run, agent,
            task: { issueRef, issueContext, context, taskSession },
            policy: { trustPreset, experimentalInstanceSettings, recovering: Boolean(runOptions.nativeRestartRecovery || runOptions.nativeLeaseOwner) },
            services: { issuesSvc, getPinnedSkillTestContext },
            providerExcerpts: startExcerpts,
          })),
          persistLedgerScope,
          selectWorkspace: selectWorkspaceWithWarmPrefetch,
        });
        workspaceSelection = preparedTaskAndEnvironment.workspaceSelection;
        if (crossProcessWorkEnabled() && !runOptions.nativeLeaseOwner && !runOptions.nativeRestartRecovery && !runOptions.portablePreparationLeaseId) {
          const releasedAfterLocalFailure = heartbeatQueue.takePluginWorkerFailure(run.id);
          pluginWorkerWait = await prepareEnvironmentPluginWorker(db, workspaceSelection.selectedEnvironmentForConfig,
            pluginWorkerManager, executionControl.controller.signal);
          // Only release once; a repeat start failure takes the ordinary bounded retry.
          if (pluginWorkerWait && releasedAfterLocalFailure) pluginWorkerWait = null;
          if (pluginWorkerWait) return;
        } else if (crossProcessWorkEnabled() && runOptions.nativeRestartRecovery) {
          await awaitEnvironmentPluginWorker(db, workspaceSelection.selectedEnvironmentForConfig, pluginWorkerManager, executionControl.controller.signal);
        }
        if (takeDeferredRunStart(run.id)) publishRunLifecyclePluginEvent(run);
        if (workspaceSelection.detachedCrossStorageReview) {
          requestedExecutionWorkspaceMode = "isolated_workspace";
        }
        executionConfiguration = await timePreparation("execution_configuration", () => prepareHeartbeatExecutionConfiguration(db, {
          run, agent,
          task: { issueId, issueLaunchConfiguration: issueContext, context, responsibleUserId, acceptedPlanContinuationWake,
            acceptedPlanWakeRoutingDecision, taskProjectContext, routineEnvContext, pinnedSkillTest: preparedTaskAndEnvironment.taskContext.pinnedSkillTest,
            adoptingLiveRunner,
            liveRunnerAdoption: () => adoptsLiveRunner({ run, restartRecovery: runOptions.nativeRestartRecovery,
              leaseOwner: runOptions.nativeLeaseOwner, executionTarget: fenceExecutionTarget }),
            claimedStopCleanup: async transaction => {
              if (runOptions.nativeRestartRecovery?.kind !== "reattach_remote_runner") return false;
              const [current] = await transaction.select().from(heartbeatRuns)
                .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
              return !!current && await readClaimedNativeStopRecovery(transaction, current, runOptions.nativeLeaseOwner);
            },
            protectedRecovery: runOptions.nativeLeaseOwner !== undefined },
          config: { sourceWorkspaceConfig: workspaceSelection.sourceWorkspaceConfig, aiBinding },
          policy: { trustPreset, useIsolatedTaskDirectory: workspaceSelection.useIsolatedTaskDirectory,
            explicitTaskDirectory: workspaceSelection.explicitTaskDirectory, requestedExecutionWorkspaceMode },
          environment: workspaceSelection,
          services: { secretsSvc, companySkills, appendRunEvent, finalizeAiConnectionBusyDeferral, pluginWorkerManager },
          onFailureSecretsResolved: (readSecrets) => { readFailureReportSecrets = () => [...readSecrets(), ...identityRedactor.values, ...identityRedactor.protectedValues]; },
          onManagedAiRuntimeAcquired: (runtime) => { managedAiRuntime = runtime; },
          onCloudTrialRuntimeCleanup: (cleanup) => { cloudTrialRuntimeCleanup = cleanup; },
          onIdentityRedactorPrepared: (redactor) => { identityRedactor = redactor; },
          prefetchedWarm,
          earlyFingerprintPrefetch: earlyWarmFingerprintPrefetch,
        }));
      } finally {
        await Promise.allSettled([
          (prefetchedWarm as WarmPrepareSpeculation | null)?.dispose(),
          earlyWarmFingerprintPrefetch?.drain(),
        ]);
      }
      const { continuationSummary, executionContinuation: preparedContinuation } = preparedTaskAndEnvironment.taskContext;
      let executionContinuation = preparedContinuation;
      let { paperclipWakePayload, safeWakeComments, safeWakeCommentContext } = preparedTaskAndEnvironment.taskContext;
      const providerExcerpts = preparedTaskAndEnvironment.taskContext.refreshProviderExcerpts.sources;
      const runLedgerScope = preparedTaskAndEnvironment.ledgerScope;
      if (!executionConfiguration.prepared) return;
      // Ours: the task's text was masked before this run's environment resolved. Register the values it resolved to
      // (as runtime-execution.ts does again before dispatch) and mask the provider-bound context and the wake copies
      // once more, so a value new to this run is masked in the wake, the full wake comment, the task markdown and the
      // completion contract built from the wake's comments.
      if (issueRef) {
        await createRunOutputSecretStore(db).registerAll(agent.companyId, run.id,
          identityRedactor.secretSources.filter((value) => secretOutputForms([value]).length > 0));
        // Ours: an answer whose id holds a value this environment just resolved to is left out now (withheld-answers.ts),
        // as the task context leaves out one registered before, rather than refusing the run here.
        ({ continuation: executionContinuation, wakePayload: paperclipWakePayload } = await withholdAfterEnvironment(db,
          { companyId: agent.companyId, issueId: issueRef.id, runId: run.id },
          { continuation: executionContinuation, context, wakePayload: paperclipWakePayload }));
        ({ paperclipWakePayload, safeWakeComments, safeWakeCommentContext } = await maskProviderInputAfterEnvironment(db,
          { companyId: agent.companyId, issueId: issueRef.id, runId: run.id }, context,
          { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, preparedTaskAndEnvironment.taskContext.refreshProviderExcerpts));
      }
      let { mergedConfig, configSnapshot } = executionConfiguration;
      const { runScopedMentionedSkillKeys, githubSelection, useHostGitHub,
        resolvedConfig, configuredTaskEnvironment, secretKeys, secretManifest,
        runtimeSkillEntries, nativeRunnerPreparationSpans, agentIdentity, observability, connectionInstructionOmissions,
      } = executionConfiguration;
      let { runtimeConfig } = executionConfiguration;
      const resolvedFailureSecrets = readFailureReportSecrets();
      readFailureReportSecrets = () => [
        ...resolvedFailureSecrets,
        ...identityRedactor.values,
        ...identityRedactor.protectedValues,
        ...collectRunFailureSecretValues(runtimeConfig.env, secretKeys),
      ];
      let freshByServer = false;
      const prepareSessionOnce = () => timePreparation("session", () => prepareHeartbeatSession(db, {
        run, agent,
        task: { context, freshByServer, issueRef, issueContext, taskProjectContext, workspaceProjectContext, wakeCommentId, acceptedPlanContinuationWake, acceptedPlanWakeRoutingDecision,
          excludedHistoryIds: preparedTaskAndEnvironment.taskContext.excludedHistoryIds },
        session: { taskSession, taskSessionDecodedParams, explicitResumeSessionParams, explicitResumeSessionDisplayId, sessionCodec, assignedToAnother },
        config: {
          runtimeConfig, agentIdentity, issueAssigneeOverrides, originalAiIssueOverrides,
          managedAiRuntime, responsibleUserId, aiBinding, requestedAiBinding, secretManifest, runtimeSkillEntries, routineEnvContext,
          connectionInstructionOmissions, movedFromGrants: modelAfterRefusal?.connection?.heldBy,
        },
        workspace: {
          ...workspaceSelection, requestedExecutionWorkspaceMode, projectExecutionWorkspacePolicy, issueExecutionWorkspaceSettings,
        },
        environment: workspaceSelection,
        getLatestAgentConfigRevision,
      }));
      await leaveUnsavedConversation(db, run, context);
      const prepareSession = async () => {
        const prepared = await prepareSessionOnce();
        // Fork: only here a changed setting shows that a new conversation begins. It begins on the agent's own model: prepare the same wake again.
        if (prepared.resetTaskSession && (await serverModel(true))?.ended) {
          throw configurationChangedBeforeLaunch(Number(parseObject(parseObject(run.resultJson).configurationSupersession).attempt ?? 0));
        }
        return prepared;
      };
      let preparedSession = await prepareSession();
      // Fork: which conversation this start opens, and over which account, is known only now. That account's limit counts.
      if (modelAfterRefusal && await deferRunForProviderLimit(run, agent, {
        resumingAdmittedRun: !!runOptions.nativeLeaseOwner,
        conversation: isConversation(conversationIdentity),
        ...(routerHasPersistedInput ? {} : { sshAuthentication }),
        accountKnown: true,
      })) return;
      const prepareWorkspace = () => timePreparation("workspace", () => prepareHeartbeatWorkspace(db, {
        run, agent, controllerLease, nativeRunnerPreparationSpans, signal: executionControl.controller.signal,
        task: {
          issueRef,
          issueId,
          wasIssueAssignee: issueContext?.assigneeAgentId === agent.id,
          context, providerExcerpts,
          responsibleUserId,
          previousSessionParams: preparedSession.folderSessionParams, // Fork: a changed workspace setting chooses the folder itself.
          retryWorkspaceCandidate,
          workspaceSelection: taskWorkspaceIntentRow?.intent ?? null,
          freshWorkspace,
        },
        policy: {
          trustPreset,
          isolatedWorkspacesEnabled: runtimeWorkspaceSelectionEnabled,
          effectiveExecutionWorkspaceMode: workspaceSelection.effectiveExecutionWorkspaceMode,
          requestedExecutionWorkspaceMode,
          useIsolatedTaskDirectory: workspaceSelection.useIsolatedTaskDirectory,
          nativeChatWorkspaceScope: workspaceSelection.nativeChatWorkspaceScope,
          projectExecutionWorkspacePolicy,
          issueExecutionWorkspaceSettings,
          environmentExecutionWorkspaceSettings,
          executionPolicy: workspaceSelection.executionPolicy,
        },
        environment: workspaceSelection,
        config: {
          mergedConfig,
          configSnapshot,
          secretManifest,
          managedAiCredentialIdentity: managedAiRuntime?.identity,
          runnerTaskResumeSessionId: run.nativeSessionId ?? preparedSession.taskResumeSessionId,
        },
        reuse: {
          ...workspaceSelection,
          runOptions,
        },
        services: {
          workspaceWorkers: pluginWorkerManager,
          envOrchestrator,
          executionWorkspacesSvc,
          workspaceOperationsSvc,
          resolveWorkspaceForRun,
          resolveReusedGitWorkspaceAnchor,
          appendRunEvent,
        },
      }));
      let preparedWorkspace;
      try {
        executionControl.controller.signal.throwIfAborted();
        preparedWorkspace = await prepareWorkspace();
      } catch (error) {
        if (!(error instanceof RetryWorkspaceRefused) || !freshRetryFallback) throw error;
        retryWorkspaceCandidate = undefined;
        freshWorkspace = freshRetryFallback;
        ({ requestedExecutionWorkspaceMode, issueRef } = workspaceInputs());
        const selected = await selectWorkspace();
        if (selected.selectedEnvironmentId !== workspaceSelection.selectedEnvironmentId)
          throw new Error("Retry environment changed during workspace verification");
        workspaceSelection = selected;
        applyConcurrentWorkspaceNoteToContext(context, selected.concurrentWorkspaceNote);
        if (selected.detachedCrossStorageReview) {
          requestedExecutionWorkspaceMode = "isolated_workspace";
        }
        ({ mergedConfig, configSnapshot } = buildHeartbeatWorkspaceConfiguration(
          { ...selected.sourceWorkspaceConfig, homeMode: mergedConfig.homeMode },
          { trustPreset, useIsolatedTaskDirectory: selected.useIsolatedTaskDirectory,
            explicitTaskDirectory: selected.explicitTaskDirectory, requestedExecutionWorkspaceMode },
          selected.selectedEnvironmentId));
        runtimeConfig = { ...runtimeConfig };
        if (Object.hasOwn(mergedConfig, "workspaceStrategy")) runtimeConfig.workspaceStrategy = mergedConfig.workspaceStrategy;
        else delete runtimeConfig.workspaceStrategy;
        preparedSession = await prepareSession();
        preparedWorkspace = await prepareWorkspace();
      }
      const {
        persistedRunnerProfile,
        persistedNativeExecutionInput,
        isDotRun,
        existingExecutionWorkspace,
        nativeRecoveryExecutionWorkspaceId,
        workspaceReuseRequest,
        requestedShouldReuseExisting,
        reusableExistingExecutionWorkspace,
        requestedReusableExecutionWorkspaceConfig,
        localEnvironment,
        resolvedInstanceSettings,
        environmentResolution,
        effectiveExecutionWorkspaceMode,
        executionPolicy,
        selectedEnvironmentId,
        selectedEnvironmentForConfig,
        nativeChatWorkspaceScope,
        nativeChatExpectedCwd: selectedNativeChatExpectedCwd,
        materializeNativeChatWorktree,
        explicitTaskDirectory,
        useIsolatedTaskDirectory,
        sourceWorkspaceConfig,
      } = workspaceSelection;
      let nativeChatExpectedCwd = selectedNativeChatExpectedCwd;
      // Fork: re-prepare only after acquisition proved the bounded handoff
      // or a stopped opening has neither its box nor its writer's copy.
      const acquired = preparedWorkspace.activeEnvironmentLease?.lease;
      if (await leaveUnsavedConversation(db, run, context)) preparedSession = await prepareSession();
      else if (context.preTurnRetrySession && !context.requireSameSession && !context.forceFreshSession && !run.nativeSessionId && acquired) {
        const pin = parseObject(context.preTurnRetrySession);
        const folder = preparedWorkspace.executionTarget?.kind === "remote" ? preparedWorkspace.executionTarget.remoteCwd ?? null : null;
        const reset = await replacedUnsavedWriter(db, acquired, agent.id, pin) ? "missing"
          : await keptOnceInAnotherFolder(db, run.companyId, pin, folder) ? "folder"
          // The server's own next run names its failed start in retryOfRunId; its previousRunId can be an older run.
          : await retiredOpeningReset(db, run, acquired, pin, pin.failedStartId ?? run.retryOfRunId ?? context.previousRunId, folder);
        if (reset) {
          delete context.preTurnRetrySession;
          Object.assign(context, freshAfterUnfinishedRun(context)); // Nobody asked for it: the turn is only not saved.
          if (reset === "missing") context.unsavedOwnerHandoffRunId = run.id;
          preparedSession = await prepareSession();
        }
      }
      // Fork: this start left a sandbox that never gave out its last answered turn. When the conversation begins anew, the task says why.
      if (parseObject(acquired?.metadata?.sandboxLeaseAcquisition).lastAnswerUnsaved === true && !run.nativeSessionId) context.unsavedOwnerHandoffRunId = run.id;
      // Fork: the sandbox is destroyed and no save of its conversation opens (environment-runtime.ts). The task says so.
      if (acquired?.metadata?.savedConversationLost === run.id && !run.nativeSessionId && !context.requireSameSession) {
        delete context.preTurnRetrySession;
        freshAskedFor(context);
        context.savedConversationLostRunId = run.id;
        preparedSession = await prepareSession();
      }
      // Fork: a new conversation was asked for only because the turn before never ended. When its sandbox is this one and started
      // again in the middle of it, the conversation goes on from its last saved turn. Every check of the session is made again.
      const cutSessionId = readNonEmptyString(taskSessionDecodedParams?.sessionId);
      const lastSaved = acquired && !run.nativeSessionId && issueId && cutSessionId && selectedEnvironmentForConfig
        ? await import("./native-runtime/last-saved-turn.fork.js") : null;
      if (lastSaved && acquired && issueId && cutSessionId && selectedEnvironmentForConfig && (context.forceFreshSession === true || context.previousRunId || run.retryOfRunId
          || await lastSaved.turnBeforeWantsALook(db, { companyId: agent.companyId, agentId: agent.id, issueId, runId: run.id, providerLeaseId: acquired.providerLeaseId }))) {
        const { crashedTurn, goOnFromCrashedTurn } = lastSaved;
        const session = { companyId: agent.companyId, agentId: agent.id, issueId, sessionId: cutSessionId, runId: run.id };
        const { signal } = executionControl.controller;
        const back = await crashedTurn(db, { ...session, context, lease: acquired, environment: selectedEnvironmentForConfig, target: preparedWorkspace.executionTarget, signal,
          inspect: environmentRuntime.inspectRunLeaseAllocation?.bind(environmentRuntime) }).catch(err => {
          signal.throwIfAborted();
          logger.warn({ ...boundedErrorFields(err), runId: run.id }, "could not tell whether the last turn's sandbox stopped in the middle of it");
          return null;
        });
        if (context.requireSameSession) {
          // The server's own start after a crash keeps its exact session. When the start that fell had gone back, this one goes back to the same place.
          if (back && typeof back !== "string" && preparedSession.taskResumeSessionId === cutSessionId && !context.preTurnRetrySession)
            await goOnFromCrashedTurn(db, session, back);
        } else if (back) {
          delete context.preTurnRetrySession;
          delete context.forceFreshSession;
          const { unsavedOwnerHandoffRunId } = context;
          delete context.unsavedOwnerHandoffRunId;
          if (back !== "given_up") preparedSession = await prepareSession();
          if (back === "given_up" || context.forceFreshSession || preparedSession.resetTaskSession || back !== "again" && !await goOnFromCrashedTurn(db, session, back)) {
            // The turn that is given up is in no save: the task's page says so.
            Object.assign(context, { forceFreshSession: true, unsavedOwnerHandoffRunId: unsavedOwnerHandoffRunId ?? (back === "given_up" ? run.id : undefined) });
            preparedSession = await prepareSession();
          }
        }
      }
      // Fork: the run before was a start that a person's Stop ended. The conversation goes on only from a sandbox that shows it whole.
      const openedSessionId = readNonEmptyString(taskSessionDecodedParams?.sessionId);
      if (acquired && issueId && openedSessionId && !run.nativeSessionId && !context.requireSameSession && !context.forceFreshSession) {
        const { sandboxKeptConversation } = await import("./native-runtime/stopped-start-sandbox.fork.js");
        if (await sandboxKeptConversation(db, { companyId: agent.companyId, agentId: agent.id, issueId, runId: run.id, sessionId: openedSessionId,
          createdAt: run.createdAt, target: preparedWorkspace.executionTarget, signal: executionControl.controller.signal }).catch(err => {
          executionControl.controller.signal.throwIfAborted();
          logger.warn({ ...boundedErrorFields(err), runId: run.id }, "could not tell whether the sandbox kept the conversation behind a stopped start");
          return null;
        }) === false) {
          delete context.preTurnRetrySession;
          freshByServer = true;
          freshAskedFor(context);
          preparedSession = await prepareSession();
        }
      }
      const { sessionConfigMetadata, configuredModel, resetTaskSession, sessionResetReason, taskSessionForRun, getFreshSessionHandoff, previousSessionParams } = preparedSession;
      const {
        resolvedWorkspace,
        hostExecutionWorkspaceConfig,
        skipHostProvision,
        latestWorkspaceConfigMetadata,
        workspaceConfigFreshness,
        workspaceOperationRecorder,
        executionWorkspace,
        reusedExecutionWorkspace,
        resolvedWorkspaceReusePolicy,
        persistedExecutionWorkspace,
        projectRepositoryPaths,
        environmentAcquireStartedAtMs,
        selectedEnvironment,
        activeEnvironmentLease,
        realizationResult,
        environmentRealizeEndedAtMs,
        workspaceRealization,
        executionTarget,
        workspaceRestoreSource,
      } = preparedWorkspace;
      if (
        agent.adapterType === "paperclip_runner" &&
        executionTarget?.kind === "remote" &&
        executionTarget.transport === "sandbox" &&
        executionTarget.runnerTask &&
        executionTarget.sandboxLeaseAcquisition?.outcome === "created" &&
        typeof executionTarget.sandboxLeaseAcquisition.providerLeaseId === "string" &&
        executionTarget.sandboxLeaseAcquisition.providerLeaseId.length > 0 &&
        !activeEnvironmentLease?.pluginTaskDescription &&
        !runOptions.nativeRestartRecovery &&
        !runOptions.nativeLeaseOwner &&
        !readNativeReviewAssignmentContext(context)
      ) {
        const prefetchedTaskId = executionTarget.sandboxLeaseAcquisition.providerLeaseId;
        const runnerTask = executionTarget.runnerTask;
        prefetchPluginTaskDescriptionForRun(
          run.id,
          prefetchedTaskId,
          Promise.resolve()
            .then(() => runnerTask({ kind: "describe" }))
            .then((result) =>
              result && typeof result === "object" && (result as { kind?: unknown }).kind === "description"
                ? (result as PluginTaskDescription)
                : undefined,
            )
            .catch(() => undefined),
        );
      }
      fenceExecutionTarget = executionTarget;
      const preparedAgentFilesConfig = selectedEnvironment?.driver === "sandbox" ? parseObject(selectedEnvironment.config) : {};
      const instructionsTarget = executionTarget?.kind === "remote" && executionTarget.transport === "sandbox"
        && typeof preparedAgentFilesConfig.from === "string" && preparedAgentFilesConfig.from.trim()
        && preparedAgentFilesConfig.from.trim() === preparedAgentFilesConfig.preparedAgentDirectorySnapshot
        ? { ...executionTarget, preparedAgentDirectoryQualified: true }
        : executionTarget;
      const preparedInstructions = instructionWorkingCopy = createHeartbeatInstructionWorkingCopy({
        observabilityCompatibilityKey: observability?.compatibilityKey,
        db, instructionCopies, readRun: () => run!, agent, context,
        session: { taskSession, taskSessionForRun, taskResumeSessionId: preparedSession.taskResumeSessionId, sessionConfigMetadata },
        workspace: { executionTarget: instructionsTarget, executionWorkspace, persistedExecutionWorkspace },
        appendRunEvent,
      });
      if (managedAiRuntime && aiBinding) {
        try {
          await assertManagedAiProjectAuth({ ...resolvedConfig, cwd: executionWorkspace.cwd }, aiBinding.provider, executionTarget, {
            deferRunnerTaskCapabilityCheck: agent.adapterType === "paperclip_runner" && !runOptions.nativeRestartRecovery,
          });
        } catch (error) {
          throw classifyManagedProjectAuthFailure(error, agent.id);
        }
      }
      const remoteExecution = realizationResult.remoteExecution;
      if (nativeChatWorkspaceScope && materializeNativeChatWorktree) {
        nativeChatExpectedCwd = nativeChatWorkspaceCwd(nativeChatWorkspaceScope, persistedExecutionWorkspace, true);
      }
      if (
        nativeChatWorkspaceScope &&
        (executionTarget?.kind === "remote" ||
          path.resolve(executionWorkspace.cwd) !== nativeChatExpectedCwd)
      ) {
        throw new ConfigurationIncompleteFailure(
          "External chat workspace realization did not preserve this task's isolated filesystem. Repair its workspace before retrying.",
          {
            configurationIncomplete: {
              reason: "native_chat_workspace_realization_mismatch",
              issueId,
            },
          },
        );
      }
      const dispatchResolvedInteractionContinuationAfterAdmission = async <T>(
        dispatch: (markDispatchStarted: () => void, answers?: string) => Promise<T>,
        reservation: { id: string; reused: boolean },
      ): Promise<
        { dispatched: true; resultPromise: Promise<T> } | { dispatched: false }
      > => {
        // Recheck after preparation. The final locked gate commits a dispatch
        // claim before entering adapter bootstrap or contacting a provider.
        let chatGateResult: PromiseSettledResult<typeof run | null>;
        let repairBlockResult: PromiseSettledResult<string | null>;
        if (!needsFailedChatRetryAuthorization) {
          const [leaseCheckResult, gateRes, repairRes] = await measureRunPhase("execution.dispatch_gate", () =>
            Promise.allSettled([
              authorizeFailedChatRetryExecution("dispatching"),
              withChatControlRecoveryGate(
                run,
                "dispatch",
                async () => run,
                Boolean(
                  runOptions.nativeLeaseOwner || runOptions.nativeRestartRecovery,
                ),
              ),
              parseObject(context.legacyDispositionEpisode).id
                ? recovery.legacyRepairDispatchBlock(run.id)
                : Promise.resolve(null),
            ]),
          );
          if (leaseCheckResult.status === "rejected") throw leaseCheckResult.reason;
          chatGateResult = gateRes;
          repairBlockResult = repairRes;
        } else {
          await authorizeFailedChatRetryExecution("dispatching");
          [chatGateResult, repairBlockResult] = await measureRunPhase("execution.dispatch_gate", () =>
            Promise.allSettled([
              withChatControlRecoveryGate(
                run,
                "dispatch",
                async () => run,
                Boolean(
                  runOptions.nativeLeaseOwner || runOptions.nativeRestartRecovery,
                ),
              ),
              parseObject(context.legacyDispositionEpisode).id
                ? recovery.legacyRepairDispatchBlock(run.id)
                : Promise.resolve(null),
            ]),
          );
        }
        if (chatGateResult.status === "rejected") throw chatGateResult.reason;
        if (!chatGateResult.value) return { dispatched: false };
        if (repairBlockResult.status === "rejected") throw repairBlockResult.reason;
        const repairBlock = repairBlockResult.value;
        if (repairBlock) {
          const cancelled = await setRunStatusIfRunning(run.id, "cancelled", {
            finishedAt: new Date(), errorCode: "legacy_disposition_repair_suppressed",
            error: `Disposition repair suppressed: ${repairBlock}`,
          });
          if (cancelled.updated) {
            await setWakeupStatus(run.wakeupRequestId, "skipped", { finishedAt: new Date(), error: repairBlock });
            await releaseIssueExecutionAndPromote(cancelled.run!, { suppressImmediateRecovery: true });
            await finalizeAgentStatus(run.agentId, "cancelled");
          }
          return { dispatched: false };
        }
        const enforceContinuationOwnership = Boolean(issueId && (saved || automaticCrash || removal || isFailedChatRunRetry || isResolvedInteractionContinuationWakeContext(context) ||
          typeof context.workspaceReconstructionActionId === "string" ||
          ["native_safe_replacement", "native_provider_overloaded", "native_environment_blocker", "native_agent_blocker_continuation",
            "native_resume_refused_continuation", "pi_tool_call_limit_reached"].includes(run.scheduledRetryReason ?? "")
          || context.livenessContinuationReason === "pi_tool_call_limit_reached"));
        if (issueId && enforceContinuationOwnership) {
          await options.beforeResolvedInteractionContinuationDispatchCheck?.({ runId: run.id, issueId });
          await options.afterResolvedInteractionContinuationDispatchCheck?.({ runId: run.id, issueId });
        }
        const gate = await runDispatch.dispatchResolvedInteractionIfCurrent({
          runId: run.id,
          companyId: run.companyId,
          expectedStatus: "running",
          reservationId: reservation.id,
          enforceContinuationOwnership,
          // Every dispatch re-checks the configuration and secrets it consumed
          // under the final ownership lock. A rotation supersedes (the same wake
          // is prepared again); a revocation blocks with its named error.
          configurationFence: executionConfiguration.assertConfigurationCurrent,
          ...(runOptions.nativeLeaseOwner ? { recoveryLeaseOwner: runOptions.nativeLeaseOwner } : {}),
          // The gate persists admission under the ownership lock, then invokes
          // this callback after commit so provider I/O holds no accounting lock.
          dispatch,
        });

        if (gate.dispatched) return gate;
        if ("admissionBlockReason" in gate) throw conflict(gate.admissionBlockReason);
        if (gate.cancellation.outcome === "cancelled") {
          applyRunDispatchPostCommitEffects(
            gate.cancellation.postCommitEffects,
          );
        }
        return { dispatched: false };
      };
      // A recovery whose reattach claim named a Runner that proved gone after the gate launches a
      // replacement with the environment resolved above. It never launches unchecked: the same fence
      // runs again under the final ownership locks first. A refusal fails like the gate's own refusal.
      const admitReplacementRunnerLaunch = async (fresh = false) => {
        const admission = await runDispatch.admitReplacementRunnerLaunch({
          runId: run.id, companyId: run.companyId, expectedStatus: "running",
          enforceContinuationOwnership: automaticCrash || Boolean(saved),
          configurationFence: executionConfiguration.assertReplacementLaunchCurrent,
          ...(runOptions.nativeLeaseOwner ? { recoveryLeaseOwner: runOptions.nativeLeaseOwner } : {}),
        });
        // Fork: a Stop recorded since the gate ends a fresh launch as that Stop, and input that came first withdraws the run: neither is a failure of the run.
        // A Stop only where no Runner was asked for yet: a run that had asked for one (its warm Runner had closed) fails as before, and its executor gives its claim back.
        if (!admission.admitted) throw admission.withdrawn
          || (fresh && admission.stopped && await nativeRunAskedForNoRunner(db, { companyId: run.companyId, runId: run.id }))
          ? new NativeCancellationPendingRecoveryError() : conflict(admission.reason);
      };
      // A fresh Runner gets the environment only after the gate, once its box is up (seconds on a stopped box).
      // Run the same fence again just before it is spawned: a change committed since the gate supersedes
      // the launch, so no Runner ever starts with a value that has already been replaced. Only the first
      // launch proves no provider work: a later same-run attempt that is refused fails instead.
      let freshRunnerLaunches = 0;
      const admitFreshRunnerLaunch = runOptions.nativeLeaseOwner || runOptions.nativeRestartRecovery ? undefined : async () => {
        const first = freshRunnerLaunches++ === 0;
        try {
          await admitReplacementRunnerLaunch(true);
        } catch (error) {
          throw error instanceof ConfigurationSupersededFailure && first ? new ConfigurationSupersededFailure({ beforeRunnerLaunch: true }) : error;
        }
      };
      const dispatchResolvedInteractionContinuationWithAtomicGate = async <T>(
        dispatch: (markDispatchStarted: () => void, answers?: string) => Promise<T>,
      ) => {
        const relinquished = async () => runOptions.nativeLeaseOwner !== undefined && await nativeRecoveryClaimRelinquished({
          db, companyId: run.companyId, runId: run.id, leaseOwner: runOptions.nativeLeaseOwner });
        // Admission can wait for accounting locks. Finish that wait before the
        // final ownership gate, whose callback must enter the adapter directly.
        const reservation = await measureRunPhase("execution.budget_reservation", () =>
          reserveRunBudget(db, run.companyId, run.id,
            readNonEmptyString(runLedgerScope.projectId), runLedgerScope, runOptions.nativeLeaseOwner, run.agentId))
          .catch(async (error: unknown) => { throw await relinquished() ? new NativeControllerDetachedForRestartError() : error; });
        crashPoint("budget.reservation.after_hold_before_dispatch");
        let entered = false, handedOff = false, superseded = false;
        try {
          return await dispatchResolvedInteractionContinuationAfterAdmission((markDispatchStarted, answers) => {
            entered = true;
            dispatchGateEntered = true;
            return dispatch(markDispatchStarted, answers);
          }, reservation);
        } catch (error) {
          superseded = error instanceof ConfigurationSupersededFailure;
          if (!entered && await relinquished()) {
            handedOff = true;
            throw new NativeControllerDetachedForRestartError();
          }
          throw error;
        } finally {
          if (!entered && !reservation.reused && !handedOff && !superseded) {
            await db.update(heartbeatRuns).set({ costAccountingPending: true,
              usageJson: sql`coalesce(${heartbeatRuns.usageJson}, '{}'::jsonb) || '{"accountingProviderWorkStarted":false}'::jsonb`,
            }).where(and(eq(heartbeatRuns.id, run.id), isNull(heartbeatRuns.costAccountedAt)));
            await accountRunCost(db, run.id, budgetHooks).catch((err) => {
              logger.warn({ err, runId: run.id }, "Undispatched reservation release remains pending");
            });
          }
        }
      };
      if (!executionTarget || executionTarget.kind === "local") {
        try {
          runScratch = await prepareHeartbeatRunScratch({
            companyId: agent.companyId,
            agentId: agent.id,
            runId: run.id,
            issueId: issueRef?.id ?? null,
            issueIdentifier: issueRef?.identifier ?? null,
          });
          const existingRuntimeEnv = parseObject(runtimeConfig.env);
          const scratchEnv = buildHeartbeatRunScratchEnv(
            existingRuntimeEnv,
            runScratch,
          );
          runtimeConfig = {
            ...runtimeConfig,
            env: {
              ...existingRuntimeEnv,
              ...scratchEnv.env,
            },
          };
          context.paperclipScratch = {
            type: "heartbeat_run",
            dir: runScratch.dir,
            cleanupPolicy: "terminal_run",
            marker: HEARTBEAT_RUN_SCRATCH_MARKER,
            tempKeysApplied: scratchEnv.tempKeysApplied,
          };
        } catch (scratchPrepareError) {
          runScratch = null;
          delete context.paperclipScratch;
          logger.warn(
            {
              err: scratchPrepareError,
              runId: run.id,
              issueId,
              agentId: agent.id,
            },
            "failed to prepare heartbeat run scratch directory; continuing without scratch env",
          );
        }
      } else {
        delete context.paperclipScratch;
      }
      const freshManagedPiSandboxStart = !previousSessionParams && !run.nativeSessionId && !taskSessionForRun?.lastRunId
        && !runOptions.nativeLeaseOwner && !runOptions.nativeRestartRecovery
        && executionTarget?.kind === "remote" && executionTarget.transport === "sandbox"
        && executionTarget.sandboxLeaseAcquisition?.outcome === "created"
        && !executionTarget.sandboxLeaseAcquisition.restoredFromSnapshotAt
        && !executionTarget.sandboxLeaseAcquisition.handledProcessRestartKey;
      const warmManagedPiSandboxReturn = !useHostGitHub && !providerApiPlacement
        && !runOptions.nativeLeaseOwner && !runOptions.nativeRestartRecovery && !runOptions.portablePreparationLeaseId
        && !run.retryOfRunId && !isFailedChatRunRetry
        && executionTarget?.kind === "remote" && executionTarget.transport === "sandbox" && !!executionTarget.runner
        && !executionTarget.sandboxLeaseAcquisition?.restoredFromSnapshotAt
        && !executionTarget.sandboxLeaseAcquisition?.rebootedAt
        && Boolean(warmReturnPreparationProcess(executionTarget, agent.companyId, agent.id, taskSessionForRun?.lastRunId));
      let probeElisionRuntime: ReturnType<typeof resolveHeartbeatNativeRuntimeMode> | null = null;
      if (freshManagedPiSandboxStart || warmManagedPiSandboxReturn) {
        try {
          // This optional decision uses the run's persisted selection. The authoritative runtime
          // resolver runs again after the agent is marked running; probe elision never blocks a run.
          probeElisionRuntime = resolveHeartbeatNativeRuntimeMode({
            persisted: run,
            enabled: resolvedInstanceSettings.experimental.enableNativeRunner === true,
            museEnabled: (isOwnComputerAgent(agent) ? resolvedInstanceSettings.experimental.enableOwnComputer : resolvedInstanceSettings.experimental.enableMuse) === true,
            grokEnabled: resolvedInstanceSettings.experimental.enableGrokBot === true,
            dotEnabled: resolvedInstanceSettings.experimental.enableOpenAiDot === true,
            runtimeConfig: agent.runtimeConfig,
            adapterConfig: agent.adapterConfig,
            // Model the state accepted by the atomic execution-start invokability gate.
            agent: { id: agent.id, companyId: agent.companyId, status: "running", adapterType: agent.adapterType },
            issue: issueRef,
            target: executionTarget,
            workspaceId: persistedExecutionWorkspace?.id ?? null,
          });
        } catch {
          // Probe elision is an optimization; an ineligible early resolution keeps the normal probe.
        }
      }
      // This reads only the already-loaded environment config; it never probes the sandbox.
      const launcherTemplatesQualified = selectedEnvironment?.driver === "sandbox"
        && hasQualifiedGitHubLauncherTemplates(selectedEnvironment?.config);
      const launcherTarget = executionTarget?.kind === "remote" && executionTarget.transport === "sandbox"
        && launcherTemplatesQualified
        ? {
            ...executionTarget,
            githubLauncherTemplatesQualified: true,
            onGitHubLauncherTemplateFallback: async () => {
              await appendRunEvent(run, {
                eventType: "lifecycle", stream: "system", level: "warn",
                message: "Prepared GitHub launcher template was unavailable or invalid; using the full launcher staging batch.",
                payload: { code: "github_launcher_template_fallback", environmentId: selectedEnvironment?.id ?? null },
              }).catch((error) => logger.warn({ err: error, runId: run.id }, "Could not record GitHub launcher template fallback"));
            },
          }
        : executionTarget;
      const gitExecutionEnv = await timePreparation("github_environment", () => prepareGitHubExecutionEnvironment({
        target: executionTarget,
        cwd: executionWorkspace.cwd,
        env: Object.fromEntries(
          Object.entries(parseObject(runtimeConfig.env)).filter(
            (entry): entry is [string, string] => typeof entry[1] === "string",
          ),
        ),
        hostCredentials: useHostGitHub,
        // Direct managed Pi uses the sandbox's OS boundary, not Codex's extra Git/network roots.
        // The warm process hint only bounds this optimization; attach still verifies live authority.
        skipExecutionTargetContextProbe: agent.adapterType === "paperclip_runner"
          && probeElisionRuntime?.kind === "native"
          && probeElisionRuntime.profile.backend === "pi_rpc",
        // Networking is a controller-owned trust decision, independent of
        // whether GitHub is configured or a credential can be acquired.
        networkAccess:
          trustPreset.kind === "standard" &&
          process.env.PAPERCLIP_RUNNER_NETWORK_ACCESS !== "disabled",
      }));
      runtimeConfig = { ...runtimeConfig, env: gitExecutionEnv };
      for (const key of MANAGED_GITHUB_TOKEN_KEYS) secretKeys.add(key);
      context.githubAuthenticationMode = useHostGitHub ? "host" : "managed";
      if (!useHostGitHub && !providerApiPlacement) {
        const githubLaunchers = await timePreparation("github_launchers", () => prepareHeartbeatGitHubLaunchers({
          native: agent.adapterType === "paperclip_runner",
          githubConfigured: githubSelection.configured,
          warmProcess: warmReturnPreparationProcess(executionTarget, agent.companyId, agent.id, taskSessionForRun?.lastRunId),
          agentId: agent.id,
          runId: run.id,
          target: launcherTarget,
          cwd: executionWorkspace.cwd,
          env: gitExecutionEnv,
          brokerUrl: configuredPaperclipApiBaseUrl() ?? "",
          createBrokerToken: () => createRuntimeToolsToken({
            agentId: agent.id,
            companyId: agent.companyId,
            runId: run.id,
            responsibleUserId: responsibleUserId ?? "",
            scope: "github_credentials",
          })?.token ?? "",
        }));
        githubLauncherLocation = githubLaunchers.cleanupLocation;
        runtimeConfig = { ...runtimeConfig, env: githubLaunchers.env };
        secretKeys.add("PAPERCLIP_GITHUB_BROKER_TOKEN");
      }
      context.paperclipEnvironment = selectedEnvironment && activeEnvironmentLease ? {
        id: selectedEnvironment.id,
        name: selectedEnvironment.name,
        driver: selectedEnvironment.driver,
        leaseId: activeEnvironmentLease.lease.id,
        workspaceRealization,
        sandboxLeaseAcquisition:
          activeEnvironmentLease.lease.metadata?.sandboxLeaseAcquisition ??
          null,
        ...(typeof activeEnvironmentLease.lease.metadata?.remoteCwd === "string"
          ? {
              remoteCwd: activeEnvironmentLease.lease.metadata.remoteCwd,
              host:
                typeof activeEnvironmentLease.lease.metadata?.host === "string"
                  ? activeEnvironmentLease.lease.metadata.host
                  : undefined,
              port:
                typeof activeEnvironmentLease.lease.metadata?.port === "number"
                  ? activeEnvironmentLease.lease.metadata.port
                  : undefined,
              username:
                typeof activeEnvironmentLease.lease.metadata?.username ===
                "string"
                  ? activeEnvironmentLease.lease.metadata.username
                  : undefined,
            }
          : {}),
      } : { placement: providerApiPlacement };
      const runtimeSessionResolution = resolveRuntimeSessionParamsForWorkspace({
        agentId: agent.id,
        previousSessionParams,
        resolvedWorkspace: {
          ...resolvedWorkspace,
          cwd: executionWorkspace.cwd,
        },
      });
      const runtimeSessionParams = runtimeSessionResolution.sessionParams;
      const runtimeWorkspaceWarnings = [
        ...resolvedWorkspace.warnings,
        ...executionWorkspace.warnings,
        ...(runtimeSessionResolution.warning
          ? [runtimeSessionResolution.warning]
          : []),
        ...(requestedShouldReuseExisting &&
        workspaceConfigFreshness.reasons.length > 0
          ? [
              `Execution workspace reuse freshness action "${workspaceConfigFreshness.action}" because ${workspaceConfigFreshness.reasons.join("; ")}.`,
            ]
          : []),
        ...(resetTaskSession && sessionResetReason
          ? [
              taskKey
                ? `Skipping saved session resume for task "${taskKey}" because ${sessionResetReason}.`
                : `Skipping saved session resume because ${sessionResetReason}.`,
            ]
          : []),
      ];
      context.paperclipWorkspace = {
        cwd: executionWorkspace.cwd,
        source: executionWorkspace.source,
        mode: effectiveExecutionWorkspaceMode,
        strategy: executionWorkspace.strategy,
        projectId: executionWorkspace.projectId,
        workspaceId: executionWorkspace.workspaceId,
        repoUrl: executionWorkspace.repoUrl,
        repoRef: executionWorkspace.repoRef,
        branchName: executionWorkspace.branchName,
        worktreePath: executionWorkspace.worktreePath,
        realization: workspaceRealization,
        agentHome: await (async () => {
          const home = resolveDefaultAgentWorkspaceDir(agent.id);
          await fs.mkdir(home, { recursive: true });
          return home;
        })(),
      };
      context.paperclipWorkspaces = buildRunWorkspaceHints(resolvedWorkspace);
      // Ours: context prepared through the responsible person's own access (a referenced project's workspace, a skill
      // shared with some projects only) marks the run, so its conversation never continues for another person.
      await recordPreparedPersonScopedContext(db, { companyId: agent.companyId, runId: run.id,
        skillKeys: runtimeSkillEntries.map(entry => entry.key),
        referencedProjectIds: [...(resolvedWorkspace.runnerTaskProjectIds ?? []), ...resolvedWorkspace.additionalWorkspaces.map(additional => additional.projectId)]
          .filter(id => id !== resolvedWorkspace.projectId) });
      // Emit exactly one requested-vs-synced observability line for the referenced-project set. A run
      // with no referenced project stays silent, so this adds no noise to the anchor-only default. The
      // per-drop human warning already rides `runtimeWorkspaceWarnings`; this line carries the counts
      // and the per-failure reason for a partial sync.
      const referencedProjectObservability =
        buildReferencedProjectRunObservability({
          syncedProjectIds: resolvedWorkspace.runnerTaskProjectIds?.filter(id => id !== resolvedWorkspace.projectId) ?? resolvedWorkspace.additionalWorkspaces.map(
            (additional) => additional.projectId,
          ),
          failures: resolvedWorkspace.referencedProjectFailures,
        });
      if (referencedProjectObservability.referenced_projects_requested > 0) {
        logger.info(
          {
            runId: run.id,
            companyId: agent.companyId,
            issueId: issueRef?.id ?? null,
            ...referencedProjectObservability,
          },
          "run referenced-project sync",
        );
      }
      // The wake payload is built before the execution workspace is resolved, so
      // attach the branch pin here; the shared wake-prompt renderer surfaces it as
      // a one-time "stay on this branch" hint on non-resumed sessions.
      if (executionWorkspace.branchName) {
        const wakePayloadForWorkspace = parseObject(
          context[PAPERCLIP_WAKE_PAYLOAD_KEY],
        );
        context[PAPERCLIP_WAKE_PAYLOAD_KEY] = {
          ...wakePayloadForWorkspace,
          executionWorkspace: { branchName: executionWorkspace.branchName },
        };
      }
      prepareHeartbeatRuntimeServiceIntents({ hostExecutionWorkspaceConfig, context, trustPreset });
      if (
        !issueContext && executionWorkspace.projectId &&
        !readNonEmptyString(context.projectId)
      ) {
        context.projectId = executionWorkspace.projectId;
      }
      const {
        previousSessionDisplayId, runtimeSessionParamsForAdapter, runtimeForAdapter, configFreshnessResultMetadata, sessionCompaction,
      } = await resolveHeartbeatAdapterSession({
        agent,
        task: { context, taskKey, issueId, continuationSummary, executionContinuation },
        session: { runtime, taskSession, sessionCodec, explicitResumeSessionDisplayId, runtimeSessionParams, managedAiRuntime, prepared: preparedSession },
        workspace: {
          latestWorkspaceConfigMetadata, workspaceConfigFreshness, reusedExecutionWorkspace, resolvedWorkspaceReusePolicy,
          persistedExecutionWorkspace, runtimeWorkspaceWarnings, requestedShouldReuseExisting, workspaceReuseRequest,
        },
        evaluateSessionCompaction,
      });

      const runOutput = createHeartbeatRunOutput(db, {
        run, runId, issueId, runLogStore, identityRedactor, secretKeys,
        appendRunEvent, appendRunEventBatch, getCurrentUserRedactionOptions,
        assertWriterAuthority: createRunLogWriterAuthority(db, run, runOptions.nativeLeaseOwner),
        runtimeLogSecretValues: observabilitySecretValues(observability),
        deferNativeLogRecovery: runOptions.nativeRestartRecovery?.kind === "reattach_remote_runner",
        signal: executionControl.controller.signal,
      });
      const goalCheckpointSession: {
        current: {
          params: Record<string, unknown>;
          displayId: string;
        } | null;
      } = { current: null };
      try {
        const startedAt = run.startedAt ?? new Date();
        const startContext = await preparedContextSnapshot(db, context, { companyId: agent.companyId, issueId, runId: run.id, providerExcerpts });
        // Overlap run-row start persistence with the Pause Durability conditional agent gate
        // (atomic UPDATE on agents; 0 rows => abort). Settle both before throwing or cancelling
        // so cleanup never races an in-flight write.
        const [runStartResult, agentStartResult] = await timePreparation("execution_start", () =>
          Promise.allSettled([
            db
              .update(heartbeatRuns)
              .set({
                startedAt,
                sessionIdBefore:
                  runtimeForAdapter.sessionDisplayId ?? runtimeForAdapter.sessionId,
                contextSnapshot: runContextWithRedactionHistory(startContext),
                updatedAt: new Date(),
              })
              .where(eq(heartbeatRuns.id, run.id))
              .returning()
              .then((rows) => rows[0] ?? null),
            db
              .update(agents)
              .set({ status: "running", updatedAt: new Date() })
              .where(
                and(
                  eq(agents.id, agent.id),
                  notInArray(agents.status, [...DIRECT_NON_INVOKABLE_STATUSES]),
                  eq(agents.lifecycleState, "ready"),
                ),
              )
              .returning()
              .then((rows) => rows[0] ?? null),
          ]),
        );
        if (runStartResult.status === "rejected") throw runStartResult.reason;
        if (agentStartResult.status === "rejected") throw agentStartResult.reason;
        if (runStartResult.value) run = runStartResult.value;
        const runningAgent = agentStartResult.value;

        if (!runningAgent) {
          logger.warn(
            { agentId: agent.id, runId: run.id, previousStatus: agent.status },
            "execution-start aborted: agent not invokable",
          );
          const abortReason =
            "Cancelled: agent not invokable at execution-start";
          await setRunStatus(run.id, "cancelled", {
            finishedAt: new Date(),
            error: abortReason,
            errorCode: "agent_not_invokable",
            ...(agent
              ? {
                  resultJson: mergeRunStopMetadataForAgent(agent, "cancelled", {
                    resultJson: parseObject(run.resultJson),
                    errorCode: "agent_not_invokable",
                    errorMessage: abortReason,
                  }),
                }
              : {}),
          });
          await setWakeupStatus(run.wakeupRequestId, "cancelled", {
            finishedAt: new Date(),
            error: abortReason,
          });
          await releaseIssueExecutionAndPromote(run);
          return;
        }

        publishLiveEvent({
          companyId: runningAgent.companyId,
          type: "agent.status",
          payload: {
            agentId: runningAgent.id,
            status: runningAgent.status,
            outcome: "running",
          },
        });

        const currentRun = run;
        const adapterEnv = Object.fromEntries(
          Object.entries(parseObject(runtimeConfig.env)).filter(
            (entry): entry is [string, string] =>
              typeof entry[0] === "string" && typeof entry[1] === "string",
          ),
        );
        const adapter = getServerAdapter(agent.adapterType);
        const durableGoalControlRun =
          readNonEmptyString(context.goalControlRequestId) !== null ||
          context.resumeSessionGoalHeartbeat === true;
        // Compaction resumes a runner session; a direct adapter would run it as a prompt.
        if (isContextCompactionRun(context) && agent.adapterType !== "paperclip_runner") {
          throw new Error("context_compaction_requires_paperclip_runner");
        }
        // Goals must use the selected durable runner, never silently convert a
        // direct adapter or let an old goal-control wake become a normal prompt.
        if (durableGoalControlRun && agent.adapterType !== "paperclip_runner") {
          const requestId = readNonEmptyString(context.goalControlRequestId);
          if (issueRef && requestId) {
            await failRunnerGoalAction(
              db,
              {
                companyId: run.companyId,
                issueId: issueRef.id,
                agentId: agent.id,
                adapterType: agent.adapterType,
              },
              requestId,
              "direct_adapter_goal_controller_unavailable",
            );
          }
          throw new Error("direct_adapter_goal_controller_unavailable");
        }
        // Runtime selection is immutable once persisted. In particular, turning the instance flag
        // off prevents new native runs without changing the recovery path for an already-native run.
        const nativeRuntimeResolution = resolveHeartbeatNativeRuntimeMode({
          persisted: run,
          enabled:
            resolvedInstanceSettings.experimental.enableNativeRunner === true,
          museEnabled: (isOwnComputerAgent(agent) ? resolvedInstanceSettings.experimental.enableOwnComputer : resolvedInstanceSettings.experimental.enableMuse) === true,
          grokEnabled: resolvedInstanceSettings.experimental.enableGrokBot === true,
          dotEnabled: resolvedInstanceSettings.experimental.enableOpenAiDot === true,
          runtimeConfig: agent.runtimeConfig,
          adapterConfig: agent.adapterConfig,
          agent: {
            id: agent.id,
            companyId: agent.companyId,
            status: runningAgent.status,
            adapterType: agent.adapterType,
          },
          issue: issueRef,
          target: executionTarget,
          workspaceId: persistedExecutionWorkspace?.id ?? null,
        });
        // Routing may also replace the configured provider during preparation.
        if ((context.requireSameSession === true || context.preTurnRetrySession != null) && (nativeRuntimeResolution.kind !== "native" ||
            nativeRuntimeResolution.profile.backend !== (context.requireSameSession === true ? "pi_rpc" : parseObject(context.preTurnRetrySession).driverKind))) {
          throw new StaleExecutionContinuationError("continuation_provider_changed");
        }
        const hasInstructionFilesystem = nativeRuntimeResolution.kind !== "native"
          ? adapter.supportsInstructionsBundle === true
          : nativeRuntimeHasInstructionFilesystem(nativeRuntimeResolution.profile.backend);
        // Fork: another runtime has no conversation in common with a refused turn (refused-conversation.fork.ts refusedTurnGoesOn).
        if (nativeRuntimeResolution.kind !== "native" && parseObject(context.paperclipWake).finishedCalls) context.paperclipWake = { ...parseObject(context.paperclipWake), finishedCalls: null };
        // Both the log and runtime services must see values stored before the start wave.
        await registerStoredRunProtectedText(db, currentRun.companyId, currentRun.id);
        const runStartWavePromise = Promise.allSettled([
          timePreparation("execution_start", () => appendRunEvent(currentRun, {
            eventType: "lifecycle",
            stream: "system",
            level: "info",
            message: "run started",
          })),
          timePreparation("run_output", () => runOutput.begin(currentRun)),
          timePreparation("workspace_validation", () => assertGitSensitiveAdapterWorkspaceValid({
            adapterType: agent.adapterType,
            agentId: agent.id,
            issue: issueRef
              ? {
                  id: issueRef.id,
                  identifier: issueRef.identifier,
                  projectId: issueRef.projectId,
                  projectWorkspaceId: issueRef.projectWorkspaceId,
                }
              : null,
            resolvedWorkspace,
            executionWorkspace,
            persistedExecutionWorkspace,
            executionTarget,
            environmentDriver: selectedEnvironment?.driver ?? "provider_api",
            leaseMetadata: activeEnvironmentLease?.lease.metadata ?? {},
          })),
        ]);
        let settledRunStartOutput: Awaited<ReturnType<typeof runOutput.begin>> | null = null;
        let runStartFinalizedPromise: Promise<Awaited<ReturnType<typeof runOutput.begin>>> | null = null;
        const ensureRunStartReady = () =>
          (runStartFinalizedPromise ??= (async () => {
            const [runStartedEventResult, runOutputBeginResult, workspaceValidationResult] = await runStartWavePromise;
            if (runStartedEventResult.status === "rejected") throw runStartedEventResult.reason;
            if (runOutputBeginResult.status === "rejected") throw runOutputBeginResult.reason;
            const output = runOutputBeginResult.value;
            if (runScopedMentionedSkillKeys.length > 0) {
              await output.onLog(
                "stdout",
                `[paperclip] Enabled run-scoped skills from issue mentions: ${runScopedMentionedSkillKeys.join(", ")}\n`,
              );
            }
            for (const warning of runtimeWorkspaceWarnings) {
              const logEntry = formatRuntimeWorkspaceWarningLog(warning);
              await output.onLog(logEntry.stream, logEntry.chunk);
            }
            if (workspaceValidationResult.status === "rejected") throw workspaceValidationResult.reason;
            settledRunStartOutput = output;
            return output;
          })());
        const canOverlapRunStartWithRuntimeSelection =
          nativeRuntimeResolution.kind === "native" &&
          runScopedMentionedSkillKeys.length === 0 &&
          runtimeWorkspaceWarnings.length === 0 &&
          Object.keys(parseObject(hostExecutionWorkspaceConfig.workspaceRuntime)).length === 0;
        const runRuntimeSelection = (
          overrides: Pick<
            Parameters<typeof prepareAndSelectHeartbeatRuntime>[1],
            "onAdapterEvent" | "beforeRuntimeSelectionCommit"
          >,
        ) =>
          prepareAndSelectHeartbeatRuntime(db, {
            run,
            agent,
            nativeRuntimeResolution,
            task: {
              issueRef,
              issueContext,
              context,
              executionContinuation,
              safeWakeComments,
              safeWakeCommentContext,
              paperclipWakePayload,
              providerExcerpts,
              acceptedPlanContinuationWake,
            },
            session: {
              persistedNativeExecutionInput,
              persistedRunnerProfile,
              taskResumeSessionId: preparedSession.taskResumeSessionId,
              configFreshness: configFreshnessResultMetadata,
              skillVersionsReplayed: preparedSession.skillVersionsReplayed,
              instructionsReplayed: preparedSession.instructionsReplayed,
              antigravitySourceRunId: preparedSession.antigravitySourceRunId,
              settingsKept: preparedSession.settingsKept,
              settingsNotice: preparedSession.settingsNotice,
              connectionNoticeReplayed: preparedSession.connectionNoticeReplayed,
              authorizeSavedContext: preparedSession.authorizeSavedContext,
              isFailedChatRunRetry,
              getFreshSessionHandoff,
            },
            workspace: {
              persistedExecutionWorkspace,
              executionWorkspace,
              executionTarget,
              activeEnvironmentLease,
              isDotRun,
              projectRepositoryPaths,
              inspectLease: environmentRuntime.inspectRunLeaseAllocation?.bind(environmentRuntime),
              signal: executionControl.controller.signal,
              onCheckpoint: async (metrics) => {
                await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info",
                  message: "workspace_checkpoint", payload: { phase: "workspace_checkpoint", ...metrics } });
              },
              onPhase: async (name, work) => {
                if (isWorkspaceSyncDetailPhase(name)) return measureWorkspaceSyncPhase(name, work);
                const started = Date.now();
                try { return await measureWorkspaceSyncPhase(name, work); }
                finally { await measureRunPhase("workspace_sync.progress", () => appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info",
                  message: name, payload: { phase: name, durationMs: Date.now() - started } })); }
              },
            },
            config: {
              runtimeConfig,
              runtimeSkillEntries,
              runScopedMentionedSkillKeys,
              configuredSecretNames: configuredSecretEnvironment(
                configuredEnvironmentProjection(configuredTaskEnvironment, secretKeys),
              ).map(secret => secret.name),
              instructionCopy: preparedInstructions.instructionCopy,
              agentIdentity,
              issueAssigneeOverrides,
              resolvedConfig,
              managedAiRuntime,
              codeModeEnabled: context.paperclipCodeModeEnabled === true,
              interactiveDecisionViewsEnabled: context.paperclipInteractiveDecisionViewsEnabled === true,
            },
            recovery: runOptions,
            trace: { providerTraceRequested, providerTraceCapture },
            issuesSvc,
            runtimeEnv,
            beforeNativeRuntimeSelection: options.beforeNativeRuntimeSelection,
            ...overrides,
            onNativeLifecycleSelected: (telemetry) => {
              nativeLifecycleTelemetryForRun = telemetry;
            },
            onProviderResourceDisposition: (disposition) => {
              providerResourceDispositionForRun = disposition;
            },
            onNativeOwnershipHeld: () => {
              nativeOwnershipHeld = true;
            },
            stopControllerLease: () => controllerLease.stop(),
          }, {
            measure: timePreparation,
            prepareInstructions: async nativeLifecyclePolicy => {
              runtimeConfig = await prepareWithAgentDirectoryDeferral(() => preparedInstructions.prepare({ runtimeConfig, nativeRuntimeResolution, hasInstructionFilesystem, nativeLifecyclePolicy }),
                { waitMs: runOptions.nativeRestartRecovery ? REATTACH_AGENT_DIRECTORY_WAIT_MS : 0 });
              return { runtimeConfig, instructionCopy: preparedInstructions.instructionCopy };
            },
          });
        const startServices = (onLog: Awaited<ReturnType<typeof runOutput.begin>>["onLog"]) =>
          timePreparation("runtime_services", () => startHeartbeatRuntimeServices(db, {
            run, agent, issueId, issueRef, executionWorkspace, context, providerExcerpts, issuesSvc, onLog,
            persistedExecutionWorkspace, hostExecutionWorkspaceConfig, skipHostProvision, adapterEnv, workspaceOperationRecorder,
          }));
        let runtimeServices: Awaited<ReturnType<typeof startHeartbeatRuntimeServices>>;
        let runtimeSelection: Awaited<ReturnType<typeof prepareAndSelectHeartbeatRuntime>>;
        if (canOverlapRunStartWithRuntimeSelection) {
          try {
            runtimeSelection = await runRuntimeSelection({
              beforeRuntimeSelectionCommit: async () => {
                await ensureRunStartReady();
              },
              onAdapterEvent: async (event) => {
                const output = settledRunStartOutput ?? await ensureRunStartReady();
                return output.onAdapterEvent(event);
              },
            });
          } catch (error) {
            await runStartWavePromise;
            throw error;
          }
          const readyOutput = await ensureRunStartReady();
          runtimeServices = await startServices(readyOutput.onLog);
        } else {
          const readyOutput = await ensureRunStartReady();
          runtimeServices = await startServices(readyOutput.onLog);
          runtimeSelection = await runRuntimeSelection({
            onAdapterEvent: readyOutput.onAdapterEvent,
          });
        }
        endMaskedTexts(startExcerpts, run.id);
        const { currentUserRedactionOptions, appendIdentityRedactedLog, onLog, onPersistedNativeLog, onAdapterMeta, onAdapterEvent, onAdapterEventBatch } =
          settledRunStartOutput!;
        if (!runtimeSelection.selected) return;
        const { nativeExecution, nativeRunnerInstanceId, brandNewNativeSession, getNativeFreshSessionHandoff } = runtimeSelection;
        if (
          nativeExecution &&
          usesLiveApps(nativeExecution) &&
          !readNativeReviewAssignmentContext(context) &&
          nativeExecution.task.workMode !== "skill_test" &&
          !runOptions.nativeRestartRecovery
        ) {
          prefetchLiveAppsForRun(run.id, db, nativeExecution);
        }
        nativeWorkspaceSync = runtimeSelection.nativeWorkspaceSync;
        const execution = await measureRunPhase("execution.runtime", () => executeHeartbeatRuntime(db, {
          run, agent, options,
          task: {
            issueRef,
            issueContext,
            context,
            issueId,
            taskKey,
            executionContinuation,
          },
          runtime: {
            nativeRuntimeResolution,
            nativeExecution,
            nativeRunnerInstanceId,
            brandNewNativeSession,
            adapter,
            runtimeForAdapter,
            getNativeFreshSessionHandoff,
            pluginTaskDescription: runtimeSelection.pluginTaskDescription,
            toolRefreshOnResume: runtimeSelection.toolRefreshOnResume,
            registeredTaskValues: runtimeSelection.registeredTaskValues,
            settingsChanged: preparedSession.settingsChanged,
            ...resumeAuthorizationsFor(runtimeSelection),
            getFreshSessionHandoff,
            runOptions,
          } satisfies ResumeAuthorizations & Record<string, unknown>,
          workspace: {
            persistedExecutionWorkspace,
            executionWorkspace,
            executionTarget,
            workspaceOperationRecorder,
            nativeWorkspaceSync,
            workspaceRestoreSource,
            remoteExecution,
          },
          config: {
            runtimeConfig,
            resolvedConfig,
            resolvedInstanceSettings,
            configuredTaskEnvironment,
            secretKeys,
            adapterEnv,
            agentIdentity,
            observability,
            managedAiRuntime,
            runtimeEnv,
            useHostGitHub,
            githubSelection,
          },
          session: {
            runtimeSessionParamsForAdapter,
            configuredModel,
            sessionConfigMetadata,
            goalCheckpointSession,
          },
          instructions: {
            nativeInstructionWorkingCopy: preparedInstructions.nativeInstructionWorkingCopy,
            collectStoppedInstructions: preparedInstructions.collectStoppedInstructions,
            nativeInstructionReservation: preparedInstructions.nativeInstructionReservation,
            releaseInstructionCopy,
            get instructionCopy() { return preparedInstructions.instructionCopy; },
            getInstructionSave: preparedInstructions.getInstructionSave,
          },
          trace: {
            providerTraceCapture,
            nativeRunnerPreparationSpans,
            attestedQuestionResponseAtMs,
            attemptStartedAtMs,
            environmentAcquireStartedAtMs,
            environmentRealizeEndedAtMs,
          },
          control: {
            executionControl,
            executionPhaseContext,
            dispatchResolvedInteractionContinuationWithAtomicGate,
            admitReplacementRunnerLaunch: () => admitReplacementRunnerLaunch(),
            admitFreshRunnerLaunch,
          },
          output: {
            identityRedactor,
            appendIdentityRedactedLog,
            onLog,
            onPersistedNativeLog,
            onAdapterEvent,
            onAdapterEventBatch,
            onAdapterMeta,
          },
          services: {
            executionWorkspacesSvc,
            instanceSettings,
            envOrchestrator,
            upsertTaskSession,
            getRun,
            cancelRunInternal,
            enqueueWakeup,
            persistRunProcessMetadata,
            recordCurrentHeartbeatRunRuntimeProgress,
            dispatchPendingNativeStatusWakeups,
          },
          effects: {
            onUsageCaptureReady: (value) => { persistUsageCaptureFailure = value; },
            onNativeDispatchStarted: () => { nativeDispatchStarted = true; },
            onTaskSessionPublicationReady: (value) => { taskSessionPublication = value; },
            onLegacyAdapterEntered: () => {
              legacyAdapterEntered = true;
              // A direct adapter reports its own progress from here on.
              try { endRunStartup(run.id); } catch { /* Status display never blocks dispatch. */ }
              legacyLocalAdapterEntered = legacyAdapterNeedsLocalProcessSettlement({
                adapterType: adapter.type, executionTargetKind: executionTarget?.kind,
              });
            },
            onNativeWorkspaceFinalizeScheduled: () => { nativeWorkspaceFinalizeScheduled = true; },
            onNativeSessionResumeScheduled: () => { nativeSessionResumeScheduled = true; },
            onNativeOwnershipHeld: () => { nativeOwnershipHeld = true; },
            onProviderResourceDisposition: (value) => { providerResourceDispositionForRun = value; },
            // Only the adapter's own copy-back failure reaches here: keep that origin if the receipt write fails.
            onWorkspaceRestoreFailure: (evidence) => { requiredWorkspaceRestoreEvidence = markAdapterCopyBackFailure(evidence); },
          },
        }));
        if (!execution.dispatched) return;
        const { adapterResult } = execution;
        // Reconcile the referenced-project set against the real remote staging outcome. A referenced
        // project can pass authorization and clone locally at run prep, then fail to stage into the
        // sandbox during execution. The run-prep observability above counts such a project as synced,
        // so emit a second, stage-time line that counts each staging failure as a first-class
        // `staging` failure. The synced set is the resolved referenced projects minus the ones that
        // failed to stage. A run with no staging failure stays silent, so the anchor-only and
        // fully-synced paths add no noise.
        const referencedProjectStagingFailures =
          adapterResult.referencedProjectStagingFailures ?? [];
        if (referencedProjectStagingFailures.length > 0) {
          const stagingFailedProjectIds = new Set(
            referencedProjectStagingFailures.map(
              (failure) => failure.projectId,
            ),
          );
          const stagedProjectObservability =
            buildReferencedProjectRunObservability({
              syncedProjectIds: resolvedWorkspace.additionalWorkspaces
                .map((additional) => additional.projectId)
                .filter((projectId) => !stagingFailedProjectIds.has(projectId)),
              failures: referencedProjectStagingFailures.map((failure) => ({
                projectId: failure.projectId,
                reason: "staging" as const,
                error: failure.error,
              })),
            });
          logger.info(
            {
              runId: run.id,
              companyId: agent.companyId,
              issueId: issueRef?.id ?? null,
              ...stagedProjectObservability,
            },
            "run referenced-project remote staging",
          );
        }
        await recordHeartbeatAdapterRuntimeServices(db, {
          run, agent, issueId, issueRef, executionWorkspace, context, providerExcerpts, issuesSvc, onLog,
          adapterResult, runtimeServices,
        });
        await measureRunPhase("completion.run", () => runCompletion.completeRun({
          run, agent, issueId, issueRef, signal: executionControl.controller.signal,
          output: runOutput,
          session: { runtimeForAdapter, previousSessionParams, taskKey, configuredModel, sessionConfigMetadata },
          readFailureReportSecrets,
          adapterResult, sessionCodec, taskSessionForRun, sessionCompaction,
          configFreshnessResultMetadata, runLedgerScope, currentUserRedactionOptions,
          providerTraceCapture: providerTraceCapture !== null,
          onProviderTraceFinalized: () => { providerTraceFinalized = true; },
          issueContext,
          resolvedAiConnectionId:
            managedAiRuntime?.attribution?.connectionId ??
            (aiBinding && "connectionId" in aiBinding ? aiBinding.connectionId : undefined),
          onLog,
        }));
      } catch (err) {
        if (err instanceof ConfigurationSupersededFailure ||
            (err instanceof StaleExecutionContinuationError && err.code === "continuation_provider_changed")) throw err;
        await persistUsageCaptureFailure?.();
        if (err instanceof AgentDirectoryPreparationDeferral) {
          await runOutput.closeDeferredAttempt(runLogStore).catch(() => {
            logger.warn({ runId }, "failed to finalize run log before deferring preparation");
          });
        }
        let agentDirectoryDeferral: Awaited<ReturnType<typeof deferRunForBusyAgentDirectory>>;
        try {
          agentDirectoryDeferral = await deferRunForBusyAgentDirectory(db, {
            run, error: err, leaseOwner: runOptions.nativeLeaseOwner, restartRecovery: runOptions.nativeRestartRecovery,
            schedule: (runId, retryAt, mode) => scheduleNativeSessionResumeDispatch(runId, retryAt, mode),
            record: retryAt => appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info",
              message: "Another run of this agent is still using its files; this run continues when it finishes",
              payload: { retryReasonCode: "agent_directory_operation_busy", nextAttemptAt: retryAt.toISOString() } }),
          });
        } catch (boundEnd) {
          // The owner wait this attempt carried passed its bound while its files were busy: the run ends there, as
          // the owner wait itself ends it (session kept), instead of being deferred again.
          if (!(boundEnd instanceof NativeWarmOwnerHandoverTimeoutError)) throw boundEnd;
          err = boundEnd;
          agentDirectoryDeferral = "refused";
        }
        if (agentDirectoryDeferral === "deferred") {
          nativeSessionResumeScheduled = true;
          return;
        }
        if (agentDirectoryDeferral === "pre_admission") throw err;
        if (err instanceof NativeStartupCleanupPendingError) {
          await requestStartupCleanup(err);
          return;
        }
        if (err instanceof NativeControllerDetachedForRestartError) {
          nativeSessionResumeScheduled = true;
          detachedWithoutHandoff = !shutdownHandedOff() && await ownNativeExecutionLeaseLapsed(db, run)
            .catch(() => false);
          return;
        }
        if (err instanceof NativeRunnerOwnershipUnverifiedError) {
          nativeOwnershipHeld = true;
          const heldRun = await getRun(run.id);
          if (heldRun)
            await markNativeOwnershipUnverified(heldRun, {
              reason: err.reason,
            });
          return;
        }
        if (err instanceof NativeCancellationPendingRecoveryError) {
          await preserveNativeWorkspaceOnFailure();
          // A fresh attempt that never entered dispatch had no provider work and
          // no other controller, so it settles the recorded Stop itself. A
          // restart-recovery or reattach attempt may still have a live remote
          // runner; it keeps waiting for that owner's acknowledgement.
          // Fork: so does one that the dispatch had begun with and that was refused before it asked for a Runner.
          const freshClaim = !runOptions.nativeRestartRecovery && !runOptions.nativeLeaseOwner ? err.claim : undefined;
          const askedForNoRunner = freshClaim !== undefined
            && await nativeRunAskedForNoRunner(db, { companyId: run.companyId, runId: run.id });
          // Fork: and one that gave way to waiting input before its turn, and whose executor has let go of it.
          const letGo = freshClaim !== undefined && await withdrawnStartLetGo(db, run, freshClaim);
          await cancelRunInternal(
            run.id,
            "Recovered durable native run cancellation",
            // Fork: nor has a start that gave way to an answer from the alarm's task, also a resumed one; its executor has let go of the run.
            { nativeStopRecovery: { exitedBeforeDispatch: askedForNoRunner || letGo || !nativeDispatchMayHaveStarted()
              || await (await import("./native-runtime/alarm-answer.fork.js")).answeredStartLetGo(db, run.id), askedForNoRunner } },
          );
          // A waiter returns its own claim, not the previous turn's ownership of the save.
          if (err.claim && await giveBackClaimOfStoppedStart(db, run, err.claim) && !err.claim.waitedForSave) nativeOwnershipHeld = false;
          return;
        }
        if (err instanceof NativeSessionResumeScheduledError) {
          const retryMessage =
            err.original instanceof Error
              ? err.original.message
              : String(err.original ?? "");
          const waitingForRetainedOwner = retryMessage === NATIVE_RETAINED_OWNER_WAIT;
          // The same wait code also carries a retired Runner whose exit is not yet
          // proven; say which, so the run log does not blame a controller lease.
          const waitingForRetiredRunnerStop = waitingForRetainedOwner && err.original instanceof Error
            && err.original.name === "NativeRetiredRunnerStopPendingError";
          const retryReasonCode = waitingForRetainedOwner ? NATIVE_RETAINED_OWNER_WAIT : /native_finalization_missing/i.test(
            retryMessage,
          )
            ? "semantic_result_missing"
            : "native_session_interrupted";
          const coordinator = await db
            .select({
              nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
              attempt: nativeRunFinalizations.attempt,
              failureDetail: nativeRunFinalizations.failureDetail,
            })
            .from(nativeRunFinalizations)
            .where(eq(nativeRunFinalizations.runId, run.id))
            .limit(1)
            .then((rows) => rows[0] ?? null);
          // Masked again with the run's CURRENT registered values; a failed read drops the detail.
          const failureDetail = coordinator?.failureDetail
            ? await createRunSecretRedactionRegistry(db).redactForRun(run.companyId, run.id, coordinator.failureDetail).catch(() => null) : null;
          // The controller holding this session was asked to hand it over and has not, past the bound: say so on
          // every re-check, with how long, instead of the plain wait line.
          const unansweredHandoverSeconds = waitingForRetainedOwner && !waitingForRetiredRunnerStop
            ? unansweredWarmOwnerHandoverSeconds(coordinator?.failureDetail) : null;
          await appendRunEvent(run, {
            eventType: "lifecycle",
            stream: "system",
            level: "warn",
            message:
              waitingForRetiredRunnerStop ? "native continuation waiting to confirm the previous runner process stopped"
                : unansweredHandoverSeconds !== null
                ? `native continuation still waiting: the controller holding this session has not handed it over in ${unansweredHandoverSeconds} s`
                : waitingForRetainedOwner ? "native continuation waiting for the retained controller lease"
                : retryReasonCode === "semantic_result_missing"
                ? "provider turn completed without a semantic result; same-run disposition recovery persisted"
                : "native session transport interrupted; same-run resume persisted",
            payload: {
              attempt: coordinator?.attempt ?? null,
              nextAttemptAt: coordinator?.nextAttemptAt?.toISOString() ?? null,
              fallbackSuppressed: true,
              retryReasonCode: unansweredHandoverSeconds !== null ? NATIVE_WARM_OWNER_HANDOVER_UNANSWERED : retryReasonCode,
              // The executor has already redacted and bounded this diagnostic
              // before persisting it. Retain it on the immutable transition
              // event as well: a same-run retry reopens the log stream, so the
              // first attempt's stderr must not be the only explanation for
              // why a live warm runner was replaced.
              failureDetail,
            },
          }).catch(() => undefined);
          const failedAttachment = describeFailedAttachment(
            (failureDetail as { message?: unknown } | null)?.message,
          );
          if (failedAttachment) {
            await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "warn", message: failedAttachment,
              payload: { code: "native_run_attach_failed" } }).catch(() => undefined);
          }
          if (coordinator?.nextAttemptAt) {
            scheduleNativeSessionResumeDispatch(
              run.id,
              coordinator.nextAttemptAt,
            );
          }
          return;
        }
        if (err instanceof NativeWorkspaceFinalizationBusyError
          || err instanceof NativeWorkspaceFinalizationOwnershipLostError) {
          // Another exact owner is finishing copyback, or this owner lost its
          // lock connection. Preserve the accepted result and let reconciliation
          // inspect durable ownership; neither case consumes an export retry.
          logger.info({ runId: run.id, reason: err.message }, "native workspace finalization deferred to its durable owner");
          return;
        }
        if (err instanceof NativeWorkspaceFinalizeScheduledError) {
          const coordinator = await db
            .select({
              nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
              attempt: nativeRunFinalizations.attempt,
            })
            .from(nativeRunFinalizations)
            .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)))
            .limit(1)
            .then((rows) => rows[0] ?? null);
          await appendRunEvent(run, {
            eventType: "lifecycle",
            stream: "system",
            level: err.terminalFailure ? "error" : "warn",
            message: err.reasonCode === "run_secret_protection_failed"
              ? "native result withheld: the run's registered secrets could not be read"
              : err.terminalFailure
              ? err.reasonCode === "workspace_sync_out_failed"
                  ? "native result is durable; automatic workspace copy-back retries stopped and saved work is retained for export repair"
                  : "native result is durable, but the sandbox containing unexported workspace changes is unrecoverable"
              : "native result is durable; workspace copy-back will retry without another provider turn",
            payload: {
              attempt: coordinator?.attempt ?? null,
              nextAttemptAt: coordinator?.nextAttemptAt?.toISOString() ?? null,
              fallbackSuppressed: true,
              retryReasonCode: err.reasonCode,
            },
          }).catch(() => undefined);
          if (err.terminalFailure) {
            // The durable coordinator already failed the run, blocked the
            // issue, and cleared its execution lock. Let ordinary teardown
            // release the lease while retaining the sandbox and its unexported work.
            nativeWorkspaceFinalizeScheduled = false;
            providerResourceDispositionForRun = "stop_and_retain";
            await finalizeAgentStatus(
              run.agentId,
              "failed",
              `native_${err.reasonCode}`,
              { wasFirstHeartbeat: timerClaimWasFirstHeartbeat(run) },
            ).catch(() => undefined);
          }
          return;
        }
        if (await leaveToNextController(err)) return;
        // A preparation that failed under a live remote re-attach claim never
        // entered the executor, so nothing contacted or closed that run's
        // Runner. Failing the run here keeps its sandbox with that Runner alive
        // and unowned, and every later run on the sandbox is refused
        // (runner_port_holder_owner_not_settled). Hand the same run back to
        // restart recovery instead: only its own re-attach can continue or
        // close that Runner. Bounded and recorded; past the bound, or after a
        // Stop, the failure below applies exactly as before.
        const reattachClaim = runOptions.nativeRestartRecovery;
        if (reattachClaim?.kind === "reattach_remote_runner" && !legacyAdapterEntered && !nativeDispatchStarted && !dispatchGateEntered) {
          const failure = describeReattachPreparationFailure(err,
            failedPreparation && failedPreparation.error === err ? failedPreparation.step : undefined);
          let handBackFailure: ReattachPreparationFailure | undefined;
          const nextAttemptAt = new Date(Date.now() + agentDirectoryBusyRetryDelayMs());
          const handBack = await handBackFailedReattachPreparation({ db, companyId: run.companyId, runId: run.id,
            leaseOwner: reattachClaim.leaseOwner, controllerGeneration: reattachClaim.controllerGeneration,
            providerAttempt: reattachClaim.providerAttempt, failure, nextAttemptAt }).catch(handBackError => {
            handBackFailure = describeReattachPreparationFailure(handBackError, "hand_back");
            return null;
          });
          if (handBack?.handedBack) {
            reattachPreparationHandBackAt = nextAttemptAt;
            nativeSessionResumeScheduled = true;
            logger.warn({ runId: run.id, handBack: handBack.count, maxHandBacks: REATTACH_PREPARATION_MAX_HAND_BACKS, ...failure,
              nextAttemptAt: reattachPreparationHandBackAt.toISOString() },
              "preparation failed under a live remote re-attach claim; the same run is handed back to restart recovery");
            // The event, release and count have committed together. Publish
            // only now; a failed transaction must never announce a hand-back.
            try {
              publishLiveEvent({ companyId: run.companyId, type: "heartbeat.run.event",
                payload: { runId: run.id, agentId: run.agentId, issueId: issueId ?? null,
                  seq: handBack.event.seq, eventType: handBack.event.eventType,
                  stream: handBack.event.stream, level: handBack.event.level, color: handBack.event.color,
                  message: handBack.event.message, payload: handBack.event.payload,
                  ...(handBack.event.payload?.prpEvent == null ? { transcriptBody: false } : {}),
                  currentToolName: null, lastAssistantSnippet: null, lastEventAt: handBack.event.createdAt.toISOString() } });
            } catch { /* Notification remains best-effort; the run event is already durable. */ }
            return;
          }
          // Keep the preparation cause distinct from why hand-back was refused.
          // A helper/write exception rolled back the release, count and warn
          // event. Refusals use the existing best-effort failure event path.
          const handBackReason = handBack?.reason ?? "hand_back_failed";
          const handBackDetails = { handBackReason, ...(handBack ? { handBacks: handBack.count } : {}),
            ...(handBackFailure ? { handBackFailure } : {}) };
          logger.warn({ runId: run.id, ...handBackDetails, ...failure },
            "failed re-attach preparation was not handed back; the run fails with its Runner unsettled");
          await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "error",
            message: "Preparation failed while re-attaching to this run's live Runner and the run was not handed back; it fails with that Runner unsettled",
            payload: { retryReasonCode: "reattach_preparation_failed", handedBack: false, ...handBackDetails,
              maxHandBacks: REATTACH_PREPARATION_MAX_HAND_BACKS, ...failure } }).catch(() => undefined);
        }
        // An unretired predecessor on a reused sandbox: no provider work ran,
        // so the next attempt starts on a fresh sandbox restored from the save.
        const predecessorRetirementFallback = await preparePredecessorRetirementFallback(db, run, err).catch(error => {
          logger.warn({ err: error, runId: run.id }, "could not prepare a fresh sandbox for the next attempt; keeping the failed workspace");
          return null;
        });
        // Fork: a start that couldn't read its saved conversation changed no file. failRun hands its folder on once the run has ended.
        const workspacePreserved = Boolean(predecessorRetirementFallback) || isUnreadSave(err) || isLostSave(err) || await preserveNativeWorkspaceOnFailure({ error: err });
        if (resumeHandedBack) return;
        if (!predecessorRetirementFallback && !workspacePreserved) {
          const claim = runOptions.nativeRestartRecovery;
          let releaseFailed = false;
          restartClaimLapsed = claim !== undefined && await releaseLapsedNativeRestartClaim({ db, companyId: run.companyId, runId: run.id,
            leaseOwner: claim.leaseOwner, controllerGeneration: claim.controllerGeneration, providerAttempt: claim.providerAttempt })
            .catch(releaseError => {
              logger.warn({ err: releaseError, runId: run.id }, "lapsed native restart claim could not be released; restart recovery will reclaim it after expiry");
              releaseFailed = true;
              return false;
            });
          logger.warn({ runId: run.id, err: identityRedactor.redact({ message: err instanceof Error ? err.message : String(err),
            stack: err instanceof Error ? err.stack : undefined }), restartClaim: claim?.kind ?? null, restartClaimLapsed },
            restartClaimLapsed ? "native restart claim lapsed during a failed preparation; released it for restart recovery"
              : releaseFailed ? "native run failure left to restart recovery after its claim release failed"
              : "native run failure left to the workspace owner that holds the run");
          return;
        }
        const failed = await runCompletion.failRun({
          run, agent, issueId, issueRef, signal: executionControl.controller.signal,
          output: runOutput,
          session: { runtimeForAdapter, previousSessionParams, taskKey, configuredModel, sessionConfigMetadata },
          readFailureReportSecrets,
          runId, err, identityRedactor, requiredWorkspaceRestoreEvidence, legacyAdapterEntered, configFreshnessResultMetadata,
          nativeDispatchMayHaveStarted: nativeDispatchMayHaveStarted(),
          nativeRestartRecovery: runOptions.nativeRestartRecovery,
          nativeLeaseOwner: runOptions.nativeLeaseOwner,
          nativeResumeClaim: runOptions.nativeResumeClaim,
          goalCheckpointSession, previousSessionDisplayId, taskSession, predecessorRetirementFallback,
          deferRetirementRetry: finish => { retirementRetry.finish = finish; },
          yieldToRecordedUserStop: stillPreparing(),
        });
        await settleRecordedUserStop();
        // The failed run's workspace could not be proven unchanged: keep it as today.
        if (failed?.preserveFailedWorkspace) await preserveNativeWorkspaceOnFailure();
      }
    } catch (outerErr) {
      if (outerErr instanceof ConfigurationSupersededFailure) {
        // Refused at the gate, or after it just before a fresh Runner was spawned: no provider work started.
        const beforeRunnerLaunch = outerErr.beforeRunnerLaunch;
        // A refusal before the Runner launch still holds the executor's claim: give it back and park in one owner-checked step.
        const claim = beforeRunnerLaunch ? outerErr.claim : undefined;
        const parkable = !legacyAdapterEntered && (!nativeDispatchStarted || beforeRunnerLaunch) && !nativeOwnershipHeld &&
          !runOptions.nativeLeaseOwner && !runOptions.nativeRestartRecovery;
        // The park keeps its event in the same transaction, before the claim it retires; live clients hear it after commit.
        const park = parkable || claim ? await parkConfigurationSupersession(db, run, { beforeRunnerLaunch, claim, refuse: !parkable,
          published: event => runLifecycle.publishCommittedRunEvent(run, CONFIGURATION_SUPERSEDED_EVENT, event) }) : "refused";
        configurationSuperseded = park === "parked";
        // Another controller owns the run now: this loser detaches and writes no failure over it.
        configurationSupersessionClaimLost = park === "claim_lost";
        // The loser tears down as a detached controller: the run, its lease, Runner resources and gateway tokens
        // stay with the winner, and no terminal status is written over the run it now owns.
        if (configurationSupersessionClaimLost) nativeSessionResumeScheduled = true;
        // A refused launch kept its run tokens until ownership was decided. Parked, the run is still this
        // executor's and its next preparation issues new ones; a run left to another controller keeps them.
        if (beforeRunnerLaunch && (configurationSuperseded || park === "cap_withdrawn"))
          await revokeHeartbeatRunGatewayTokens({ db, companyId: run.companyId, runId: run.id }).catch(error =>
            logger.warn({ err: error, runId: run.id }, "failed to revoke heartbeat-run MCP gateway tokens"));
        if (park === "cap_withdrawn") {
          // The park transaction fenced the unlaunched turn. Use the normal
          // native cancellation acknowledgement and release path.
          await cancelRunInternal(run.id, "Recovered durable native run cancellation", {
            nativeStopRecovery: { exitedBeforeDispatch: true },
          });
          return;
        }
        configurationSupersessionClaimReleased = claim !== undefined && park === "refused";
        if (!configurationSuperseded) outerErr = new ConfigurationIncompleteFailure(
          "Configuration changed before launch, but execution ownership no longer permits an automatic restart. Review the task before retrying.", {
            configurationIncomplete: { reason: "configuration_supersession_refused" },
          });
      }
      // A parked configuration supersession prepares the same wake again; it is not a failed attempt.
      if (!configurationSuperseded && !configurationSupersessionClaimLost && !nativeDispatchMayHaveStarted()) {
        await budgets.markRunAttemptPreLeaseFailed(run.companyId, {
          agentId: run.agentId,
          projectId: readNonEmptyString(parseObject(run.contextSnapshot).projectId),
          heartbeatRunId: run.id,
          triggerKind: "pre_lease_failed",
        }).catch(() => undefined);
      }
      if (configurationSupersessionClaimLost) {
        logger.info({ runId: run.id }, "Configuration supersession found its claim taken over by another controller; detaching");
      } else if (configurationSuperseded) {
        // Its configuration_superseded event was kept with the park.
      } else if (nativeStartupCleanupScheduled || nativeStartupCleanupError || outerErr instanceof NativeStartupCleanupPendingError) {
        const pending = outerErr instanceof NativeStartupCleanupPendingError ? outerErr : nativeStartupCleanupError;
        if (!nativeStartupCleanupScheduled && pending) await requestStartupCleanup(pending).catch(error => {
          logger.warn({ err: error, runId: run.id }, "Native startup cleanup intent will retry through owned recovery");
        });
      } else if (
        nativeOwnershipHeld ||
        outerErr instanceof NativeRunnerOwnershipUnverifiedError
      ) {
        nativeOwnershipHeld = true;
        const heldRun = await getRun(run.id).catch(() => null);
        if (heldRun)
          await markNativeOwnershipUnverified(heldRun, {
            reason:
              outerErr instanceof NativeRunnerOwnershipUnverifiedError
                ? outerErr.reason
                : "adopted_runner_authentication_timeout",
          }).catch(() => undefined);
      } else if (outerErr instanceof StaleExecutionContinuationError) {
        // The queued continuation became obsolete before adapter dispatch.
        // Use cancellation settlement so wakeup, issue ownership, agent state,
        // and notifications agree; do not retry work for the previous owner.
        // A user's message it carried that no run read is saved first, so the
        // release reopens the finished task for it (work-intent outbox). If
        // this fast path fails or the closing run has not settled yet, the
        // ownership reconciler saves it once that run settles.
        if (outerErr.code === "continuation_provider_changed" && typeof run.contextSnapshot?.issueId === "string") {
          await handOffChangedCrashProvider(db, run, run.contextSnapshot.issueId);
        }
        await deferUndeliveredCommentsOfStaleRun(db, run).catch(err =>
          logger.warn({ err, runId: run.id }, "could not save the messages of a stale continuation"));
        await cancelRunInternal(run.id, outerErr.code, {
          errorCode: outerErr.code,
          // The adapter never started. Without the bootstrap receipt, legacy
          // reconciliation would replace the board's watchdog during release.
          ...(outerErr.code === "continuation_provider_changed" ? {
            resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
          } : {}),
          eventMessage: "stale execution continuation cancelled before dispatch",
          suppressImmediateRecovery: true,
        });
      } else if (outerErr instanceof ChatCompletionSupersededError && !nativeDispatchMayHaveStarted()) {
        // Only the turn's preparation raises this (prepareChatCompletionTurn), before any adapter or provider work.
        // Without the bootstrap receipt, legacy terminalization would record an unknown outcome and raise a board
        // recovery hold for a turn the product itself replaced.
        await cancelRunInternal(run.id, outerErr.code, {
          errorCode: outerErr.code,
          ...(!legacyAdapterEntered ? { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } } : {}),
          eventMessage: "superseded chat completion turn cancelled before dispatch",
          suppressImmediateRecovery: true,
        });
      } else if (outerErr instanceof AgentDirectoryPreparationDeferral && await finalizeAgentDirectoryBusyDeferral(run, outerErr)
        .catch(deferralErr => {
          logger.error({ err: deferralErr, runId }, "failed to finalize agent-directory deferral");
          return false;
        })) {
        logger.info({ runId }, "run deferred while another run of the agent uses its files");
      } else if (isWorkspaceBusyDeferral(outerErr)) {
        // Expected contention on a shared project workspace, not a
        // failure: park the run as a bounded scheduled retry and leave the
        // holder undisturbed. The finally block below still releases
        // leases, runtime services, and scratch for this run.
        await finalizeWorkspaceBusyDeferral(run, outerErr).catch(
          (deferralErr) => {
            logger.error(
              { err: deferralErr, runId },
              "failed to finalize workspace-busy deferral",
            );
          },
        );
      } else if (!(await leaveToNextController(outerErr)) && !(await leaveToReattach(outerErr))) {
        const cancelledBeforeDispatch =
          !legacyAdapterEntered &&
          !nativeDispatchStarted &&
          executionControl.controller.signal.aborted &&
          !(executionControl.controller.signal.reason instanceof LegacyControllerLeaseLostError) &&
          (await getRun(run.id).catch(() => null))?.status === "cancelled";
        if (cancelledBeforeDispatch) {
          logger.info({ runId: run.id }, "run preparation stopped after cancellation");
        } else {
          await preserveNativeWorkspaceOnFailure({ error: outerErr });
          if (!resumeHandedBack && !nativeOwnershipHeld && !nativeStartupCleanupScheduled && !nativeStartupCleanupError) {
            await runCompletion.failRunSetup({
              run, runId, outerErr, signal: executionControl.controller.signal,
              // The claim was just given back: recovery may already own the run, so only a lapsed lease may be failed.
              ...(configurationSupersessionClaimReleased ? { onlyWhileNativeLeaseLapsed: true as const } : {}),
              providerDispatchStarted: legacyAdapterEntered || nativeDispatchStarted,
              nativeDispatchMayHaveStarted: nativeDispatchMayHaveStarted(),
              identityRedactor, readFailureReportSecrets,
              yieldToRecordedUserStop: stillPreparing(),
            });
            await settleRecordedUserStop();
            legacyPreparationFailedBeforeDispatch = !legacyAdapterEntered && !nativeDispatchStarted;
          } else {
            logger.warn({ runId: run.id, err: identityRedactor.redact({ message: outerErr instanceof Error ? outerErr.message : String(outerErr),
              stack: outerErr instanceof Error ? outerErr.stack : undefined }), nativeOwnershipHeld },
            "native run setup failure left to the owner that holds the run");
          }
        }
        // A failed re-preparation must not keep its recovery claim open.
        if (runOptions.nativeRestartRecovery && !legacyAdapterEntered && !nativeDispatchStarted)
          await settleFailedNativeRecoveryPreparation(db, { companyId: run.companyId, runId: run.id,
            claim: runOptions.nativeRestartRecovery }).catch(error =>
            logger.warn({ err: error, runId: run.id }, "Failed native recovery preparation could not be settled"));
      }
    } finally {
      endMaskedTexts(startExcerpts, run.id);
      let legacyCleanupSettled = false;
      let cleanupCompleted = false;
      let retirementCleanupFailed = false;
      let failedProcessCancellationSeen = failedProcessRunCancellations.has(run.id);
      let latestRun: Awaited<ReturnType<typeof getRun>> | null = null;
      try {
        await instructionWorkingCopy?.nativeInstructionReservation?.release().catch(error => {
          retirementCleanupFailed = true;
          logger.warn({ runId: run.id, err: error }, "Managed warm session preparation cleanup failed");
        });
        // The handed-back retry waited for this release: the predecessor is retired, so the retry is due now. A failed
        // retirement leaves the retry due only at its bound.
        if (resumeHandedBack && awaitingPredecessorRetirement && !retirementCleanupFailed) {
          const dueAt = new Date(Date.now() + RESUME_PREPARATION_RETRY_MS);
          if (await dueHandedBackResumeAfterRetirement(db, { companyId: run.companyId, runId: run.id, nextAttemptAt: dueAt })
            .catch(error => { logger.warn({ err: error, runId: run.id }, "a handed-back retry stays due at its bound"); return false; })) {
            scheduleNativeSessionResumeDispatch(run.id, dueAt);
          }
        }
        latestRun = await getRun(run.id).catch(() => null);
        if (preparationHandedOff() && (!latestRun || latestRun.status === "running")) nativeSessionResumeScheduled = true;
        nativeOwnershipHeld = nativeOwnershipHeld || Boolean(latestRun && isNativeRunnerOwnershipHeld(latestRun));
        const preserveLivePluginAiLease = shouldPreserveLivePluginAiLease({
          currentAttemptDispatched: nativeDispatchStarted || dispatchGateEntered,
          nativeSessionResumeScheduled,
          nativeOwnershipHeld,
          shutdownHandedOff: shutdownHandedOff(),
          latestRunTerminal: Boolean(latestRun && isHeartbeatRunTerminalStatus(latestRun.status)),
        });
        if (managedAiRuntime) await managedAiRuntime.cleanup(preserveLivePluginAiLease ? { preservePluginLease: true } : undefined).catch(() => {
          retirementCleanupFailed = true;
          logger.warn({ runId: run.id }, "AI connection refresh or cleanup failed");
        });
        if (cloudTrialRuntimeCleanup) await cloudTrialRuntimeCleanup().catch(() => {
          retirementCleanupFailed = true;
          logger.warn({ runId: run.id }, "Cloud trial inference proxy cleanup failed");
        });
        await earlyWarmFingerprintPrefetch?.drain();
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status)) {
          await writeExecutionControl(db, DELIVERY_QUEUES.executionFinalization, tx => tx
            .update(heartbeatRuns)
            .set({ executionControlDeadlineAt: null })
            .where(eq(heartbeatRuns.id, run.id)), { companyId: run.companyId, runId: run.id });
        }
        // Trace capture is debug-only and must settle independently of every
        // provider outcome. Adapter/setup failures used to skip the success-path
        // finalizer, leaving metadata permanently stuck at `capturing` even when
        // runnerd had already closed (or never managed to write) its sidecar.
        // Same-run native resumes retain the open capture until the resumed
        // execution reaches a true terminal boundary.
        if (
          providerTraceCapture &&
          !providerTraceFinalized &&
          !nativeSessionResumeScheduled
        ) {
          try {
            await traceStore.finalize(run.id, run.companyId);
            providerTraceFinalized = true;
          } catch (traceFinalizeError) {
            logger.warn(
              { err: traceFinalizeError, runId: run.id },
              "provider trace finalization failed during heartbeat teardown",
            );
          }
        }
        // Close the invariant "environment lease released implies the run is
        // terminal". When the teardown reaches this point with the run still
        // running or queued, force a terminal status before the lease is
        // released, so the UI never shows a finished task as "Live".
        if (
          latestRun && !pluginWorkerWait &&
          !nativeSessionResumeScheduled &&
          !nativeWorkspaceFinalizeScheduled &&
          !nativeOwnershipHeld && !nativeStartupCleanupScheduled && !nativeStartupCleanupError
        ) {
          latestRun = await terminalizeRunOnLeaseRelease(latestRun).catch(
            (terminalizeErr) => {
              logger.error(
                { err: terminalizeErr, runId: run.id },
                "failed to terminalize run before environment lease release",
              );
              return latestRun;
            },
          );
        }
        // Warm retention is earned only by a fully successful turn. A failed,
        // cancelled, or timed-out run stops the reusable sandbox so the next
        // acquisition must revalidate and explicitly resume it.
        nativeOwnershipHeld =
          nativeOwnershipHeld ||
          Boolean(latestRun && isNativeRunnerOwnershipHeld(latestRun));
        providerResourceDispositionForRun =
          providerResourceDispositionForTerminalRun(
            providerResourceDispositionForRun,
            latestRun?.status,
          );
        if (
          !pluginWorkerWait && !nativeSessionResumeScheduled &&
          !nativeWorkspaceFinalizeScheduled &&
          !nativeOwnershipHeld && !nativeStartupCleanupScheduled && !nativeStartupCleanupError
        ) {
          // Keep launchers during same-run recovery. At a terminal boundary all
          // operations have settled; clean before the remote lease can be stopped.
          if (
            githubLauncherLocation &&
            latestRun &&
            isHeartbeatRunTerminalStatus(latestRun.status)
          ) {
            await cleanupGitHubOperationLaunchers(githubLauncherLocation).catch(
              (err) => {
                logger.warn(
                  { err, runId: run.id },
                  "failed to clean managed GitHub launchers",
                );
              },
            );
          }
          // A retained or unverified process stays above this release boundary.
          // If no stopped-copy capture occurred, preserve an explicit loss report.
          // Never let instruction-copy cleanup errors skip environment lease release.
          await instructionWorkingCopy?.releaseWarmInstructionPreparation?.().catch((err) => {
            retirementCleanupFailed = true;
            logger.warn({ err, runId: run.id }, "failed to release warm instruction preparation during teardown");
          });
          const uncapturedInstructions = await instructionCopies.reportUnavailable(run.companyId, run.id).catch((err) => {
            logger.warn({ err, runId: run.id }, "failed to report unavailable instruction copy during teardown");
            return null;
          });
          if (uncapturedInstructions?.state === "unavailable") {
            await appendRunEvent(run, { eventType: "instruction_save", stream: "system", level: "warn",
              message: "Instruction edits could not be recovered before environment release. No instruction save is claimed.",
              payload: { state: "unavailable", code: uncapturedInstructions.errorCode } }).catch((err) => {
              logger.warn({ err, runId: run.id }, "failed to append unavailable instruction save event during teardown");
            });
          }
          await withAdapterExecutionPhase(executionPhaseContext, "instruction_cleanup", releaseInstructionCopy).catch((err) => {
            retirementCleanupFailed = true;
            logger.warn({ err, runId: run.id }, "failed to clean up instruction copy during teardown");
          });
          // Only this preparation owner knows the dispatch gate was never
          // entered. Persist that proof before releasing a reused allocation;
          // Stop must return the predecessor's box, not archive its session.
          const userStop = latestRun?.errorCode === "cancelled" &&
            (latestRun.resultJson?.cancelledByActorType === "user" ||
              parseObject(parseObject(latestRun.resultJson?.cancellation).initiator).type === "user");
          const interruptedPreparation = latestRun?.runtimeMode === "legacy" &&
            (latestRun.errorCode === "agent_paused" || latestRun.errorCode === "operator_interrupted" ||
              // Fork: in an Emergency STOP the press, or another server that finds the agent paused, can close the run first, with its own reason.
              (["cancelled", "company_emergency_stop", "agent_not_invokable"].includes(latestRun.errorCode ?? "")
                && isGovernancePauseStop(latestRun))) &&
            readRunCancellation(latestRun.resultJson)?.expected === true;
          if (latestRun?.status === "cancelled" && (userStop || interruptedPreparation) &&
              !legacyAdapterEntered && !nativeDispatchStarted && !nativeOwnershipHeld) {
            const [settled] = await db.update(heartbeatRuns).set({ resultJson:
              sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ preDispatchCancellationSettledAt: new Date().toISOString() })}::jsonb`,
            }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "cancelled"),
              sql`${heartbeatRuns.usageJson}#>'{budgetDispatch,handedOffAt}' is null`)).returning();
            latestRun = settled ?? latestRun;
          }
          await withAdapterExecutionPhase(executionPhaseContext, "lease_release", () => releaseEnvironmentLeasesForRun({
            runId: run.id,
            companyId: run.companyId,
            agentId: run.agentId,
            status: latestRun?.status,
            failureReason: latestRun?.error ?? undefined,
            providerResourceDisposition: providerResourceDispositionForRun,
            nativeLifecycleTelemetry: nativeLifecycleTelemetryForRun,
          }));
          if (taskSessionPublication && latestRun?.status === "cancelled" && latestRun.runtimeMode === "native") {
            await publishStoppedNativeSession(db, run.id, taskSessionPublication)
              .then(outcome => logger.info({ runId: run.id, outcome }, "stopped run's task session"))
              .catch(err => logger.warn({ err, runId: run.id }, "could not keep a stopped run's task session"));
          }
          crashPoint("environment.lease.after_release_before_runtime_services");
          await releaseRuntimeServicesForRun(run.id).catch(() => { retirementCleanupFailed = true; });
          legacyCleanupSettled = true;
        }
        if (
          runScratch &&
          latestRun &&
          (configurationSuperseded || isHeartbeatRunTerminalStatus(latestRun.status))
        ) {
          const scratchForCleanup = runScratch;
          let scratchCleanup: Awaited<
            ReturnType<typeof cleanupHeartbeatRunScratch>
          > | null = null;
          try {
            scratchCleanup = await cleanupHeartbeatRunScratch({
              scratch: scratchForCleanup,
              processGroupId: latestRun.processGroupId,
              isProcessGroupAlive,
            });
          } catch (scratchCleanupError) {
            legacyCleanupSettled = false;
            logger.warn(
              {
                err: scratchCleanupError,
                runId: run.id,
                scratchDir: scratchForCleanup.dir,
              },
              "failed to clean heartbeat run scratch directory",
            );
            await appendRunEvent(latestRun, {
              eventType: "error",
              stream: "system",
              level: "warn",
              message: "run scratch cleanup failed",
              payload: {
                dir: scratchForCleanup.dir,
                error:
                  scratchCleanupError instanceof Error
                    ? scratchCleanupError.message
                    : String(scratchCleanupError),
              },
            }).catch(() => undefined);
          }
          if (scratchCleanup) {
            // Scratch cleanup verifies the owned process group, including
            // grandchildren. The main adapter's exit is not this proof.
            if (!scratchCleanup.removed) legacyCleanupSettled = false;
            await appendRunEvent(latestRun, {
              eventType: "lifecycle",
              stream: "system",
              level: scratchCleanup.removed ? "info" : "warn",
              message: scratchCleanup.removed
                ? "run scratch cleaned"
                : `run scratch cleanup skipped: ${scratchCleanup.reason}`,
              payload: scratchCleanup,
            }).catch((scratchCleanupEventError) => {
              logger.warn(
                {
                  err: scratchCleanupEventError,
                  runId: run.id,
                  scratchDir: scratchForCleanup.dir,
                },
                "failed to record heartbeat run scratch cleanup event",
              );
            });
            // Earlier process attempts of this run (before a restart) left their
            // own scratch directories; the run is terminal, so remove them too.
            if (scratchCleanup.removed) {
              await sweepOrphanedRunScratch({
                runId: run.id,
                resolveRunStates: async (ids) => new Map(ids.map((id) => [id, "terminal" as const])),
              }).catch((sweepError) => {
                logger.warn({ err: sweepError, runId: run.id }, "failed to sweep earlier run scratch attempts");
              });
            }
          }
        }
        if (latestRun?.status === "interrupted" && latestRun.runtimeMode === "legacy" &&
            !latestRun.runtimeModeResolvedAt && latestRun.executionStage === "preparing") {
          latestRun = await settleInterruptedNativeBootstrap(db, { run: latestRun,
            providerDispatchStarted: legacyAdapterEntered || nativeDispatchStarted || nativeOwnershipHeld,
          }) ?? latestRun;
        }
        if (latestRun?.status === "cancelled" && latestRun.runtimeMode === "legacy") {
          const settled = await settleCancelledLegacyPreparation(db, { run: latestRun,
            providerDispatchStarted: legacyAdapterEntered || nativeDispatchStarted || nativeOwnershipHeld,
          });
          latestRun = settled ?? latestRun;
          // A pause may already have been released while this Stop unwound.
          const settledIssueId = settled?.issueId ?? settled?.contextSnapshot?.issueId;
          if (typeof settledIssueId === "string") {
            await resumePauseInterruptedWork(db, { companyId: settled!.companyId, issueIds: [settledIssueId],
              actor: { actorType: "system", actorId: "system" }, wakeup: enqueueWakeup,
            }).catch(error => logger.warn({ err: error, runId: run.id }, "Could not resume work after a released pause"));
          }
        }
        // A task Pause that stopped only the live turn: its pause may already have been
        // released while the run finished through its result. Resume found no finished
        // run then, so restart the interrupted work now; the resume claim keeps it to one.
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status) && latestRun.resultJson?.treeHoldTurnStop) {
          await resumeTurnStoppedRun(db, latestRun.id, enqueueWakeup)
            .catch(error => logger.warn({ err: error, runId: run.id }, "Could not resume work after a released pause"));
        }
        // The same for an agent Pause: a Resume that came while this run finished restarts its work now.
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status) && latestRun.resultJson?.pauseTurnStop) {
          await resumeAgentPauseTurnStops(db, { companyId: latestRun.companyId, agentId: latestRun.agentId, runId: latestRun.id },
            enqueueWakeup).catch(error => logger.warn({ err: error, runId: run.id }, "Could not resume work after an agent Resume"));
        }
        // Fork: the run that this stalled turn owes was saved with the run's end. Start it now that the run is over; a
        // server that starts later finds the same record (stalled-turn.fork.ts).
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status) && latestRun.resultJson?.stallTurnStop) {
          await settleStalledHold(db, { companyId: latestRun.companyId, runId: latestRun.id })
            .catch(error => logger.warn({ errorName: stallErrorName(error), runId: run.id }, "Could not pin a stalled run's conversation"));
          await tellOfStalledTurn(db, { companyId: latestRun.companyId, runId: latestRun.id });
          await dispatchPendingNativeStatusWakeups({ companyId: latestRun.companyId })
            .catch(error => logger.warn({ errorName: stallErrorName(error), runId: run.id }, "Could not start the run that a stalled turn owes"));
          await logInterruptedStall(db, latestRun)
            .catch(error => logger.warn({ errorName: stallErrorName(error), runId: run.id }, "Could not log how a stalled turn ended"));
        }
        if (latestRun?.status === "cancelled" && !nativeDispatchStarted && !nativeOwnershipHeld &&
            (latestRun.runtimeMode === "native" ||
              parseObject(latestRun.resultJson?.startupCancellation).beforeNativeSelection === true)) {
          // This executor has finished preparation and lease cleanup without
          // handing off to native execution. Keep a durable receipt for admission
          // after a restart; cleanup receipts are independently rechecked there.
          await db.update(heartbeatRuns).set({
            resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
              ${JSON.stringify({ startupPreparationSettledAt: new Date().toISOString() })}::jsonb`,
          }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "cancelled")));
        }
        if (latestRun?.runtimeMode === "native" && isHeartbeatRunTerminalStatus(latestRun.status) &&
            !nativeSessionResumeScheduled && !nativeWorkspaceFinalizeScheduled && !nativeOwnershipHeld && !nativeStartupCleanupScheduled && !nativeStartupCleanupError) {
          await settleNativeRunProcess(db, run.id).catch(error => {
            retirementCleanupFailed = true;
            logger.warn({ err: error, runId: run.id }, "failed to release settled native process identity");
          });
          await acknowledgeRemoteStop(run.id, run.companyId).catch(error => {
            retirementCleanupFailed = true;
            logger.warn({ err: error, runId: run.id }, "failed to acknowledge Stop after native process settlement");
          });
        }
        if (legacyCleanupSettled && latestRun?.resultJson?.preDispatchCancellationSettledAt) {
          await settlePreDispatchStopRecovery(db, run.companyId, run.id);
        }
        // A legacy row only. An attempt that claimed a remote native run has none to settle.
        if (!runAttemptOwner(run.id)) await db.update(heartbeatRuns).set({
          executionStage: sql`case when ${heartbeatRuns.status} = 'cancelled' then 'settled' else ${heartbeatRuns.executionStage} end`,
          controllerLeaseExpiresAt: null,
        }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.runtimeMode, "legacy"),
          eq(heartbeatRuns.controllerBootId, legacyControllerBootId),
          inArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled", "timed_out", "interrupted"])));

        latestRun = await getRun(run.id).catch(() => null);
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status) && !isNativeRunnerOwnershipHeld(latestRun)) {
          await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info", message: "task.run.measured",
            payload: { phase: "task.run.measured", durationMs: Date.now() - (latestRun.startedAt ?? latestRun.createdAt).getTime(),
              outcome: latestRun.status, durableSettlement: true } }).catch(error => logger.warn({ runId: run.id, error }, "Could not record terminal run duration"));
        }
        cleanupCompleted = true;
      } finally {
        clearPrefetchedPluginTaskDescriptionForRun(run.id);
        clearPrefetchedLiveAppsForRun(run.id);
        controllerLease.stop();
        unregisterPreparationAbort();
        activeRunExecutions.delete(run.id);
        try { finishRunStartupStages(run.id); } catch { /* Status display never blocks settlement. */ }
        drainRunPreparationPhases(run.id);
        heartbeatQueue.releaseClaimBackoffsForTask(run);
        if (restartClaimLapsed || detachedWithoutHandoff) scheduleNativeSessionResumeDispatch(run.id, new Date(), "restart");
        else if (reattachPreparationHandBackAt) scheduleNativeSessionResumeDispatch(run.id, reattachPreparationHandBackAt, "restart");
        // A failed owned Stop remains visible until this exact executor settles,
        // including a graceful exit result arriving after the cancellation error.
        // It is never retained beyond the active execution's cleanup.
        failedProcessCancellationSeen ||= failedProcessRunCancellations.has(run.id);
        failedProcessRunCancellations.delete(run.id);
        executionControl.finish();
        if (adapterExecutionControls.get(run.id) === executionControl) {
          adapterExecutionControls.delete(run.id);
        }
        if (retirementRetry.finish) {
          const settled = cleanupCompleted && legacyCleanupSettled && !retirementCleanupFailed &&
            latestRun?.status === "failed";
          await retirementRetry.finish(settled)
            .catch(err => logger.error({ err, runId: run.id }, "failed to finish native retirement Retry settlement"));
        }
      }
      if (pluginWorkerWait) await heartbeatQueue.releaseRunForPluginWorker(run, pluginWorkerWait.pending);
      if (configurationSuperseded && legacyCleanupSettled && await requeueConfigurationSupersession(db, run)) {
        // Use the ordinary serialized queue claim, not a second direct executor
        // loop competing with the queued-work notification for this same run.
        await startNextQueuedRunForAgent(run.agentId);
        return;
      }
      if (latestRun) await reconcileMuseNativeTerminalRun(db, latestRun);
      // A Stop before runtime selection leaves no native finalizer. Now that the preparation
      // fence is down, settle its first remote folder even if the sandbox was already stopped.
      if (latestRun?.status === "cancelled" && latestRun.runtimeMode === "legacy" && !latestRun.runtimeModeResolvedAt
        && !legacyAdapterEntered && !nativeDispatchStarted) {
        try {
          const lease = await firstPreparedSandboxLease(db, latestRun);
          if (lease) await preserveRemoteWorkspacePreparationFailure(db, lease);
        } catch (error) {
          logger.warn({ err: error, runId: run.id }, "Stopped preparation still holds its remote workspace");
        }
      }
      // Scratch preparation is optional. Its removal cannot be the only proof
      // that a local legacy adapter's closed-stdio descendants stopped.
      if (legacyCleanupSettled && latestRun?.runtimeMode === "legacy" && legacyLocalAdapterEntered) {
        legacyCleanupSettled = hasStoppedLocalProcessTree(latestRun);
        const canRecordSettlement = () => legacyCleanupSettled &&
          !nativeSessionResumeScheduled && !nativeWorkspaceFinalizeScheduled && !nativeOwnershipHeld &&
          !nativeStartupCleanupScheduled && !nativeStartupCleanupError && !failedProcessCancellationSeen &&
          !failedProcessRunCancellations.has(run.id) && !processRunCancellationSettlements.has(run.id) &&
          !adapterExecutionControls.has(run.id) && !activeRunExecutions.has(run.id);
        if (canRecordSettlement()) await recordLegacyProcessSettlement(db, latestRun, canRecordSettlement)
          .catch(error => logger.warn({ runId: run.id, error }, "Could not record optional legacy process settlement"));
      }
      if (legacyCleanupSettled && latestRun?.runtimeMode === "legacy" && legacyPreparationFailedBeforeDispatch) {
        const canRecordPreparation = () => legacyCleanupSettled && legacyPreparationFailedBeforeDispatch &&
          !legacyAdapterEntered && !nativeDispatchStarted && !nativeSessionResumeScheduled && !nativeWorkspaceFinalizeScheduled &&
          !nativeOwnershipHeld && !nativeStartupCleanupScheduled && !nativeStartupCleanupError && !failedProcessCancellationSeen &&
          !failedProcessRunCancellations.has(run.id) && !processRunCancellationSettlements.has(run.id) &&
          !adapterExecutionControls.has(run.id) && !activeRunExecutions.has(run.id) && !runningProcesses.has(run.id);
        if (canRecordPreparation()) await recordLegacyPreparationSettlement(db, latestRun, canRecordPreparation)
          .catch(error => logger.warn({ runId: run.id, error }, "Could not record optional legacy preparation settlement"));
      }
      // Terminalization precedes lease and adapter cleanup. Only now is the
      // owner gone; retry pending input for ordinary completions as well as Stop.
      if (latestRun?.runtimeMode === "legacy" && ["failed", "timed_out"].includes(latestRun.status) &&
          latestRun.contextSnapshot?.explicitUserContinuation) {
        // Re-run the same queue-first recovery decision after cleanup. Its
        // earlier retry request could not authorize work while this executor
        // still held its controller or environment lease.
        await releaseIssueExecutionAndPromote(latestRun).catch(err => {
          logger.error({ err, runId: run.id }, "failed to settle explicit continuation after cleanup");
        });
      }
      if (latestRun?.runtimeMode === "legacy" && isHeartbeatRunTerminalStatus(latestRun.status)) {
        const [pending] = await db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
          eq(agentWakeupRequests.status, "deferred_issue_execution"),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${String(latestRun.contextSnapshot?.issueId)}`,
        )).limit(1);
        if (pending) await (pending.payload?.queuedCommentInterrupt
          ? resumeQueuedCommentInterrupt(run.companyId, pending.id)
          : releaseIssueExecutionAndPromote(latestRun, { suppressImmediateRecovery: true })).catch(err => {
          logger.error({ err, runId: run.id }, "failed to promote legacy comment queue after cleanup");
        });
      }
      if (
        !nativeSessionResumeScheduled &&
        !nativeWorkspaceFinalizeScheduled &&
        !shutdownInProgress
      ) {
        if (latestRun) await resumeRemoteStopComments(latestRun).catch(err => {
          logger.warn({ err, runId: run.id }, "failed to resume user messages after remote Stop");
        });
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status)) {
          await toolActionDeliveryService(db, { wakeup: trackWakeup })
            .deliverForRun({ companyId: run.companyId, runId: run.id })
            .catch(err => {
              logger.warn({ err, runId: run.id }, "failed to deliver settled tool reviews after execution cleanup");
            });
        }
        await startNextQueuedRunForAgent(run.agentId);
        if (latestRun && isHeartbeatRunTerminalStatus(latestRun.status)) {
          await notifyOtherAgentsQueuedOnSettledIssue(db, latestRun).catch(err => {
            logger.warn({ err, runId: run.id }, "failed to wake the task's next owner after execution cleanup");
          });
        }
      }
    }
  }

  async function recoverUnlaunchedConfiguration(runIds?: string[]) {
    await recoverConfigurationSupersessions(db, {
      runIds,
      isExecuting: id => activeRunEntryScopes.has(id) || activeRunExecutions.has(id) || runningProcesses.has(id) || adapterExecutionControls.has(id),
      cleanup: async pending => {
        await releaseEnvironmentLeasesForRun({ runId: pending.id, companyId: pending.companyId,
          agentId: pending.agentId, status: pending.status });
        await releaseRuntimeServicesForRun(pending.id);
        const scratch = await sweepOrphanedRunScratch({ runId: pending.id,
          resolveRunStates: async ids => new Map(ids.map(id => [id, "terminal" as const])) });
        if (scratch.kept || scratch.truncated) throw new Error("configuration_supersession_scratch_cleanup_pending");
      },
      resume: async pending => { await startNextQueuedRunForAgent(pending.agentId); },
      terminal: async pending => {
        await finalizeAgentStatus(pending.agentId, "failed");
        await releaseIssueExecutionAndPromote(pending, { suppressImmediateRecovery: true });
      },
    });
  }

  async function promoteConfigurationAwareScheduledRetries(...args: Parameters<typeof promoteDueScheduledRetries>) {
    await recoverUnlaunchedConfiguration();
    return promoteDueScheduledRetries(...args);
  }

  async function agentInvocationStopBlocker(agentIds: string[], reason: string, options: StopInvocationOptions = {}) {
    await cancelInvocationsForAgentsInternal(agentIds, reason, options);
    const runs = await withoutQueuedRunsKeptForCompanyPause(db, await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.agentId, agentIds)), options);
    const leasesToRelease = await db.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases)
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))
      .where(and(inArray(heartbeatRuns.agentId, agentIds),
        or(and(eq(heartbeatRuns.status, "cancelled"), inArray(environmentLeases.status, ["active", "pending_cleanup"])),
          and(eq(environmentLeases.status, "retained"), eq(environmentLeases.cleanupStatus, "failed"))),
        sql`not (coalesce((${environmentLeases.metadata}->'releaseDeferral'->>'retryAt')::timestamptz > now(), false)
          and (${options.trigger ?? null}::text is null
            or coalesce(${environmentLeases.metadata}->'releaseDeferral'->'triggers', '[]'::jsonb) ? ${options.trigger ?? ""}::text))`));
    const needsRelease = new Set(leasesToRelease.map(lease => lease.runId));
    let blocker: string | null = null;
    for (const run of runs) {
      const runBlocker = !isHeartbeatRunTerminalStatus(run.status) ? "run_not_terminal"
        : liveRunExecutions.has(run.id) || adapterExecutionControls.has(run.id) || processRunCancellationSettlements.has(run.id)
          ? "run_executing_here"
          : run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date() ? "run_controller_lease_held" : null;
      if (runBlocker) {
        blocker ??= runBlocker;
        continue;
      }
      if (needsRelease.has(run.id)) {
        await releaseEnvironmentLeasesForRun({ runId: run.id, companyId: run.companyId,
          agentId: run.agentId, status: run.status, providerResourceDisposition: "destroy",
          ...(options.trigger ? { trigger: options.trigger } : {}) });
      }
      // A run cancelled after its claim whose executor never unwound it (that
      // executor returned early, or its boot is gone) is settled here once its
      // claim's lease has expired and its owner is this boot or proven gone;
      // nothing else would ever record its proof. A failed write leaves the run
      // for the next pass, and the stop check below still holds it.
      if (run.status === "cancelled" && run.runtimeMode === "legacy" && run.executionStage === "preparing"
          && !activeRunExecutions.has(run.id)) {
        await settleUnstartedCancelledRun(run, "lease_expired").catch(error => logger.warn({ err: error, runId: run.id },
          "Could not record the stop proof of a cancelled run whose executor never unwound it"));
      }
    }
    return blocker ?? agentExecutionStopBlocker(db, agentIds, options);
  }

  async function stopInvocationsForAgents(agentIds: string[], reason: string, options: StopInvocationOptions = {}) {
    return (await agentInvocationStopBlocker(agentIds, reason, options)) === null;
  }

  const dispatchOwner: Parameters<typeof registerRunDispatchWork>[1] = {
    promoteDueScheduledRetries: promoteConfigurationAwareScheduledRetries,
    nextScheduledRetryAt,
    resumeQueuedRunsAfterDrain,
    localDispatch,
    resolveQueuedRunAgent: localDispatch ? async (companyId, runId) => {
      const [run] = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
      return run?.agentId;
    } : undefined,
    listUndispatchedQueuedRuns: async scope => listUndispatchedQueuedRuns(db,
      { ...scope, createdAfter: await getWorktreeExecutionCutoff() }),
    schedulingSuppressed: async () => (await getSchedulingSuppression(true)).suppressed,
  };
  const dispatchAllowed = (canRun: () => boolean) => () => canRun() && readTaskDrain(new Date()) === null;
  // Fork: these passes go on while the server is drained, for its own turns only (nativeFinalizationLeftToOthers).
  const finishesOwnTurns = (canRun: () => boolean) => () => canRun() && !isControllerLeaseQuiesced();

  // `stateOnly` reads a few small columns, for a caller that only checks whose run it is and its state.
  function getRunForCaller(runId: string, opts: { stateOnly: true }): ReturnType<typeof getRunCleanupState>;
  function getRunForCaller(...args: Parameters<typeof getRun>): ReturnType<typeof getRun>;
  function getRunForCaller(runId: string, opts?: { stateOnly: true } | Parameters<typeof getRun>[1]) {
    return opts && "stateOnly" in opts ? getRunCleanupState(runId) : getRun(runId, opts);
  }

  return {
    recoverLegacyAccountingReceipt,
    stopInvocationsForAgents,
    agentInvocationStopBlocker,
    prewarmAgent: (input: AgentPrewarmRequest) => agentPrewarm.request(input),
    cancelAgentPrewarm: (companyId: string, userId: string, agentId: string) =>
      agentPrewarm.cancel(companyId, userId, agentId),
    waitForRunExecutionDrain: async (
      runId: string,
      options: { timeoutMs?: number; intervalMs?: number } = {},
    ) => {
      const timeoutMs = options.timeoutMs ?? 5_000;
      const intervalMs = options.intervalMs ?? 25;
      const deadline = Date.now() + timeoutMs;

      while (liveRunExecutions.has(runId)) {
        if (Date.now() >= deadline) {
          throw new Error(
            `Timed out waiting for heartbeat run ${runId} execution to drain`,
          );
        }
        await new Promise((resolve) => setTimeout(resolve, intervalMs));
      }
    },
    list: listRuns,

    getRun: getRunForCaller,
    applyRunDispatchPostCommitEffects,

    decorateActiveRunStatus: decorateHeartbeatRunRuntimeStatus,
    recordRuntimeProgress: recordCurrentHeartbeatRunRuntimeProgress,

    getRunReadAccess,
    getRunLogAccess,
    getRunWorkspaceAccess,

    getRuntimeState: getRuntimeStateWithSessions,

    listTaskSessions,

    resetRuntimeSession,

    listEvents,

    getRetryExhaustedReason,

    readLog: async (
      runOrLookup:
        | string
        | {
            id: string;
            companyId: string;
            logStore: string | null;
            logRef: string | null;
            runtimeMode?: string | null;
            status?: string;
            logBytes?: number | null;
          },
      opts?: { offset?: number; limitBytes?: number; alignStartToRecord?: boolean; signal?: AbortSignal },
    ) => {
      const run =
        typeof runOrLookup === "string"
          ? await getRunLogAccess(runOrLookup)
          : runOrLookup;
      const runId =
        typeof runOrLookup === "string" ? runOrLookup : runOrLookup.id;
      if (!run) throw notFound("Heartbeat run not found");
      if (!run.logStore || !run.logRef) throw notFound("Run log not found");

      if (!isRunLogStoreType(run.logStore)) throw notFound("Run log backend not supported");
      const result = await readRecoverableRunLog(db, runLogStore,
        {
          store: run.logStore,
          logRef: run.logRef,
        },
        opts,
        run,
      );

      return {
        runId,
        store: run.logStore,
        logRef: run.logRef,
        ...result,
        // Run-log chunks are already redacted before they are appended to the store.
        // Rewriting the full chunk again on every poll creates avoidable string copies.
        content: result.content,
      };
    },

    invoke: async (
      agentId: string,
      source: "timer" | "assignment" | "on_demand" | "automation" = "on_demand",
      contextSnapshot: Record<string, unknown> = {},
      triggerDetail: "manual" | "ping" | "callback" | "system" = "manual",
      actor?: {
        actorType?: "user" | "agent" | "system";
        actorId?: string | null;
      },
    ) =>
      trackWakeup(agentId, {
        source,
        triggerDetail,
        contextSnapshot,
        requestedByActorType: actor?.actorType,
        requestedByActorId: actor?.actorId ?? null,
      }),

    wakeup: trackWakeup,
    resumeDeferredExecutionReceipts: heartbeatQueue.resumeDeferredExecutionReceipts,
    dispatchPendingNativeStatusWakeups,
    triggerIssueMonitor,

    reportRunActivity: clearDetachedRunWarning,
    registerExternalConversationSettlementWork: (
      coordinator: Parameters<ReturnType<typeof externalConversationSettlementWork>["register"]>[0], canRun: () => boolean,
    ) => externalConversationSettlementWork(db).register(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerNativeRecoveryNoticeWork: (
      coordinator: Parameters<ReturnType<typeof nativeRecoveryNoticeWork>["register"]>[0], canRun: () => boolean,
    ) => nativeRecoveryNoticeWork(db).register(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerNativeRunProjectionWork: (
      coordinator: Parameters<ReturnType<typeof nativeRunProjectionWork>["register"]>[0], canRun: () => boolean,
    ) => nativeRunProjectionWork(db).register(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerNativeResultCommitWork: (
      coordinator: Parameters<ReturnType<typeof nativeResultCommitWork>["register"]>[0], canRun: () => boolean,
    ) => nativeResultCommitWork(db, undefined, async run => {
      await finalizeAgentStatus(run.agentId, run.status as "succeeded" | "failed" | "cancelled" | "timed_out" | "interrupted")
        .catch(err => logger.warn({ err, runId: run.id }, "agent status settlement after a result commit deferred"));
      await releaseIssueExecutionAndPromote(run)
        .catch(err => logger.warn({ err, runId: run.id }, "queued messages after a result commit deferred to the stranded sweep"));
    }).register(coordinator,
      finishesOwnTurns(canRun),
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerNativeEnvironmentSettlementWork: (
      coordinator: Parameters<typeof registerNativeEnvironmentSettlementWork>[0], canRun: () => boolean,
    ) => registerNativeEnvironmentSettlementWork(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerNativeWorkspaceFinalizationWork: (
      coordinator: Parameters<typeof registerNativeWorkspaceFinalizationWork>[0], canRun: () => boolean,
    ) => registerNativeWorkspaceFinalizationWork(coordinator,
      finishesOwnTurns(canRun),
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerRetainedNativeSessionCleanupWork: (
      coordinator: Parameters<typeof registerRetainedNativeSessionCleanupWork>[0], canRun: () => boolean,
    ) => registerRetainedNativeSessionCleanupWork(coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerNativeStatusReassessmentWork: (coordinator: Parameters<ReturnType<typeof nativeStatusReassessmentWork>["register"]>[0], canRun: () => boolean) =>
      nativeStatusReassessmentWork(db).register(coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerNativeReviewResponseWork: (coordinator: Parameters<typeof registerNativeReviewResponseWork>[1], canRun: () => boolean) =>
      registerNativeReviewResponseWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerNativeResponsePresentationWork: (coordinator: Parameters<typeof registerNativeResponsePresentationWork>[1], canRun: () => boolean) =>
      registerNativeResponsePresentationWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerNativePendingEffectWork: (coordinator: Parameters<typeof registerNativePendingEffectWork>[1], canRun: () => boolean) =>
      registerNativePendingEffectWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerUnsafeWorkspaceExportWork: (coordinator: Parameters<typeof registerUnsafeWorkspaceExportWork>[1], canRun: () => boolean) =>
      registerUnsafeWorkspaceExportWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerAutomaticCompletionReviewWork: (coordinator: Parameters<typeof registerAutomaticCompletionReviewWork>[1], canRun: () => boolean) =>
      registerAutomaticCompletionReviewWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerObsoletePolicyReviewWork: (coordinator: Parameters<typeof registerObsoletePolicyReviewWork>[1], canRun: () => boolean) =>
      registerObsoletePolicyReviewWork(db, coordinator, () => canRun() && readTaskDrain(new Date()) === null),
    registerCancelledWorkspacePreservationWork: (
      coordinator: Parameters<typeof registerCancelledWorkspacePreservationWork>[1], canRun: () => boolean,
    ) => registerCancelledWorkspacePreservationWork(db, coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerStoppedInstructionCollectionWork: (
      coordinator: Parameters<typeof instructionCopies.registerStoppedCollectionWork>[0], canRun: () => boolean,
    ) => instructionCopies.registerStoppedCollectionWork(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerInstructionDirectoryCleanupWork: (
      coordinator: Parameters<typeof instructionCopies.registerDirectoryCleanupWork>[0], canRun: () => boolean,
    ) => instructionCopies.registerDirectoryCleanupWork(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerCapturedInstructionCommitWork: (
      coordinator: Parameters<typeof instructionCopies.registerCapturedCommitWork>[0], canRun: () => boolean,
    ) => instructionCopies.registerCapturedCommitWork(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),
    registerScheduledRetryCancellationWork: (
      coordinator: Parameters<typeof registerScheduledRetryCancellationWork>[0], canRun: () => boolean,
    ) => registerScheduledRetryCancellationWork(coordinator,
      () => canRun() && readTaskDrain(new Date()) === null,
      async () => {
        const state = await getSchedulingSuppression(true);
        return !state.suppressed || state.reason === "task_drain";
      }),

    prepareHotRestartShutdown,
    closeIdleWarmSessionsForShutdown,
    reconcileHotRestartAdoption,
    recoverNativeRunsAfterRestart: async (...args: Parameters<typeof recoverNativeRunsAfterRestart>) => {
      await recoverUnlaunchedConfiguration(args[1]);
      return recoverNativeRunsAfterRestart(...args);
    },
    reapOrphanedRuns: async (...args: Parameters<typeof reapOrphanedRuns>) => {
      await recoverUnlaunchedConfiguration();
      return reapOrphanedRuns(...args);
    },
    sweepOrphanedActiveLeases,
    sweepPendingCleanupLeases,
    // Override-aware scheduling-suppression check (honors the worktree
    // run-execution experimental setting). Callers outside the service that
    // gate on suppression should prefer this over the env-only resolver.
    resolveSchedulingSuppression: getSchedulingSuppression,
    drainRunningRunsForShutdown,
    handOffNativeRunsForShutdown,
    drainActiveRunExecutions,
    handleIssueReviewPathDisposition,
    scheduleNativeSessionResumeDispatch,
    startTaskDrain,
    stopTaskDrain,
    getTaskDrainStatus,
    prepareIdleWarmNativeSessionsForSleep,
    readUpgradeReadiness: () => readUpgradeReadiness(db, { activeRunIds: activeRunExecutions,
      counters: () => ({ ...getTaskDrainStatus(), unsavedWakes: unsavedWakeAdmissionCount() }) }),
    computeTaskDrain,
    applyTaskDrain,

    registerResidualRecoveryWork: (coordinator: Parameters<typeof registerResidualRecoveryOwner>[0], canRun: () => boolean) =>
      registerResidualRecoveryOwner(coordinator, () => canRun() && readTaskDrain(new Date()) === null,
        async () => !(await getSchedulingSuppression(true)).suppressed),
    registerActiveRunSilenceWork: (coordinator: Parameters<typeof recovery.registerActiveRunSilenceWork>[0], canRun: () => boolean) =>
      recovery.registerActiveRunSilenceWork(coordinator, () => canRun() && readTaskDrain(new Date()) === null,
        // Fork: the watchdog also stops a turn that makes no progress.
        async scope => recovery.scanSilentActiveRuns({ ...scope, issueCreatedAtGte: await getWorktreeExecutionCutoff(),
          // The switch is read for each stalled run, within its claim: it works without a restart.
          stopStalledRun: createStalledTurnStop(db, cancelRunInternal, async tx => (await instanceSettings.getExperimentalReadOnly(tx)).enableStalledRunStop) }),
        async () => !(await getSchedulingSuppression(true)).suppressed),
    registerDeferredReceiptWork: (coordinator: Parameters<typeof registerDeferredReceiptWork>[1], canRun: () => boolean) =>
      registerDeferredReceiptWork(db, coordinator, {
        resume: scope => heartbeatQueue.resumeDeferredExecutionReceipts(scope),
        settleTaskChat: scope => reconcileTaskChatRetryReceipts(db, { ...scope, settleOnly: true }),
        createNativeBatch: heartbeatQueue.createNativeStatusWakeBatch,
        worksOn: id => activeRunExecutions.has(id) || runningProcesses.has(id) || adapterExecutionControls.has(id) || processRunCancellationSettlements.has(id),
        schedulingSuppressed: async () => (await getSchedulingSuppression(true)).suppressed,
        subscribeRefresh: refresh => {
          const unsubscribe = [subscribeTaskDrainChanges(refresh), subscribeTaskDrainExpiry(refresh)];
          return () => { for (const stop of unsubscribe) stop(); };
        },
      }, () => canRun() && readTaskDrain(new Date()) === null),
    readIdleWatchdogSchedule: taskWatchdogs.readIdleSchedule,
    registerProviderLimitResumeWork: (coordinator: Parameters<typeof registerProviderLimitResumeWork>[1], canRun: () => boolean,
      prepareChatRetry?: () => PrepareChatRetry | undefined) =>
      registerProviderLimitResumeWork(db, coordinator, {
        resume: (companyId, requestId) => runControl.resumeTaskRetry(companyId, requestId),
        schedulingSuppressed: async () => (await getSchedulingSuppression(true)).suppressed,
        prepareChatRetry,
      }, () => canRun() && readTaskDrain(new Date()) === null),
    registerIssueStateRecoveryWork: (coordinator: Parameters<typeof registerIssueRecoveryWork>[1], canRun: () => boolean,
      options?: Parameters<typeof registerIssueRecoveryWork>[4]) =>
      registerIssueRecoveryWork(db, coordinator, {
        stranded: scope => reconcileStrandedAssignedIssues({ ...scope, skipExternalConversationSettlement: true, skipRelatedRecovery: true }),
        orphanBlockers: recovery.reconcileUnassignedBlockingIssues,
        recoveryActions: recovery.reconcileActiveRecoveryActions,
        dependencies: reconcileResolvedDependencyWakes,
        locks: sweepStaleIssueLocks,
        watchdogs: reconcileTaskWatchdogs,
        assignedWork: {
          listSuspects: async (scope, cursor, limit) => recovery.assignedWork.listSuspects(
            { ...scope, createdAfter: await getWorktreeExecutionCutoff() }, cursor, limit),
          prefetchBatch: recovery.assignedWork.prefetchBatch,
          checkIssue: recovery.assignedWork.checkIssue,
        },
        schedulingSuppressed: async () => (await getSchedulingSuppression(true)).suppressed,
      }, () => canRun() && readTaskDrain(new Date()) === null, options),
    registerScheduledRetryDispatchWork: (coordinator: Parameters<typeof registerScheduledRetryDispatchWork>[0], canRun: () => boolean) =>
      registerScheduledRetryDispatchWork(coordinator, dispatchOwner, dispatchAllowed(canRun)),
    registerQueuedRunDispatchWork: (coordinator: Parameters<typeof registerRunDispatchWork>[0], canRun: () => boolean) =>
      registerQueuedRunDispatchWork(coordinator, dispatchOwner, dispatchAllowed(canRun)),
    registerRunDispatchWork: (coordinator: Parameters<typeof registerRunDispatchWork>[0], canRun: () => boolean,
      earlyQueue?: ReturnType<typeof registerQueuedRunDispatchWork>) =>
      registerRunDispatchWork(coordinator, dispatchOwner, dispatchAllowed(canRun), earlyQueue),
    promoteDueScheduledRetries: promoteConfigurationAwareScheduledRetries,
    retryScheduledRetryNow,

    resumeQueuedRuns,

    resumeQueuedRunsAfterDrain,

    resumeFreshQueuedRunsAtStartup,

    /** After an agent's Resume: restart the work its Pause stopped mid-turn (agent-pause-resume.ts). */
    resumeAgentPauseTurnStops: (companyId: string, agentId: string) =>
      resumeAgentPauseTurnStops(db, { companyId, agentId }, enqueueWakeup),

    resumeQueuedRunsForAgent: async (companyId: string, agentId: string) => {
      const agent = await getAgent(agentId);
      if (!agent || agent.companyId !== companyId) return [];
      return startNextQueuedRunForAgent(agentId);
    },

    scheduleBoundedRetry,

    reconcileStrandedAssignedIssues,
    checkAssignedWorkInvariant: recovery.assignedWork.checkIssue,
    reportAssignedWorkInvariant: recovery.assignedWork.report,
    recoverPendingSessionGoalActions,
    recoverActiveSessionGoals,

    terminalizeRunOnLeaseRelease,

    releaseEnvironmentLeasesForRun,
    resumeRemoteStopComments,
    resumeTaskRetry: runControl.resumeTaskRetry,
    resumeQueuedCommentInterrupt,
    resumeExecutionWaitComments,

    sweepStaleIssueLocks,

    reconcileResolvedDependencyWakes,

    scanSilentActiveRuns,

    reconcileTaskWatchdogs,
    reconcileCostAccounting,

    buildRunOutputSilence,
    buildRunOutputSilences,

    tickTimers,
    tickAgentTimers,
    nextAgentTimerAt,
    tickIssueMonitors,
    nextIssueMonitorAt,

    cancelRun: (runId: string, reason?: string, options?: CancelRunOptions) =>
      cancelRunInternal(runId, reason, options),

    /**
     * Pause-only. Emits errorCode "agent_paused" unconditionally; its sole caller is the
     * agent pause route. For non-pause cancellations use cancelRun, or call the internal
     * cancelActiveForAgentInternal(agentId, reason, errorCode) with an explicit errorCode.
     */
    cancelActiveForAgent: (agentId: string, reason?: string) =>
      runControl.stopActiveRunsForAgentPause(agentId, reason, "agent_paused"),

    cancelInvocationsForAgents: (agentIds: string[], reason: string) =>
      cancelInvocationsForAgentsInternal(agentIds, reason),

    cancelBudgetScopeWork,

    getRunIssueSummary,

    getRunIssueControl,

    getActiveRunIssueControlForAgent,

    getActiveRunForAgent,

    getQueuedAssignmentRunForIssue,

    getActiveRunIssueSummaryForAgent,
  };
}
