import { withdrawContinuationOfStoppedRun } from "./cap-start.fork.js";
import { HttpError } from "../../errors.js";
import { settleProviderReturnedStopInput } from "../person-stop-before-turn.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { keptWarmCloseRecord } from "./kept-warm-close-record.fork.js";
import { settleOvertakenPersonStop } from "./native-person-stop-delivery.js";
import { notifyNativeEnvironmentSettlement } from "../native-environment-settlement-notifications.js";
import { isContextCompactionRun } from "../context-compaction.js";
import {
  isWorkspaceGitObjectMissing,
  isWorkspaceGitOperationInProgress,
  workspaceGitSettingRefusal,
  readWorkspaceFailureCause,
  workspaceSaveRestCause,
} from "./native-workspace-failure.js";
import { refusedGitRepositoryInWords } from "../remote-workspace-snapshot-archive.js";
import { notifyExternalAgentSettlement } from "../../modules/external-agents/index.js";
import { notifyNativeRecoveryNotices } from "../native-recovery-notice-notifications.js";
import { resolveCommittedNativeRecoveryNotices } from "./native-recovery-notices.js";
import { settleAnsweredFailureNotice } from "./answered-failure-notice.fork.js";
import { nativeLeaseHolder, notifyNativeTokenLeaseClaimed } from "./native-token-lease-settlement.js";
import { notifyNativeRunProjection } from "../native-run-projection-notifications.js";
import { projectCommittedRun, recoveredExecutionFailureMetadata, recoveredFailedLivenessFields, settleNativeTerminalWake } from "./native-run-projection.js";
import { wakeWorkspaceWaitersAfterRunEnded } from "../workspace-busy-wake-after-run-end.js";
import { promoteDeferredWorkIntentsAfterCommit } from "../work-intent-outbox.js";
import { notifyNativeResultCommit } from "../native-result-commit-notifications.js";
import { notifyRetainedNativeSessionCleanup } from "../retained-native-session-cleanup-notifications.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { notifyUnsafeWorkspaceExportRunChange } from "../unsafe-workspace-export-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "../unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../instruction-collection-notifications.js";
import { readRequiredQualityReview } from "../required-quality-review.js";
import { NativeDeliverableEvidenceError, validateNativeDeliverableEvidence } from "./native-deliverable-feedback.js";
import { persistValidFencedSchemaBlocksOnComment } from "./native-task-metadata.js";
import { answerCustody } from "../question-response-delivery.js";
import { OWN_QUESTION_UNANSWERED_REASON, pendingOwnQuestionId, reportsOnlyProviderMessage } from "./own-question-wait.js";
import { boardResponseWaitPresentsAnswer, conversationTurnPresentsAnswer, nativeInteractionResponsePath, pendingNativeGovernance } from "./native-governance.js";
import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { onboardingFirstTaskCompletionAllowed } from "../onboarding-first-task-admission.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { reconcileMuseNativeTerminalRun } from "./muse-terminal-reconciliation.js";
import { hasRetiredCaseHandoffContinuation, RETIRED_CASE_HANDOFF_CONTINUATION_CODE } from "./native-session-resume.js";
import { scheduledIssueMonitorWait } from "../issue-monitors.js";
import { hasPublishedGitHubReview, readInheritedGitHubReviewWait } from "../chat-channels/github/review-wait.js";
import { leavesOldReopenedAnswer } from "../chat-completion-delivery.js";
import { hasClearedNativeMonitorWait, readNativeMonitorDelivery, readNativePreservedMonitorWait, readNativeSupersededMonitorWait } from "./native-monitor-delivery.js";
import { isNativePlanWaitResult, readNativePlanWait } from "./native-plan-wait.js";
import { hasPendingNativeChildCompletion } from "./native-child-completion-delivery.js";
import { settleExternalConversation } from "../slack-conversation-lifecycle.js";
import { executionFailureRetryCount, executionRetryAttemptCount } from "../execution-recovery-attempt.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { wentBackUnheard } from "./last-saved-turn-pin.fork.js";
import { readPersistedNativeFailureEvidence } from "./native-provider-failure-evidence.js";
import { isOpenAiFlagRefusal, PROVIDER_POLICY_REFUSAL } from "./native-provider-failure.js";
import { readRefusedTurn, refusalRuleCovers } from "./model-after-refusal.fork.js";
import { applyNativeAcceptedOutcome, nativeEffectiveTerminal, readNativeAcceptedOutcome } from "./native-accepted-outcome.js";
import { NATIVE_TOOL_RECEIPT_LIMIT_CODE, cancelStoppedRunContinuation, nativeRunHasStopRequest, readPersistedNativeToolReceiptLimitStop, verifiedTurnSignalSequence } from "./native-tool-receipt-limit.js";
import { NATIVE_ENVIRONMENT_BLOCKER_CODE, NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE, isNativeEnvironmentBlocker } from "./native-environment-blocker.js";
import { hasQueuedChatRequest } from "./first-turn-queued-input.js";
import { PERSON_BLOCK_PRESERVED_REASON, personBlockedTaskDuringRun } from "./person-block.fork.js";
import { NATIVE_AGENT_BLOCKER_CONTINUATION_CODE, NATIVE_AGENT_BLOCKER_HANDOFF_CODE } from "./native-agent-blocker.js";
import { readUnreadSteeredMessages } from "./unread-steered-messages.js";
import { stoppedAsStalled } from "./kept-restart-source.fork.js";
import { cancelledByInterrupt, endedByStallInterrupt, ownCleanup, personOfRun, readStallTurnStop, stalledTurnDecision, stalledTurnEndKey, stalledTurnHold } from "../stalled-turn.fork.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE, NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE, NATIVE_TOOL_CALL_LIMIT_NOTICE } from "./native-tool-call-limit.js";
import { explainFailedRun, explainNativeTurnFailure, NATIVE_RUN_FAILED_UNEXPLAINED } from "./native-run-failure-explanation.js";
import { appendNativeProviderFailureLine, nativeProviderFailureLineFromText } from "./native-provider-failure-line.js";
import { NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE } from "./native-sandbox-disk-full.js";
import { nativeRunnerLostTurnMessage } from "./native-runner-lost.js";
import { dismissAutomaticCompletionReviews } from "./automatic-completion-reviews.js";
import { findSupersededExternalReviewRequests } from "./superseded-external-review-requests.js";
import { getNativeReviewAssignment, readNativeReviewAssignmentContext } from "./native-review-participant.js";
import { toolCallLoopContinuationKey } from "./repeated-tool-failure-guard.js";
import { conversationNativeDecision, isConversation, settleConversationTurnForRun } from "../agent-conversations.js";
import { acknowledgeChatCompletionReply, reportingReply } from "../chat-completion-delivery.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { COMPLETION_REVIEW_STAGE_REASON, completionReviewStageEntry } from "../issue-execution-policy.js";
import { randomUUID } from "node:crypto";
import { preserveNativeWorkspaceExportLease } from "./native-workspace-export-resume.js";
import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { laterConversationTurn, laterTurns } from "./native-response-presentation-query.js";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  completionContracts,
  heartbeatRuns,
  heartbeatRunEvents,
  issueComments,
  issueExecutionDecisions,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  statusDecisions,
  statusDecisionEffects,
  workAssessments,
  workspaceOperations,
} from "@paperclipai/db";
import { classifyNativeEvidence } from "./evidence-classifier.js";
import type { PrpIgnoredAttentionRequest, PrpTerminalState } from "@paperclipai/paperclip-runner";
import {
  arbitrateNativeStatus,
  NATIVE_RESPONSE_WAKE_WAITING_REASON,
  NATIVE_RUN_FAILED_CONTINUED_REASON,
  NATIVE_STATUS_ARBITER_POLICY_VERSION,
  nativeFinishRefusedContinuationKey,
  supersedeHandedOffDecision,
  supersedeStaleOwnerCompletion,
  type NativeAuthoritativeIssueStatus,
  gateDoneOnConfiguredReview,
} from "./status-arbiter.js";
import { recordNativeWorkAssessment } from "./work-assessments.js";
import {
  commitNativeStatusDecision,
  NativeStatusRaceError,
  nativeRunTurnStopRequested,
  type NativeStatusCommitFailpoint,
} from "./status-decision-committer.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { retryTransientLockContention } from "../transient-lock-contention.js";
import { preservedResultHasStop, readPreservedNativeResultFinalization, savedAcrossCompanyStop, stoppedByCompanyOnly } from "./preserved-native-result-finalization.js";
import { hasNewerIssueRun } from "./native-run-ownership.js";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { RUN_ANSWER_COPIES_DELETED_MARKER, RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { issueService } from "../issues.js";
import { publishChatPublicationCommitSignal } from "../chat-publication-reconciliation.js";
import { nativeSha256 } from "./canonical.js";
import { recordedWorkAt, workedAfter } from "./native-run-order.fork.js";
import { beginRunPhase, measureRunPhase, withRunResponsePresentationTiming } from "../execution-preparation-timing.js";
import {
  readNativeBoardResponseWaitOrigin,
  readNativeBoardResponseWaitSource,
} from "./native-board-response-wait.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { isNewTerminalRunFailure, reportRunFailure } from "../run-failure-report.js";
import { isPublishedGitHubReviewCompletionContinuation, readPublishedGitHubReviewCompletionContinuation, resolveExternalChatResponseWaitAuthorization } from "./chat-attachment-reuse.js";
import {
  authorizeNativeChatReviewPresentation,
  nativeChatReviewResponseText,
  hasMaterializedNativeReviewResponse,
  restoreNativeChatReviewPresentationInTransaction,
} from "./native-chat-review-presentation.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import {
  CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON,
  findHeartbeatRunCompletionComment,
  isExternalChatPresentationContext,
  readAcceptedTaskContinuationSummary,
  completedPlanProposalIds,
  readCompletedAssistantMessageCandidate,
  resolveHeartbeatRunResponse,
  selectHeartbeatRunFinalAgentMessage,
} from "../heartbeat-run-summary.js";
import { resolveChatRunPresentationAuthorizationReason } from "../chat-run-publications.js";
import { announceRunReply, settledResponsePublicationSql } from "./native-response-publication-receipt.js";
import { readSteeredChatReplies } from "./native-steered-chat-replies.js";
import { chatCommentaryBeforeCardEnabled, chatProseBesideCardEnabled, findCommentaryBeforeOwnCard, displayOnlyDecision, COMMENTARY_BEFORE_OWN_CARD, runHasOwnWaitingCard } from "../chat-prose-beside-card.js";
import { finalFollowsOwnCard } from "../answer-first-cards.fork.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { ensureNativePlanReviewCard } from "./native-plan-review-card.js";
import { hasChatRunOwnedProviderInteraction } from "../chat-interaction-arbitration.js";
import {
  authorizeCommittedChatResponse,
  CommittedChatResponseAuthorizationError,
} from "../durable-chat-wakeup.js";
import {
  isNativeRunnerOwnershipHeld,
  nativeRunnerOwnershipNotHeldCondition,
} from "./native-runner-ownership.js";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { redactNativeResultText } from "../../redaction.js";

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function authoritativeStatus(value: string): NativeAuthoritativeIssueStatus {
  if (
    ![
      "backlog",
      "todo",
      "in_progress",
      "in_review",
      "blocked",
      "done",
      "cancelled",
    ].includes(value)
  ) {
    throw new Error("native_issue_status_invalid");
  }
  return value as NativeAuthoritativeIssueStatus;
}

function isCommittedAuditOnlyRouting(value: unknown) {
  const receipts = record(value).nativeAttentionRouting;
  return (
    Array.isArray(receipts) &&
    receipts.length > 0 &&
    receipts.every((candidate) => {
      const receipt = record(candidate);
      const targets = receipt.materializedTargets;
      return (
        receipt.decisionId === null &&
        receipt.reasonCode === "attention_duplicate_suppressed" &&
        Array.isArray(targets) &&
        targets.length > 0
      );
    })
  );
}

export { projectNativeTerminalRunStatus } from "./native-run-projection.js";

/** Fact-based arbitration at the production finalization authority seam. */
export function resolveNativeFinalizerStatus(
  input: Parameters<typeof arbitrateNativeStatus>[0],
) {
  return arbitrateNativeStatus(input);
}

export { pendingNativeGovernance } from "./native-governance.js";

/**
 * Whether this run recorded the approval that completed the issue's final
 * execution-policy stage. Read from the saved decision row, never from the
 * model's report.
 */
export async function executionStageApprovedByRun(
  db: Db,
  run: { id: string; companyId: string; agentId: string },
  issue: { id: string; executionState: unknown },
): Promise<boolean> {
  const state = record(issue.executionState);
  if (state.status !== "completed" || state.lastDecisionOutcome !== "approved" || typeof state.lastDecisionId !== "string") return false;
  const [decision] = await db.select({ id: issueExecutionDecisions.id }).from(issueExecutionDecisions).where(and(
    eq(issueExecutionDecisions.id, state.lastDecisionId),
    eq(issueExecutionDecisions.companyId, run.companyId),
    eq(issueExecutionDecisions.issueId, issue.id),
    eq(issueExecutionDecisions.outcome, "approved"),
    eq(issueExecutionDecisions.actorAgentId, run.agentId),
    eq(issueExecutionDecisions.createdByRunId, run.id),
  )).limit(1);
  return Boolean(decision);
}

async function acceptedInteractionFromRun(input: {
  db: Db;
  companyId: string;
  issueId: string;
  runId: string;
}) {
  return input.db
    .select({ id: issueThreadInteractions.id })
    .from(issueThreadInteractions)
    .where(
      and(
        eq(issueThreadInteractions.companyId, input.companyId),
        eq(issueThreadInteractions.issueId, input.issueId),
        eq(issueThreadInteractions.sourceRunId, input.runId),
        eq(issueThreadInteractions.status, "accepted"),
      ),
    )
    .limit(1)
    .then((rows) => rows[0] ?? null);
}

export class NativeFinalizationDeferredError extends Error {
  constructor(readonly reason: "lease_busy" | "retry_not_due") {
    super(`native_finalization_${reason}`);
  }
}

async function claimCoordinator(input: {
  db: Db;
  runId: string;
  onlyWhenDue?: boolean;
  preserveProviderAttempt?: boolean;
}) {
  const leaseOwner = `native-finalizer:${randomUUID()}`;
  let now = new Date();
  const claimed = await input.db.transaction(async (tx) => {
    const coordinator = await tx
      .select()
      .from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, input.runId))
      .for("update")
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (!coordinator?.resultId) throw new Error("native_finalization_missing");
    if (coordinator.phase === "committed") {
      if (!coordinator.decisionId) {
        const run = await tx
          .select({ resultJson: heartbeatRuns.resultJson })
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.id, coordinator.runId),
              eq(heartbeatRuns.companyId, coordinator.companyId),
            ),
          )
          .limit(1)
          .then((rows) => rows[0] ?? null);
        if (!run || !isCommittedAuditOnlyRouting(run.resultJson)) {
          throw new Error("native_finalization_committed_outcome_missing");
        }
      }
      return { coordinator, leaseOwner: null };
    }
    if (coordinator.phase === "terminal_failure")
      throw new Error("native_finalization_terminal_failure");
    // Several servers share this row: judge and grant by the database clock,
    // read after the row lock, not by this host's clock from before the wait.
    if (crossProcessWorkEnabled()) {
      const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
      now = new Date(clock.now);
    }
    if (input.onlyWhenDue && coordinator.nextAttemptAt && coordinator.nextAttemptAt > now)
      throw new NativeFinalizationDeferredError("retry_not_due");
    if (
      coordinator.leaseOwner &&
      coordinator.leaseExpiresAt &&
      coordinator.leaseExpiresAt > now &&
      coordinator.leaseOwner !== leaseOwner
    )
      throw new NativeFinalizationDeferredError("lease_busy");
    if (coordinator.decisionId) await notifyNativeFinalizationWork(tx, coordinator);
    else await notifyNativeResultCommit(tx, coordinator);
    await notifyNativeTokenLeaseClaimed(tx, coordinator);
    const [updated] = await tx
      .update(nativeRunFinalizations)
      .set({
        leaseOwner,
        leaseExpiresAt: new Date(now.getTime() + 5 * 60_000),
        // This process, bound to the token, so a hard kill mid-finalization is
        // proven and settled on the shared ownership path. The controller_*
        // columns stay the executor's.
        leaseHolder: nativeLeaseHolder(leaseOwner),
        attempt:
          input.preserveProviderAttempt || coordinator.controllerBootId !== null
            ? coordinator.attempt
            : coordinator.attempt + 1,
        phase:
          coordinator.phase === "retryable_failure"
            ? coordinator.assessmentId
              ? "arbitrating"
              : "workspace_finalizing"
            : coordinator.phase,
        recoveryState: null,
        recoveryRequestId: null,
        failureCode: null,
        failureDetail: keptWarmCloseRecord, // Fork: upstream clears it whole.
        nextAttemptAt: null,
        updatedAt: now,
      })
      .where(eq(nativeRunFinalizations.runId, input.runId))
      .returning();
    if (!updated) throw new Error("native_finalization_claim_failed");
    return { coordinator: updated, leaseOwner };
  });
  return claimed;
}

export { readWorkspaceFailureCause };

function terminalFinalizationFailureMessage(failureCode: string, failureScope: "provider" | "workspace" | undefined,
  failureCause?: string | null, sandboxDiskFull = false) {
  const saveRestCause = failureCode === "native_workspace_sync_out_retry_exhausted"
    ? workspaceSaveRestCause(failureCause)
    : null;
  if (saveRestCause === "sandbox_disk_full") {
    return "Saving the workspace stopped because the sandbox disk is full. The agent's result is kept, and Paperclip "
      + "saves the files again from the retained sandbox without repeating the agent's work; follow the run's recovery "
      + `action if that cannot free enough space. Last cause: ${failureCause}`;
  }
  if (saveRestCause === "git_operation_in_progress") {
    return "Saving the workspace stopped because a Git operation is still in progress in the workspace. "
      + "The agent's result is kept; finish or abort the Git operation before saving the workspace. "
      + `Last cause: ${failureCause}`;
  }
  if (saveRestCause === "git_object_missing") {
    return `Saving the workspace stopped because a Git object is missing from ${refusedGitRepositoryInWords(failureCause)}. `
      + "The agent's result is kept. Paperclip does not repeat a save that fails the same way; restore the missing object "
      + `from a trusted copy of the repository, then follow the run's recovery action. Refused: ${failureCause}`;
  }
  if (saveRestCause === "git_repository_unreadable") {
    return `Saving the workspace stopped because Git cannot read ${refusedGitRepositoryInWords(failureCause)}. `
      + "The agent's result is kept. Paperclip does not repeat a save that fails the same way; repair the repository from a trusted copy, "
      + `or remove it if it is not needed, then follow the run's recovery action. Refused: ${failureCause}`;
  }
  if (saveRestCause === "unsupported_git_setting") {
    return "Saving the workspace stopped because a Git repository in the workspace has a setting or file that the save does not carry. "
      + "The agent's result is kept. Paperclip does not repeat a save that fails the same way; correct or remove that setting, "
      + `or remove the repository if it is not needed, then follow the run's recovery action. Refused: ${failureCause}`;
  }
  // Ours: the run's own Runner reported the full disk (native-session-executor.ts marks the run), though the save's
  // last error does not name it.
  if (failureCode === "native_workspace_sync_out_retry_exhausted" && sandboxDiskFull) {
    return "Saving the workspace failed because the sandbox disk is full: the agent filled the disk of its computer. "
      + "The agent's result is kept. Ask the agent to free space, for example by deleting files it no longer needs, then "
      + "follow the run's recovery action." + (failureCause ? ` Last cause: ${failureCause}` : "");
  }
  if (failureCode === "native_workspace_sync_out_retry_exhausted") {
    // This code also covers local-directory and plugin workspaces, so the
    // message stays general and defers to the recovery action's next step.
    return "Saving the workspace failed after 3 attempts. The agent's result is kept; follow the run's recovery action to repair the workspace."
      + (failureCause ? ` Last cause: ${failureCause}` : "");
  }
  if (failureCode === "native_workspace_sync_out_unrecoverable") {
    return "The sandbox holding unexported workspace changes is unavailable, so its files could not be saved.";
  }
  if (failureCode === "native_plugin_workspace_branch_mismatch") {
    return "Verifying the plugin workspace branch failed after 3 attempts. The agent's result is kept; follow the run's recovery action to repair the workspace branch and resume finalization.";
  }
  if (failureCode === "native_plugin_workspace_owner_mismatch") {
    return "Verifying the plugin workspace owner failed after 3 attempts. The agent's result is kept; follow the run's recovery action to repair workspace ownership and resume finalization.";
  }
  if (failureCode === "native_finalization_retry_exhausted") {
    return "Native run finalization failed after 3 attempts.";
  }
  if (failureCode === NATIVE_FINALIZATION_SUPERSEDED) {
    return "A newer run already decided this task, so this run's result was kept for reference and not applied.";
  }
  if (failureCode === "native_run_secret_protection_failed") {
    return "The run's output was withheld: secrets it was handed could not be read, so its result was not applied.";
  }
  return failureScope === "workspace"
    ? `Native workspace finalization failed (${failureCode}).`
    : `Native run finalization failed (${failureCode}).`;
}

export const NATIVE_FINALIZATION_SUPERSEDED = "native_finalization_superseded";

const PLUGIN_WORKSPACE_REPAIR_FAILURE_CODES = new Set([
  "native_plugin_workspace_branch_mismatch",
  "native_plugin_workspace_owner_mismatch",
]);

function priorRunErrorResultJsonPatch(failureCode: string) {
  return sql`case when ${heartbeatRuns.status} <> 'cancelled'
    and nullif(btrim(${heartbeatRuns.error}), '') is null
    and nullif(btrim(${heartbeatRuns.errorCode}), '') is not null
    and btrim(${heartbeatRuns.errorCode}) <> ${failureCode}
    then jsonb_build_object('priorRunErrorCode', btrim(${heartbeatRuns.errorCode}))
    else '{}'::jsonb end`;
}

/** The run columns that end a run whose finalization reached a terminal verdict. */
function terminalFinalizationRunPatch(input: {
  status: "succeeded" | "failed" | "cancelled"; failureCode: string; error: string; now: Date;
}) {
  return {
    // Stop can win after the failure's admission snapshot. The
    // UPDATE locks and evaluates the current row, not that snapshot.
    status: sql`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.status}
      else ${input.status} end`,
    finishedAt: sql`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.finishedAt}
      else coalesce(${heartbeatRuns.finishedAt}, ${input.now.toISOString()}::timestamptz) end`,
    // A failed run names its cause. Keep an earlier root cause when an error
    // message was already recorded, replace a bare mid-run errorCode (such as a
    // non-fatal authorization denial) with the finalization failure pair, and
    // leave a run that Stop already cancelled without a failure.
    ...(input.status === "failed"
      ? explainFailedRun(
          { errorCode: input.failureCode, error: input.error },
          { requireExistingError: true },
        )
      : {}),
  };
}

/**
 * Ends runs that an earlier release left `running` after retiring their
 * finalizer as superseded (`native_finalization_superseded`): the coordinator
 * is terminal, but the run kept holding its task and the runs queued behind
 * it. The durable verdict stands: the issue keeps the newer run's decision and
 * this result is never applied. The run only gets the terminal status the
 * retirement now writes itself.
 */
export async function endSupersededNativeFinalizationRuns(db: Db, runIds?: readonly string[]) {
  if (runIds && runIds.length === 0) return [];
  const candidates = await db.select({ runId: nativeRunFinalizations.runId })
    .from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
      eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(
      eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.status, "running"),
      eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, NATIVE_FINALIZATION_SUPERSEDED),
      nativeRunnerOwnershipNotHeldCondition(),
      runIds ? inArray(nativeRunFinalizations.runId, [...runIds]) : undefined,
    ))
    .limit(25);
  const ended: string[] = [];
  for (const { runId } of candidates) {
    const now = new Date();
    const updatedRun = await db.transaction(async (tx) => {
      // Match the finalizer's coordinator -> issue -> run lock order.
      const [coordinator] = await tx.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId)).for("update").limit(1);
      if (!coordinator || coordinator.phase !== "terminal_failure"
        || coordinator.failureCode !== NATIVE_FINALIZATION_SUPERSEDED) return null;
      await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, coordinator.issueId),
        eq(issues.companyId, coordinator.companyId))).for("update").limit(1);
      const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
        eq(heartbeatRuns.companyId, coordinator.companyId))).for("update").limit(1);
      if (!run || run.runtimeMode !== "native" || run.status !== "running" || isNativeRunnerOwnershipHeld(run)) return null;
      const detail = record(coordinator.failureDetail);
      const workspace = typeof detail.workspaceFinalizeAttempt === "number";
      const accepted = record(run.resultJson).prpRunTerminalState;
      const status = workspace ? "failed" as const
        : accepted === "succeeded" ? "succeeded" as const : accepted === "cancelled" ? "cancelled" as const : "failed" as const;
      await notifyNativeFinalizationWork(tx, { companyId: run.companyId, runId: run.id });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
      await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
      await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId: coordinator.issueId });
      await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
      await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
      await notifyUnsafeWorkspaceExportRunChange(tx, run);
      const [updated] = await tx.update(heartbeatRuns).set({
        executionStatusDeliveryId: randomUUID(),
        ...terminalFinalizationRunPatch({ status, failureCode: NATIVE_FINALIZATION_SUPERSEDED, now,
          error: terminalFinalizationFailureMessage(NATIVE_FINALIZATION_SUPERSEDED, workspace ? "workspace" : "provider") }),
        ...(status === "failed"
          ? { resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${priorRunErrorResultJsonPatch(NATIVE_FINALIZATION_SUPERSEDED)}` }
          : {}),
        updatedAt: now,
      }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "running"))).returning();
      if (updated) await settleNativeTerminalWake(tx as unknown as Db, updated);
      return updated ?? null;
    });
    if (!updatedRun) continue;
    ended.push(runId);
    await wakeWorkspaceWaitersAfterRunEnded(db, runId);
    await emitAgentTaskRun(db, updatedRun);
    if (updatedRun.status === "failed") void reportRunFailure(db, updatedRun);
  }
  return ended;
}

const NATIVE_FINALIZATION_RETRY_LIMIT = 3;
/**
 * Contention while applying a saved, accepted, provider-succeeded result is
 * transient. When its quick retries run out, the finalizer waits these longer
 * delays and tries the same saved result again, with no provider work, before
 * it hands the task to the board with a Retry. Bounded: one entry per delay.
 */
export const NATIVE_FINALIZATION_AUTOMATIC_BACKOFF_MS = [2 * 60_000, 10 * 60_000] as const;
const TRANSIENT_FINALIZATION_FAILURE_CODES = new Set(["status_cas_exhausted", "side_effect_planning_failed"]);
export const AUTOMATIC_FINALIZATION_BACKOFF_KIND = "automatic_finalization_backoff";

/** Failed finalizations of this run's saved result. Rows saved before the count existed start at zero. */
function readFinalizationFailureCount(resultJson: unknown) {
  const count = record(resultJson).finalizationFailureCount;
  return typeof count === "number" && Number.isInteger(count) && count >= 0 ? count : 0;
}

/**
 * Fork: whether this result booked a check, its files were recovered, and its task still stands on Blocked. Lifting that block
 * needs a proof, for example that no prerequisite has reopened. Tries that ran out have none, so the task stays Blocked; Retry
 * settles the same result again and brings the check back. A chat gets no check back, so it moves to In review as before.
 */
async function keepsRecoveredCheckBlocked(tx: Db, coordinator: typeof nativeRunFinalizations.$inferSelect,
  issue: Pick<typeof issues.$inferSelect, "status" | "conversationAgentId" | "conversationUserId"> | null | undefined) {
  if (issue?.status !== "blocked" || isConversation(issue) || !coordinator.resultId
    || !coordinator.recoveryHistory.some(entry => entry.kind === "preserved_result_finalization" && entry.resultId === coordinator.resultId)) return false;
  const [result] = await tx.select({ waitsFor: sql<string | null>`${nativeRunResults.resultJson}#>>'{result,continuation,kind}'` }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, coordinator.companyId), eq(nativeRunResults.id, coordinator.resultId)));
  return result?.waitsFor === "monitor";
}

async function recordRetryableFailure(input: {
  db: Db;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
  failureCode: string;
  message: string;
  nextAction: string;
  projectRunStatus?: boolean;
  failureScope?: "provider" | "workspace";
  permanent?: boolean;
  failureCause?: string | null;
}) {
  const now = new Date();
  const nextAttemptAt = new Date(now.getTime() + 30_000);
  const failureCause = readWorkspaceFailureCause(input.failureCause);
  const acceptedRunTerminalState = record(
    input.run.resultJson,
  ).prpRunTerminalState;
  const exhaustedRunStatus =
    acceptedRunTerminalState === "succeeded"
      ? ("succeeded" as const)
      : acceptedRunTerminalState === "cancelled"
        ? ("cancelled" as const)
        : ("failed" as const);
  let terminalRunToEmit: typeof heartbeatRuns.$inferSelect | null = null;
  const admitted = input;
  const failureActivity: ActivityPublication[] = [];
  const outcome = await retryTransientLockContention(() => input.db.transaction(async (tx) => {
    input = admitted;
    failureActivity.length = 0;
    terminalRunToEmit = null;
    // Admission snapshots cannot authorize a failure write after a different
    // owner committed success. Match status-committer lock ordering.
    const current = await tx.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, input.run.id),
      eq(nativeRunFinalizations.companyId, input.run.companyId),
    )).for("update").limit(1).then((rows) => rows[0] ?? null);
    if (!current) throw new Error("native_finalization_missing");
    // Audit-only attention first records an agent-owned invalid-result outcome;
    // its caller still needs to materialize the normal bounded recovery action.
    // Board-owned terminal repairs and late snapshots remain settled.
    const currentExportRetry = record(record(current.failureDetail).workspaceExportRetry).requestId;
    if (currentExportRetry && currentExportRetry !== record(record(input.coordinator.failureDetail).workspaceExportRetry).requestId) return current;
    const recoveryOwner = record(record(current.failureDetail).recoveryOwner);
    const pendingAgentRecovery = current.phase === "terminal_failure"
      && input.coordinator.phase === "terminal_failure"
      && recoveryOwner.kind === "agent" && recoveryOwner.agentId === input.run.agentId;
    if (current.phase === "committed"
      || (current.phase === "terminal_failure" && !pendingAgentRecovery)
      || current.leaseOwner !== input.coordinator.leaseOwner) return current;
    const [currentRun] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, input.run.id)).limit(1);
    if (!currentRun) throw new Error("native_finalization_run_missing");
    if (input.failureScope === "workspace") {
      const exported = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
        eq(workspaceOperations.companyId, input.run.companyId),
        eq(workspaceOperations.heartbeatRunId, input.run.id),
        eq(workspaceOperations.phase, "workspace_finalize"),
        eq(workspaceOperations.status, "succeeded"),
      )).limit(1);
      // The live exporter may have acquired ownership since the stale error
      // was raised, or already durably published a successful copyback.
      if (exported.length || record(currentRun.runnerProfileJson).nativeWorkspaceFinalizationOwner) return current;
    }
    input = { ...input, coordinator: current, run: currentRun };
    const issue = await tx
      .select({
        lastStatusDecisionId: issues.lastStatusDecisionId,
        status: issues.status, statusVersion: issues.statusVersion,
        assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
        conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
      })
      .from(issues)
      .where(
        and(
          eq(issues.id, input.coordinator.issueId),
          eq(issues.companyId, input.run.companyId),
        ),
      )
      .for("update")
      .limit(1)
      .then((rows) => rows[0] ?? null);
    const latestDecision = issue?.lastStatusDecisionId
      ? await tx
          .select({
            runId: workAssessments.runId,
          })
          .from(statusDecisions)
          .innerJoin(
            workAssessments,
            eq(statusDecisions.assessmentId, workAssessments.id),
          )
          .where(
            and(
              eq(statusDecisions.id, issue.lastStatusDecisionId),
              eq(statusDecisions.companyId, input.run.companyId),
            ),
          )
          .limit(1)
          .then((rows) => rows[0] ?? null)
      : null;
    // A finalizer belongs to one immutable run result. If a later run already
    // committed the issue's authoritative decision, this older coordinator is
    // audit-only: retrying or escalating it must never reopen the newer result.
    // Fork: later is the run that worked later. A run made earlier can wait and run last; its result still has to be applied.
    // If neither result has a delivered turn, the two claims alone need not be in work order. Keep the
    // original creation order then, as when the deciding run has no recorded work at all.
    const decidingRunId = latestDecision?.runId && latestDecision.runId !== input.run.id ? latestDecision.runId : null;
    const [deciding] = decidingRunId ? await tx.select({ createdAt: heartbeatRuns.createdAt,
      recorded: sql<boolean>`${recordedWorkAt()} is not null and exists (
        select 1 from ${heartbeatRunEvents} delivery where delivery.company_id = ${input.run.companyId}
          and delivery.run_id in (${input.run.id}, ${decidingRunId}) and delivery.event_type in ('turn.started', 'turn.accepted'))` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, decidingRunId), eq(heartbeatRuns.companyId, input.run.companyId))).limit(1) : [];
    const supersededByNewerRun = Boolean(deciding && (deciding.recorded
      ? await workedAfter(tx, { companyId: input.run.companyId, runId: input.run.id, otherRunId: decidingRunId! })
      : deciding.createdAt > input.run.createdAt));
    const priorFailureDetail = record(input.coordinator.failureDetail);
    const workspaceFinalizeAttempt =
      input.failureScope === "workspace"
        ? (typeof priorFailureDetail.workspaceFinalizeAttempt === "number" &&
          Number.isInteger(priorFailureDetail.workspaceFinalizeAttempt) &&
          priorFailureDetail.workspaceFinalizeAttempt >= 0
            ? priorFailureDetail.workspaceFinalizeAttempt
            : 0) + 1
        : null;
    // Finalization has its own budget. `coordinator.attempt` counts provider
    // attempts, so a run resumed three times after restarts would otherwise
    // turn its first transient finalization failure into a terminal one and
    // strand an accepted result. The count lives on the run's result because
    // every claim clears the coordinator's failure detail.
    let finalizationFailureCount = input.failureScope === "workspace"
      ? null
      : readFinalizationFailureCount(input.run.resultJson) + 1;
    const nonRetryableWorkspaceCause =
      input.failureScope === "workspace" && workspaceSaveRestCause(failureCause) !== null;
    const budgetExhausted =
      input.permanent === true ||
      nonRetryableWorkspaceCause ||
      (workspaceFinalizeAttempt !== null
        ? workspaceFinalizeAttempt >= 3
        : finalizationFailureCount! >= NATIVE_FINALIZATION_RETRY_LIMIT);
    // A saved, accepted, provider-succeeded result that only lost status races
    // is re-applied after a longer delay instead of stranding the task. Each
    // delay is used once; the result is never recreated and no provider runs.
    const automaticBackoffsUsed = input.coordinator.recoveryHistory
      .filter((entry) => entry.kind === AUTOMATIC_FINALIZATION_BACKOFF_KIND).length;
    const automaticBackoffMs = budgetExhausted && !supersededByNewerRun && input.permanent !== true
      && input.failureScope !== "workspace" && Boolean(input.coordinator.resultId)
      && acceptedRunTerminalState === "succeeded" && input.run.status !== "cancelled"
      && !preservedResultHasStop(input.run.resultJson)
      // Fork: nor after any Stop of a person, also one that came after the answer.
      && record(input.run.resultJson?.personStop).requestedAt === undefined
      && TRANSIENT_FINALIZATION_FAILURE_CODES.has(input.failureCode)
      ? NATIVE_FINALIZATION_AUTOMATIC_BACKOFF_MS[automaticBackoffsUsed] ?? null
      : null;
    const exhausted = budgetExhausted && automaticBackoffMs === null;
    if (automaticBackoffMs !== null) {
      nextAttemptAt.setTime(now.getTime() + automaticBackoffMs);
      finalizationFailureCount = 0;
    }
    const phase =
      supersededByNewerRun || exhausted
        ? ("terminal_failure" as const)
        : ("retryable_failure" as const);
    const pluginWorkspaceRepairFailure =
      input.failureScope === "workspace"
      && PLUGIN_WORKSPACE_REPAIR_FAILURE_CODES.has(input.failureCode);
    const failureCode = supersededByNewerRun
      ? NATIVE_FINALIZATION_SUPERSEDED
      : input.permanent || pluginWorkspaceRepairFailure
        ? input.failureCode
        : exhausted
          ? input.failureScope === "workspace"
            ? "native_workspace_sync_out_retry_exhausted"
            : "native_finalization_retry_exhausted"
          : input.failureCode;
    await notifyNativeFinalizationWork(tx, { companyId: input.run.companyId, runId: input.run.id });
    if (phase === "terminal_failure") await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, input.run.companyId);
    if (phase === "terminal_failure" && failureCode === "native_workspace_sync_out_unsafe_archive") {
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.run.companyId, issueId: input.coordinator.issueId });
    }
    await notifyExecutionRunWork(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyChatRunMilestones(tx, { companyId: input.run.companyId, issueId: input.coordinator.issueId });
    await tx
      .update(nativeRunFinalizations)
      .set({
        phase,
        leaseOwner: null,
        leaseExpiresAt: null,
        failureCode,
        failureDetail: {
          message: input.message.slice(0, 2_000),
          originalFailureCode: input.failureCode,
          ...(failureCause ? { failureCause } : {}),
          ...(priorFailureDetail.workspaceExportRetry ? { workspaceExportRetry: priorFailureDetail.workspaceExportRetry } : {}),
          ...(workspaceFinalizeAttempt === null
            ? {}
            : { workspaceFinalizeAttempt }),
          recoveryOwner: supersededByNewerRun
            ? { kind: "none", reason: "newer_native_decision" }
            : exhausted
              ? { kind: "board" }
              : { kind: "agent", agentId: input.run.agentId },
          nextAction: input.nextAction,
        },
        nextAttemptAt: supersededByNewerRun || exhausted ? null : nextAttemptAt,
        ...(automaticBackoffMs === null ? {} : {
          recoveryHistory: [...input.coordinator.recoveryHistory, {
            kind: AUTOMATIC_FINALIZATION_BACKOFF_KIND, resultId: input.coordinator.resultId,
            previousFailureCode: input.failureCode, delayMs: automaticBackoffMs,
            nextAttemptAt: nextAttemptAt.toISOString(), at: now.toISOString(),
          }],
        }),
        updatedAt: now,
      })
      .where(eq(nativeRunFinalizations.runId, input.run.id));
    // A superseded finalizer is retired, so its run ends too: left running it
    // would hold the task and every run queued behind it forever. The issue
    // keeps the newer run's decision; this result is never applied.
    const projectsTerminalStatus =
      (exhausted || supersededByNewerRun) && input.projectRunStatus;
    if (projectsTerminalStatus && !supersededByNewerRun && input.failureScope === "workspace" && !pluginWorkspaceRepairFailure) {
      await preserveNativeWorkspaceExportLease(tx as unknown as Db, input.run, input.coordinator.resultId);
    }
    if (projectsTerminalStatus) await notifyInstructionCollection(tx, { companyId: input.run.companyId, runId: input.run.id });
    if (projectsTerminalStatus) await notifyCancelledWorkspacePreservation(tx, { companyId: input.run.companyId, runId: input.run.id });
    if (projectsTerminalStatus) await notifyUnsafeWorkspaceExportRunChange(tx, input.run);
    // A withheld result never reads as done: the run fails and the task stays blocked for a person.
    const withheld = failureCode === "native_run_secret_protection_failed";
    const terminalRunStatus = input.failureScope === "workspace" || withheld ? "failed" : exhaustedRunStatus;
    const priorRunErrorPatch = projectsTerminalStatus && terminalRunStatus === "failed"
      ? priorRunErrorResultJsonPatch(failureCode)
      : sql`'{}'::jsonb`;
    const [updatedRun] = await tx
      .update(heartbeatRuns)
      .set({
        executionStatusDeliveryId: randomUUID(),
        ...(projectsTerminalStatus
          ? terminalFinalizationRunPatch({ status: terminalRunStatus, failureCode, now,
              error: terminalFinalizationFailureMessage(failureCode, input.failureScope, failureCause,
                record(input.run.resultJson).sandboxDiskFull !== undefined) })
          : {}),
        nativePhase: phase,
        nativePhaseUpdatedAt: now,
        // Preserve concurrent cancellation and accounting receipts while
        // recording the finalizer's own failure history.
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
          finalizationPhase: phase,
          failureCode,
          originalFailureCode: input.failureCode,
          // The latest attempt's redacted cause; cleared when it named none.
          failureCause,
          ...(finalizationFailureCount === null ? {} : { finalizationFailureCount }),
          nextAttemptAt: supersededByNewerRun || exhausted ? null : nextAttemptAt.toISOString(),
        })}::jsonb || ${priorRunErrorPatch}`,
        updatedAt: now,
      })
      .where(eq(heartbeatRuns.id, input.run.id))
      .returning();
    if (projectsTerminalStatus && updatedRun) await settleNativeTerminalWake(tx as unknown as Db, updatedRun);
    if (projectsTerminalStatus) terminalRunToEmit = updatedRun ?? null;
    let workspaceFinalizationBlock: Record<string, unknown> | undefined;
    if (supersededByNewerRun) {
      await issueRecoveryActionService(
        tx as unknown as Db,
      ).resolveActiveForIssue(
        {
          companyId: input.run.companyId,
          sourceIssueId: input.coordinator.issueId,
          cause: input.failureCode,
          fingerprint: nativeSha256({
            runId: input.run.id,
            failureCode: input.failureCode,
          }),
          status: "resolved",
          outcome: "false_positive",
          resolutionNote:
            "A newer native run already committed the authoritative issue decision; the stale finalizer was retired without changing issue state.",
        },
        tx,
      );
    } else if (exhausted) {
      // Stop ends the turn, not the task. Workspace and secret protections
      // still require a block even if the person stopped the turn.
      const mustBlock = input.failureScope === "workspace" || withheld;
      // A delayed export may still owe files after the task was closed or handed on.
      const preserve = (!mustBlock && (record(input.run.resultJson?.personStop).requestedAt !== undefined || await keepsRecoveredCheckBlocked(tx as unknown as Db, input.coordinator, issue)))
        || (input.failureScope === "workspace" && !!issue && (issue.status === "cancelled" || issue.status === "done"
          || issue.assigneeAgentId !== input.run.agentId || !!issue.assigneeUserId));
      const blocked = preserve ? issue : await issueService(tx as unknown as Db).update(
        input.coordinator.issueId, { status: mustBlock ? "blocked" : "in_review" }, tx,
      );
      if (issue && blocked) await logActivity(tx as unknown as Db, {
        companyId: input.run.companyId, actorType: "system", actorId: "native-run-finalizer",
        action: preserve ? "issue.status_decision_recorded" : "issue.updated",
        entityType: "issue", entityId: input.coordinator.issueId, issueId: input.coordinator.issueId,
        runId: input.run.id, details: { source: "native_finalization", reasonCode: failureCode,
          fromStatus: issue.status, toStatus: blocked.status },
      }, failureActivity);
      if (input.failureScope === "workspace" && issue && blocked?.status === "blocked"
        && !["blocked", "done", "cancelled"].includes(issue.status)
        && issue.assigneeAgentId === input.run.agentId && !issue.assigneeUserId
        && updatedRun && (stoppedByCompanyOnly(updatedRun) || (updatedRun.status !== "cancelled" && !preservedResultHasStop(updatedRun.resultJson)))
        && input.coordinator.resultId && input.run.completionContractId && input.run.completionContractSha256) {
        const [accepted] = await tx.select({ id: nativeRunResults.id, sha256: nativeRunResults.canonicalSha256 })
          .from(nativeRunResults).where(and(eq(nativeRunResults.companyId, input.run.companyId),
            eq(nativeRunResults.issueId, input.coordinator.issueId), eq(nativeRunResults.runId, input.run.id),
            eq(nativeRunResults.id, input.coordinator.resultId), eq(nativeRunResults.schemaStatus, "accepted"),
            eq(nativeRunResults.completionContractId, input.run.completionContractId))).limit(1);
        if (accepted) workspaceFinalizationBlock = {
          schema: "paperclip.native-workspace-finalization-block.v1",
          companyId: input.run.companyId, issueId: input.coordinator.issueId,
          runId: input.run.id, agentId: input.run.agentId, resultId: accepted.id, resultSha256: accepted.sha256,
          contractId: input.run.completionContractId, contractSha256: input.run.completionContractSha256,
          identityContextId: input.run.activeIdentityContextId, responsibleUserId: input.run.responsibleUserId,
          statusVersion: Number(blocked.statusVersion), priorDecisionId: issue.lastStatusDecisionId,
        };
      }
    }
    if (!supersededByNewerRun) {
      await issueRecoveryActionService(tx as unknown as Db).upsertSourceScoped({
        companyId: input.run.companyId,
        sourceIssueId: input.coordinator.issueId,
        kind: "active_run_watchdog",
        ownerType: exhausted ? "board" : "agent",
        ownerAgentId: exhausted ? null : input.run.agentId,
        returnOwnerAgentId: input.run.agentId,
        cause: failureCode,
        fingerprint: nativeSha256({ runId: input.run.id, failureCode }),
        evidence: {
          runId: input.run.id,
          ...(workspaceFinalizationBlock ? { workspaceFinalizationBlock } : {}),
          coordinatorAttempt: input.coordinator.attempt,
          ...(workspaceFinalizeAttempt === null
            ? {}
            : { workspaceFinalizeAttempt }),
          originalFailureCode: input.failureCode,
        },
        nextAction: exhausted
          ? input.permanent || nonRetryableWorkspaceCause
            ? input.nextAction
            : `Finalization retry budget exhausted. ${input.nextAction}`
          : input.nextAction,
        wakePolicy: exhausted
          ? null
          : {
              kind: "resume_native_run",
              runId: input.run.id,
              notBefore: nextAttemptAt.toISOString(),
            },
        // A delayed backoff resets this round's failure count. Do not spend
        // a second, independent watchdog budget while a retry is scheduled.
        attemptCount: !exhausted && finalizationFailureCount !== null ? finalizationFailureCount : undefined,
        maxAttempts: NATIVE_FINALIZATION_RETRY_LIMIT,
        supersedeOnIdentityChange: true,
      });
    }
    return {
      phase,
      failureCode,
      nextAttemptAt: supersededByNewerRun || exhausted ? null : nextAttemptAt,
    };
  }));
  for (const publication of failureActivity) publishActivity(publication);
  if (terminalRunToEmit) {
    // The status written above is terminal. Do not rely on the run's earlier
    // status: the wake re-reads the committed row and is harmless if repeated.
    await wakeWorkspaceWaitersAfterRunEnded(input.db, (terminalRunToEmit as typeof heartbeatRuns.$inferSelect).id);
    await emitAgentTaskRun(input.db, terminalRunToEmit);
    void reportRunFailure(input.db, terminalRunToEmit);
  }
  return {
    ...input.coordinator,
    ...outcome,
  };
}

/** Converts malformed or incomplete persisted finalization state into named recovery. */
export async function recordNativeFinalizationFailure(input: {
  db: Db;
  runId: string;
  error: unknown;
  projectRunStatus?: boolean;
  failureScope?: "provider" | "workspace";
  permanent?: boolean;
  failureCause?: string | null;
}) {
  const [run, coordinator] = await Promise.all([
    input.db
      .select()
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, input.runId))
      .limit(1)
      .then((rows) => rows[0] ?? null),
    input.db
      .select()
      .from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, input.runId))
      .limit(1)
      .then((rows) => rows[0] ?? null),
  ]);
  if (!run || run.runtimeMode !== "native" || !coordinator) throw input.error;
  const message =
    input.error instanceof Error ? input.error.message : String(input.error);
  if (message === "native_finalization_lease_busy") return coordinator;
  const failureCode = message.startsWith("native_")
    ? message
    : "native_finalization_invalid";
  return recordRetryableFailure({
    db: input.db,
    run,
    coordinator,
    failureCode,
    message,
    nextAction:
      input.failureScope === "workspace"
        && (message === "native_plugin_workspace_branch_mismatch" || message === "native_plugin_workspace_owner_mismatch")
        ? "Repair the plugin workspace branch or owner, then resume finalization without another provider turn."
        : input.failureScope === "workspace"
          ? input.permanent
            ? "Restore the exact sandbox containing the unexported workspace changes, or resolve the task manually from durable evidence."
            : isWorkspaceGitOperationInProgress(readWorkspaceFailureCause(input.failureCause))
              ? "Finish or abort the in-progress Git operation in the workspace, then retry saving the workspace; do not submit another provider turn."
            : isWorkspaceGitObjectMissing(readWorkspaceFailureCause(input.failureCause))
              ? `Restore the Git object missing from ${refusedGitRepositoryInWords(input.failureCause)}, from a trusted copy, then retry saving the workspace; do not submit another provider turn.`
            : workspaceSaveRestCause(readWorkspaceFailureCause(input.failureCause)) === "git_repository_unreadable"
              ? `Repair or remove ${refusedGitRepositoryInWords(input.failureCause)}, which Git cannot read, then retry saving the workspace; do not submit another provider turn.`
            : workspaceGitSettingRefusal(readWorkspaceFailureCause(input.failureCause))
              ? `Correct or remove the refused Git setting (${readWorkspaceFailureCause(input.failureCause)}), then retry saving the workspace; do not submit another provider turn.`
              // No page offers a separate export-retry control (paperclipai/paperclip#15824): name the task's own recovery path.
              : "Open the task and follow its file recovery instructions to save the files from the retained sandbox. If Retry is available, use it; do not submit another provider turn."
        : "Repair the persisted native result or contract discriminator, then resume finalization from the coordinator.",
    projectRunStatus: input.projectRunStatus,
    failureScope: input.failureScope,
    permanent: input.permanent,
    failureCause: input.failureCause,
  });
}


async function materializeNativeReviewResponse(db: Db, runId: string, dbOrTx: Db = db) {
  const [run] = await dbOrTx
    .select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      nativeIssueId: heartbeatRuns.nativeIssueId, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId))
    .limit(1);
  if (!run?.nativeIssueId || !run.resultJson?.externalChatReviewPresentation)
    return null;
  const decisionId = record(
    run.resultJson.externalChatReviewPresentation,
  ).decisionId;
  if (
    typeof decisionId !== "string" ||
    (await hasMaterializedNativeReviewResponse(dbOrTx, {
      companyId: run.companyId,
      issueId: run.nativeIssueId,
      runId,
      decisionId,
    }))
  )
    return null;
  // The whole accepted summary, masked: the run's stored copy is bounded to the protocol limit.
  const summary = await nativeChatReviewResponseText(dbOrTx, { companyId: run.companyId, runId, resultJson: run.resultJson });
  if (
    typeof summary !== "string" ||
    !(await authorizeNativeChatReviewPresentation(dbOrTx, {
      companyId: run.companyId,
      issueId: run.nativeIssueId,
      runId,
      resultJson: run.resultJson,
    }))
  )
    return null;
  const comment = await issueService(db).addComment(
    run.nativeIssueId,
    summary,
    { agentId: run.agentId, runId },
    {
      authorizationReason: "allow_chat_run_presentation",
    },
    dbOrTx,
  );
  await persistValidFencedSchemaBlocksOnComment(dbOrTx, run.companyId, comment.id, summary);
  return run;
}

function publishNativeReviewResponse(run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "nativeIssueId">) {
  publishChatPublicationCommitSignal({ companyId: run.companyId, issueId: run.nativeIssueId!,
    runId: run.id, agentId: run.agentId, eventType: "run.presentation.resolved" });
}

async function materializeCommittedReviewResponse(db: Db, runId: string) {
  try {
    const run = await materializeNativeReviewResponse(db, runId);
    if (run) publishNativeReviewResponse(run);
  } catch (error) {
    logger.warn({ runId, error }, "Committed chat review response is awaiting presentation retry");
  }
}

export function distinctIndexedRunEventSourcesSql(runId: string) {
  return sql`with recursive distinct_sources as (
    (
      select source_instance_id, 1 as depth
      from heartbeat_run_events
      where run_id = ${runId}::uuid
        and source_instance_id is not null
        and source_seq is not null
      order by source_instance_id asc
      limit 1
    )
    union all
    select next_source.source_instance_id, ds.depth + 1
    from distinct_sources ds
    cross join lateral (
      select e.source_instance_id
      from heartbeat_run_events e
      where e.run_id = ${runId}::uuid
        and e.source_instance_id is not null
        and e.source_seq is not null
        and e.source_instance_id > ds.source_instance_id
      order by e.source_instance_id asc
      limit 1
    ) next_source
    where ds.depth < 17
  )
  select source_instance_id from distinct_sources`;
}

export function confirmControlPlaneRunEventSourceQuery(
  db: Db,
  input: { companyId: string; runId: string; sourceInstanceId: string },
) {
  return db
    .select({ id: heartbeatRunEvents.id })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, input.runId),
        eq(heartbeatRunEvents.sourceInstanceId, input.sourceInstanceId),
        isNotNull(heartbeatRunEvents.sourceInstanceId),
        isNotNull(heartbeatRunEvents.sourceSeq),
        sql`${heartbeatRunEvents.payload}->'prpEvent'->>'sourceKind' = 'control_plane'`,
      ),
    )
    .orderBy(asc(heartbeatRunEvents.sourceSeq))
    .limit(1);
}

export async function acceptedResponseDigestMatches(
  db: Db,
  run: Pick<typeof heartbeatRuns.$inferSelect,
    "id" | "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId" |
    "completionContractId" | "completionContractSha256" | "runnerInstanceId">,
  accepted: typeof nativeRunResults.$inferSelect,
): Promise<boolean> {
  const envelope = record(accepted.resultJson);
  const canonical = {
    result: envelope.result,
    terminal: envelope.terminal,
    turnId: accepted.turnId,
  };
  const fingerprint = nativeSha256({
    runId: run.id,
    completionContractSha256: run.completionContractSha256,
    canonicalSha256: accepted.canonicalSha256,
  });
  if (
    `sha256:${nativeSha256(canonical)}` === accepted.canonicalSha256 &&
    `sha256:${fingerprint}` === accepted.serverFingerprint
  )
    return true;
  if (accepted.serverFingerprint !== fingerprint) return false;
  const matchesSource = (sourceInstanceId: unknown) =>
    typeof sourceInstanceId === "string" &&
    nativeSha256({
      binding: {
        companyId: run.companyId,
        issueId: run.nativeIssueId,
        runId: run.id,
        agentId: run.agentId,
        sessionId: run.nativeSessionId,
        completionContractId: run.completionContractId,
        completionContractSha256: run.completionContractSha256,
        sourceInstanceId: run.runnerInstanceId,
        controlPlaneSourceInstanceId: sourceInstanceId,
      },
      ...canonical,
    }) === accepted.canonicalSha256;
  if (typeof db.execute === "function") {
    const indexedRows = await db.execute(distinctIndexedRunEventSourcesSql(run.id));
    if (indexedRows.length > 0 && indexedRows.length <= 16) {
      const matched = indexedRows.find((row) => matchesSource(row.source_instance_id));
      if (matched && typeof matched.source_instance_id === "string") {
        const [confirmed] = await confirmControlPlaneRunEventSourceQuery(db, {
          companyId: run.companyId,
          runId: run.id,
          sourceInstanceId: matched.source_instance_id,
        });
        if (confirmed) return true;
      }
    }
  }
  const sources = await db
    .selectDistinct({ sourceInstanceId: heartbeatRunEvents.sourceInstanceId })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, run.companyId),
        eq(heartbeatRunEvents.runId, run.id),
        sql`${heartbeatRunEvents.payload}->'prpEvent'->>'sourceKind' = 'control_plane'`,
      ),
    )
    .limit(17);
  if (sources.length > 16) return false;
  return sources.some(({ sourceInstanceId }) => matchesSource(sourceInstanceId));
}

async function hasLaterAppliedStatusDecision(db: Db, input: {
  companyId: string; issueId: string; decision: { decisionVersion: number };
}) {
  const [later] = await db.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
    eq(statusDecisions.companyId, input.companyId),
    eq(statusDecisions.issueId, input.issueId),
    eq(statusDecisions.applicationState, "applied"),
    gt(statusDecisions.decisionVersion, input.decision.decisionVersion),
  )).limit(1);
  return Boolean(later);
}

// A later turn of the conversation that started replaced this turn, even after
// it released the execution run (for example, it failed at setup).
async function laterConversationTurnStarted(db: Db, run: {
  id: string; companyId: string; agentId: string; issueId: string;
}) {
  // Compare stored timestamps; a JavaScript Date drops their microseconds.
  const [turn] = await db.select({ id: laterTurns.id }).from(laterTurns)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.agentId, run.agentId)))
    .where(laterConversationTurn(run.issueId)).limit(1);
  return Boolean(turn);
}

/** Recover only the already accepted answer. Neither issue disposition nor
 * provider state is repaired here; an unsafe native session stays quarantined. */
export async function repairCommittedNativeChatResponse(
  db: Db,
  input: { companyId: string; issueId: string; runId: string },
): Promise<boolean> {
  try {
    return await recoverCommittedNativeChatResponse(db, input);
  } catch (error) {
    logger.warn(
      { runId: input.runId, error },
      "Committed chat response is awaiting presentation retry",
    );
    return false;
  }
}

export async function recoverCommittedNativeChatResponse(
  db: Db,
  input: { companyId: string; issueId: string; runId: string; onlyWhenDue?: boolean },
): Promise<boolean> {
  return withRunResponsePresentationTiming(input.runId, () => recoverCommittedNativeChatResponseInScope(db, input));
}

// The live path opts in to the same locked transaction as recovery, without
// letting it publish ordinary one-answer runs or settle the live owner's turn.
export async function materializeCommittedSteeredChatReplies(
  db: Db,
  scope: { companyId: string; issueId: string; runId: string },
) {
  return withRunResponsePresentationTiming(scope.runId,
    () => recoverCommittedNativeChatResponseInScope(db, { ...scope, steeredRepliesOnly: true }));
}

async function recoverCommittedNativeChatResponseInScope(
  db: Db,
  input: { companyId: string; issueId: string; runId: string; onlyWhenDue?: boolean; steeredRepliesOnly?: boolean },
): Promise<boolean> {
  const replyActivity: ActivityPublication[] = [];
  let agentId: string | null = null;
  let materialized = false;
  let conversationReply = false;
  let settledWithoutReply = false;
  let promotionHeld = null as { companyId: string; issueId: string } | null;
  const entered = beginRunPhase("response.transaction.entry");
  try {
    materialized = await measureRunPhase("response.transaction", () => db.transaction(async (transaction) => {
      entered();
      const tx = transaction as unknown as Db;


      const [coordinator] = await tx
        .select()
        .from(nativeRunFinalizations)
        .where(
          and(
            eq(nativeRunFinalizations.runId, input.runId),
            eq(nativeRunFinalizations.companyId, input.companyId),
            eq(nativeRunFinalizations.issueId, input.issueId),
            eq(nativeRunFinalizations.phase, "committed"),
            isNull(nativeRunFinalizations.leaseOwner),
          ),
        )
        .for("update");
      if (
        !coordinator?.resultId ||
        !coordinator.decisionId ||
        !coordinator.assessmentId
      )
        return false;
      const [issue] = await tx
        .select()
        .from(issues)
        .where(
          and(
            eq(issues.id, input.issueId),
            eq(issues.companyId, input.companyId),
          ),
        )
        .for("update");
      if (!issue) return false;
      const [run] = await tx
        .select({
          id: heartbeatRuns.id,
          companyId: heartbeatRuns.companyId,
          agentId: heartbeatRuns.agentId,
          responsibleUserId: heartbeatRuns.responsibleUserId,
          nativeIssueId: heartbeatRuns.nativeIssueId,
          nativeSessionId: heartbeatRuns.nativeSessionId,
          completionContractId: heartbeatRuns.completionContractId,
          completionContractSha256: heartbeatRuns.completionContractSha256,
          runnerInstanceId: heartbeatRuns.runnerInstanceId,
          runtimeMode: heartbeatRuns.runtimeMode,
          status: heartbeatRuns.status,
          errorCode: heartbeatRuns.errorCode,
          nativePhase: heartbeatRuns.nativePhase,
          finishedAt: heartbeatRuns.finishedAt,
          resultJson: heartbeatRuns.resultJson,
          contextSnapshot: sql<Record<string, unknown> | null>`case when ${heartbeatRuns.contextSnapshot} is null then null
            else jsonb_build_object(
              'skipIssueComment', ${heartbeatRuns.contextSnapshot}->'skipIssueComment',
              'issueId', ${heartbeatRuns.contextSnapshot}->'issueId',
              'conversationSessionGeneration', ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration',
              'source', ${heartbeatRuns.contextSnapshot}->'source',
              'externalChatContinuation', ${heartbeatRuns.contextSnapshot}->'externalChatContinuation',
              'wakeCommentId', ${heartbeatRuns.contextSnapshot}->'wakeCommentId',
              'wakeCommentIds', ${heartbeatRuns.contextSnapshot}->'wakeCommentIds',
              'firstTurnQueuedInput', ${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput',
              'chatCompletionDeliveryIds', ${heartbeatRuns.contextSnapshot}->'chatCompletionDeliveryIds',
              'paperclipWake', jsonb_build_object('externalInteractionContinuation',
                ${heartbeatRuns.contextSnapshot} #> '{paperclipWake,externalInteractionContinuation}')
            ) end`,
        })
        .from(heartbeatRuns)
        .where(
          and(
            eq(heartbeatRuns.id, input.runId),
            eq(heartbeatRuns.companyId, input.companyId),
            eq(heartbeatRuns.nativeIssueId, input.issueId),
            eq(heartbeatRuns.runtimeMode, "native"),
          ),
        )
        .for("update");
      if (
        !run ||
        isNativeRunnerOwnershipHeld(run) ||
        !["succeeded", "failed", "timed_out"].includes(run.status) ||
        !run.finishedAt
      )
        return false;
      // The task can change hands between committing a rescued turn and posting its reply.
      const savedAfterStop = savedAcrossCompanyStop(run);
      if ((savedAfterStop || coordinator.recoveryHistory.some(entry => entry.kind === "preserved_result_finalization"))
        && (issue.status === "cancelled" || issue.assigneeAgentId !== run.agentId || issue.assigneeUserId)) return false;
      // An existing selected answer, including a subsequently deleted one, must
      // never be replaced or resurrected by a background presentation repair.
      const recordedPresentation = record(record(run.resultJson).presentationDecision);
      if (
        typeof recordedPresentation.commentId === "string" ||
        (recordedPresentation.commentAction !== undefined && recordedPresentation.commentAction !== "create") ||
        record(run.contextSnapshot).skipIssueComment === true
      )
        return false;
      // Fork: a turn that the watchdog interrupted has no answer. The thread says so in Paperclip's own name (tellOfStalledTurn).
      if (await endedByStallInterrupt(tx, run)) return false;
      // Asked only where an answer that isn't in the thread yet is about to be posted.
      const tooLateToPost = async () => !input.steeredRepliesOnly && await leavesOldReopenedAnswer(tx, run);
      if (input.onlyWhenDue) {
        if (coordinator.nextAttemptAt && coordinator.nextAttemptAt.getTime() > Date.now()) return false;
        const [pendingEffect] = await tx.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
          eq(statusDecisionEffects.companyId, input.companyId),
          eq(statusDecisionEffects.issueId, input.issueId),
          eq(statusDecisionEffects.decisionId, coordinator.decisionId),
          inArray(statusDecisionEffects.deliveryState, ["pending", "failed"]),
        )).limit(1);
        if (pendingEffect) return false;
      }
      const [accepted] = await tx
        .select()
        .from(nativeRunResults)
        .where(
          and(
            eq(nativeRunResults.id, coordinator.resultId),
            eq(nativeRunResults.runId, run.id),
            eq(nativeRunResults.companyId, input.companyId),
            eq(nativeRunResults.issueId, input.issueId),
            eq(
              nativeRunResults.completionContractId,
              run.completionContractId!,
            ),
            eq(nativeRunResults.schemaStatus, "accepted"),
          ),
        )
        .for("share");
      const [decision] = await tx
        .select()
        .from(statusDecisions)
        .where(
          and(
            eq(statusDecisions.id, coordinator.decisionId),
            eq(statusDecisions.runId, run.id),
            eq(statusDecisions.companyId, input.companyId),
            eq(statusDecisions.issueId, input.issueId),
            eq(statusDecisions.assessmentId, coordinator.assessmentId),
          ),
        )
        .for("share");
      const envelope = record(accepted?.resultJson);
      const result = record(envelope.result);
      const terminal = nativeEffectiveTerminal(envelope, record(envelope.terminal));
      if (
        !accepted ||
        !decision ||
        result.schema !== "paperclip.run_result.v1" ||
        !(await acceptedResponseDigestMatches(tx, run, accepted))
      )
        return false;
      // Existing governed-review responses have their own stricter gate-bound
      // presentation contract, including selected attachments. Do not bypass it.
      if (record(decision.decisionJson).externalChatReviewPresentation)
        return false;
      // The response is chosen from the accepted result as written; resolveHeartbeatRunResponse masks the text it posts.
      const monitorResult = { nativeResult: result, finalizationPhase: "committed", finalizationReasonCode: decision.reasonCode };
      if (!input.steeredRepliesOnly && readAcceptedTaskContinuationSummary(monitorResult) && run.status === "succeeded" &&
          terminal.runTerminalState === "succeeded" && terminal.turnTerminalState === "completed" &&
          terminal.reportedWorkDisposition === "yielded" && record(run.contextSnapshot).skipIssueComment !== true &&
          !await hasChatRunOwnedProviderInteraction(tx, input)) {
        const authorizationReason = await resolveChatRunPresentationAuthorizationReason(tx, input);
        const resolved = resolveHeartbeatRunResponse({ resultJson: monitorResult });
        if (!resolved.text || await tooLateToPost()) return false;
        await notifyChatRunMilestones(tx, input);
        // The masked response goes through addComment, which reuses a note of this run with the same text and queues
        // its chat delivery. A note holding the summary as written with a secret is not reused: its text would be
        // delivered unmasked, so the masked response is posted beside it.
        const comment = await issueService(db).addComment(input.issueId, resolved.text,
          { agentId: run.agentId, runId: run.id }, { authorizationReason, completionReply: true }, tx);
        await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, comment.id, resolved.text);
        await announceRunReply(tx, run, issue, comment, authorizationReason, resolved.decision.chosenSource, replyActivity);
        await tx.update(heartbeatRuns).set({
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
            presentationDecision: { ...resolved.decision, commentId: comment.id,
              reasonCodes: [...resolved.decision.reasonCodes, "committed_monitor_response_recovered"] },
          })}::jsonb`, updatedAt: new Date(),
        }).where(eq(heartbeatRuns.id, run.id));
        agentId = run.agentId;
        return true;
      }
      const conversation = isConversation(issue);
      const blockedTaskReply = !conversation && result.reportedWorkDisposition === "blocked"
        && terminal.reportedWorkDisposition === "blocked" && issue.status === "blocked"
        && !(await hasLaterAppliedStatusDecision(tx, { ...input, decision }));
      // The turn is still the conversation's unsettled current turn. A held
      // turn keeps whatever status its gate committed; a finished turn
      // preserves in_progress.
      const currentConversation = conversation
        && issue.conversationAgentId === run.agentId && issue.conversationUserId === run.responsibleUserId
        && (decision.reasonCode !== "conversation_turn_finished" || issue.status === "in_progress")
        && issue.conversationState === "active"
        && (!issue.executionRunId || issue.executionRunId === run.id)
        && run.contextSnapshot?.issueId === issue.id
        && typeof run.contextSnapshot.conversationSessionGeneration === "number"
        && run.contextSnapshot.conversationSessionGeneration === issue.conversationSessionGeneration
        && !(await laterConversationTurnStarted(tx, { ...run, issueId: issue.id }));
      // A deferred ordinary-task review still needs its recorded final reply.
      // Publishing that reply must not resolve the interaction or the task.
      // A task woken by an external chat message (for example a GitHub review
      // comment) gets the same final reply as on the live completion path,
      // which a post-result failure such as copy-back can skip.
      const externalChatContext = isExternalChatPresentationContext(run.contextSnapshot);
      const externalChatTaskReply = !conversation && externalChatContext;
      const boardResponseTaskReply = !conversation && !externalChatContext &&
        result.reportedWorkDisposition === "yielded" &&
        terminal.reportedWorkDisposition === "yielded" &&
        await boardResponseWaitPresentsAnswer({
          db: tx,
          companyId: input.companyId,
          issueId: input.issueId,
          runId: run.id,
          agentId: run.agentId,
          finalizationPhase: coordinator.phase,
          finalizationReasonCode: decision.reasonCode,
        });
      const ordinaryTaskReply = (!conversation || (currentConversation && !externalChatContext)) &&
        ((result.reportedWorkDisposition === "done" && terminal.reportedWorkDisposition === "done") ||
          (!conversation && result.reportedWorkDisposition === "needs_review" && terminal.reportedWorkDisposition === "needs_review") ||
          boardResponseTaskReply ||
          // A conversation turn can yield while an approval, an execution
          // stage or a blocker holds its task; it still answered the person.
          (currentConversation && result.reportedWorkDisposition === "yielded" && terminal.reportedWorkDisposition === "yielded"));
      if (input.steeredRepliesOnly && (!currentConversation || externalChatContext)) return false;
      const taskReplyEligible = run.status === "succeeded" &&
        record(run.contextSnapshot).skipIssueComment !== true &&
        terminal.runTerminalState === "succeeded" &&
        terminal.turnTerminalState === "completed" &&
        (ordinaryTaskReply || blockedTaskReply);
      const replyAuthorization = taskReplyEligible ? await resolveChatRunPresentationAuthorizationReason(tx, input) : null;
      const externalChatBlockedReply = blockedTaskReply &&
        isExternalChatPresentationContext(run.contextSnapshot, replyAuthorization === CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON);
      if (taskReplyEligible && replyAuthorization &&
          (blockedTaskReply || externalChatTaskReply || replyAuthorization === "internal_agent_write")) {
        // Status commits before presentation. Recheck the saved task's answer under the issue and run locks,
        // even when a later attempt ended without making a decision of its own.
        const savedTaskAnswer = savedAfterStop && !conversation && !externalChatContext && result.reportedWorkDisposition === "done";
        if (savedTaskAnswer) {
          if (issue.status !== "done" || issue.lastStatusDecisionId !== decision.id ||
              decision.applicationState !== "applied" || decision.toStatus !== "done") return false;
          if (agentRunWritesRevoked(run) || nativeRunTurnStopRequested(run.resultJson) ||
              run.errorCode === "native_run_secret_protection_failed" || record(run.resultJson?.responsePublication).state === "failed" ||
              run.resultJson?.[RUN_CONTENT_DELETED_MARKER] || run.resultJson?.[RUN_ANSWER_COPIES_DELETED_MARKER] ||
              envelope[RUN_CONTENT_DELETED_MARKER]) return false;
          if (await hasNewerIssueRun(tx, input)) return false;
        }
        const rows = await tx.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload,
          sourceEventId: heartbeatRunEvents.sourceEventId, protocolSchemaVersion: heartbeatRunEvents.protocolSchemaVersion })
          .from(heartbeatRunEvents).where(and(
            eq(heartbeatRunEvents.companyId, input.companyId),
            eq(heartbeatRunEvents.runId, run.id),
            eq(heartbeatRunEvents.eventType, "item.completed"),
            conversation ? and(eq(heartbeatRunEvents.agentId, run.agentId),
              sql`${heartbeatRunEvents.payload}->'prpEvent'->>'runId' = ${run.id}`,
              sql`${heartbeatRunEvents.payload}->'prpEvent'->>'normalizedSessionId' = ${run.nativeSessionId}`) : undefined,
            sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${accepted.turnId}`,
            sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'agentMessage'`,
            currentConversation || boardResponseTaskReply
              ? inArray(sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,channel}'`, ["final", "unknown"])
              : sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,channel}' = 'final'`,
          )).orderBy(desc(heartbeatRunEvents.seq)).limit(200);
        const proposedItemIds = completedPlanProposalIds(await tx.select({ payload: heartbeatRunEvents.payload })
          .from(heartbeatRunEvents).where(and(
            eq(heartbeatRunEvents.companyId, input.companyId),
            eq(heartbeatRunEvents.runId, run.id),
            eq(heartbeatRunEvents.eventType, "plan.proposed"),
          )).limit(200));
        let finalAgentMessage = selectHeartbeatRunFinalAgentMessage({
          candidates: rows.flatMap((row) => {
            const candidate = readCompletedAssistantMessageCandidate({ seq: row.seq, prpEvent: record(row.payload).prpEvent, proposedItemIds });
            return candidate ? [candidate] : [];
          }),
        });
        // A parked turn has no final. Only the accepted chat turn can supply display text for its own card.
        if (!finalAgentMessage && !input.steeredRepliesOnly && currentConversation && accepted.turnId && run.nativeSessionId &&
            result.reportedWorkDisposition === "yielded" && chatCommentaryBeforeCardEnabled() &&
            (await runHasOwnWaitingCard(tx, input) || await hasChatRunOwnedProviderInteraction(tx, input))) {
          finalAgentMessage = await findCommentaryBeforeOwnCard(tx, {
            companyId: input.companyId, runId: run.id, agentId: run.agentId, sessionId: run.nativeSessionId,
            turnId: accepted.turnId, resultJson: run.resultJson,
          });
        }
        // Like live completion, a done task can answer with its accepted summary alone. Never promote
        // progress or a compatibility field from the interrupted run to the missing final message.
        if (!finalAgentMessage && !savedTaskAnswer && !blockedTaskReply && !boardResponseTaskReply) return false;
        const comments = await tx.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation,
          clientRequestId: issueComments.clientRequestId, authorAgentId: issueComments.authorAgentId, deletedAt: issueComments.deletedAt })
          .from(issueComments).where(and(
            eq(issueComments.companyId, input.companyId),
            eq(issueComments.issueId, input.issueId),
            eq(issueComments.createdByRunId, run.id),
          )).orderBy(desc(issueComments.createdAt), desc(issueComments.id));
        // Deletion clears the body, so a text comparison cannot rule out resurrecting this run's answer.
        if (savedTaskAnswer && comments.some(c => c.authorAgentId === run.agentId && c.deletedAt)) return false;
        const existingComment = findHeartbeatRunCompletionComment(comments, run.resultJson, finalAgentMessage?.replyKey);
        const displayOnly = finalAgentMessage?.reasonCode === COMMENTARY_BEFORE_OWN_CARD;
        const responseInput = {
          // Chosen from the accepted result as written; the resolver masks the text it posts.
          resultJson: savedTaskAnswer && !finalAgentMessage
            ? { nativeResult: result } : { ...record(run.resultJson), nativeResult: result },
          nativeConversationFinalResponse: conversation,
          chatProseBesideCard: conversation && (chatProseBesideCardEnabled() || displayOnly ||
            (finalAgentMessage !== null && await finalFollowsOwnCard(tx, { companyId: input.companyId, issueId: input.issueId, runId: run.id, finalSeq: finalAgentMessage.seq }))),
          nativeFinalAnswer: true,
          runComments: comments,
          // The same answered rule as live run completion.
          conversationTurnFinished: currentConversation && await conversationTurnPresentsAnswer({
            db: tx, ...input, finalizationPhase: coordinator.phase, finalizationReasonCode: decision.reasonCode,
          }),
          boardResponseTurnFinished: boardResponseTaskReply,
          interactionOwnsResponse: conversation && await hasChatRunOwnedProviderInteraction(tx, input),
          existingComment,
          finalAgentMessage,
        };
        // An external-chat reply presents its final answer, as on the live
        // path, over an earlier run comment such as a progress note. A saved
        // copy of the text that answer resolves to, including a deleted one, is
        // reused instead, so recovery never posts the same reply twice.
        // Compared as written (sourceText): the text to post is masked, and two secrets mask alike.
        const preferredText = externalChatTaskReply || externalChatBlockedReply
          ? resolveHeartbeatRunResponse({ ...responseInput, existingComment: null, preferFinalResponseOverExistingComment: true }).sourceText
          : null;
        const resolved = resolveHeartbeatRunResponse({
          ...responseInput,
          preferFinalResponseOverExistingComment: Boolean(preferredText) &&
            existingComment?.body.trim() !== preferredText?.trim(),
        });
        // Where chat prose is posted beside a pending card (chatProseBesideCard) the steered replies are read like any others; elsewhere a run's own card owns the response.
        if (currentConversation && !externalChatContext && !(responseInput.interactionOwnsResponse && !responseInput.chatProseBesideCard) &&
            replyAuthorization === "internal_agent_write" && run.nativeSessionId && accepted.turnId && issue.conversationUserId &&
            resolved.decision.commentAction === "create" && resolved.decision.chosenSource === "final_agent_message" &&
            resolved.decision.sourceEventId && rows.length < 200 && !displayOnly) {
          const replies = await readSteeredChatReplies(tx, {
            companyId: run.companyId, issueId: issue.id, agentId: run.agentId, userId: issue.conversationUserId,
            boundaryId: issue.conversationBoundaryCommentId, runId: run.id, sessionId: run.nativeSessionId,
            turnId: accepted.turnId, contextSnapshot: run.contextSnapshot, resultJson: run.resultJson,
            terminalSourceEventId: resolved.decision.sourceEventId, finals: rows, proposedItemIds, responseInput,
          });
          if (replies) {
            if (replies.some(reply => !comments.some(c => c.authorAgentId === run.agentId && c.clientRequestId === reply.key)) && await tooLateToPost()) return false;
            await notifyChatRunMilestones(tx, input);
            const continuousReplies = { ...record(record(run.resultJson).continuousReplies) };
            let commentId: string | null = null;
            // One text alone can settle a finished task's report.
            const reporting = await reportingReply(tx, run.id, replies);
            for (const reply of replies) {
              // Include soft-deleted comments in the lookup. Replaying a reply
              // must not resurrect it or turn a same-text note into its receipt.
              const existing = comments.find(c => c.authorAgentId === run.agentId && c.clientRequestId === reply.key);
              if (existing) {
                commentId = existing.id;
              } else {
                const comment = await issueService(db).addComment(issue.id, reply.text, { agentId: run.agentId, runId: run.id },
                  { authorizationReason: replyAuthorization, completionReply: reply === reporting, clientRequestId: reply.key }, tx);
                if (comment.clientRequestId !== reply.key || comment.createdByRunId !== run.id || comment.authorAgentId !== run.agentId) {
                  throw new Error("Steered chat reply did not return its exact comment");
                }
                commentId = comment.id;
                await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, commentId, reply.text);
                await announceRunReply(tx, run, issue, comment, replyAuthorization, resolved.decision.chosenSource, replyActivity);
              }
              // The source event lets a reader find this reply's native completion exactly.
              continuousReplies[reply.key] = { commentId, questionCommentIds: reply.questionCommentIds, sourceEventId: reply.sourceEventId };
            }
            // Each finished task is settled by the saved text that links it: with several tasks, not by one text alone.
            for (const reply of replies) if (reply !== reporting)
              await acknowledgeChatCompletionReply(tx, run.id, (continuousReplies[reply.key] as { commentId: string }).commentId);
            await tx.update(heartbeatRuns).set({
              resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
                continuousReplies,
                presentationDecision: { ...resolved.decision, commentId,
                  reasonCodes: [...resolved.decision.reasonCodes, "steered_chat_replies_materialized"] },
              })}::jsonb || ${settledResponsePublicationSql()}`, updatedAt: new Date(),
            }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
            agentId = run.agentId;
            conversationReply = true;
            return true;
          }
        }
        if (input.steeredRepliesOnly) return false;
        if (resolved.decision.commentAction === "reuse" && typeof resolved.decision.commentId === "string") {
          // The reused comment may be an earlier one of this run that holds the final answer, not the latest.
          const reusedBody = comments.find(comment => comment.id === resolved.decision.commentId)?.body ?? existingComment?.body;
          if (reusedBody) {
            await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, resolved.decision.commentId, reusedBody);
          }
          // The reply is already on the task (for example, the live path wrote
          // it but did not record its decision). Record it; never post again.
          await tx.update(heartbeatRuns).set({
            resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
              presentationDecision: { ...(displayOnly ? displayOnlyDecision(resolved.decision) : resolved.decision),
                reasonCodes: [...resolved.decision.reasonCodes, "committed_task_response_reused"] },
              // The final the reused reply holds (resolver-proven, ids only): the thread pairs them by it.
              ...(resolved.heldFinal?.commentId === resolved.decision.commentId ? { presentationHeldFinal: resolved.heldFinal } : {}),
            })}::jsonb || ${settledResponsePublicationSql()}`, updatedAt: new Date(),
          }).where(eq(heartbeatRuns.id, run.id));
          return false;
        }
        if (conversation && resolved.decision.commentAction === "none") {
          // The turn's own question or confirmation card presents it, as on
          // the live path. Record that decision once so the turn settles and
          // leaves the pending presentation set.
          await tx.update(heartbeatRuns).set({
            resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
              presentationDecision: { ...resolved.decision,
                reasonCodes: [...resolved.decision.reasonCodes, "committed_conversation_interaction_presented"] },
            })}::jsonb`, updatedAt: new Date(),
          }).where(eq(heartbeatRuns.id, run.id));
          settledWithoutReply = true;
          return false;
        }
        if (!resolved.text || resolved.decision.commentAction !== "create" || await tooLateToPost()) return false;
        await notifyChatRunMilestones(tx, input);
        const comment = await issueService(db).addComment(input.issueId, resolved.text,
          { agentId: run.agentId, runId: run.id },
          // Display text must not acknowledge a queued completion report.
          displayOnly && finalAgentMessage?.replyKey
            ? { authorizationReason: replyAuthorization, clientRequestId: finalAgentMessage.replyKey }
            : { authorizationReason: replyAuthorization, completionReply: true }, tx);
        await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, comment.id, resolved.text);
        await announceRunReply(tx, run, issue, comment, replyAuthorization, resolved.decision.chosenSource, replyActivity);
        await tx.update(heartbeatRuns).set({
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
            presentationDecision: { ...(displayOnly ? displayOnlyDecision(resolved.decision) : { ...resolved.decision, commentId: comment.id }),
              reasonCodes: [...resolved.decision.reasonCodes, "committed_task_response_recovered"] },
          })}::jsonb || ${settledResponsePublicationSql()}`, updatedAt: new Date(),
        }).where(eq(heartbeatRuns.id, run.id));
        agentId = run.agentId;
        conversationReply = conversation;
        return true;
      }
      if (
        input.steeredRepliesOnly ||
        result.reportedWorkDisposition !== "yielded" ||
        record(result.continuation).kind !== "response_wake" ||
        !Array.isArray(result.attentionRequests) ||
        result.attentionRequests.length > 0 ||
        terminal.runTerminalState !== "succeeded" ||
        terminal.turnTerminalState !== "completed" ||
        terminal.reportedWorkDisposition !== "yielded"
      ) return false;
      const resolved = resolveHeartbeatRunResponse({
        // Chosen from the accepted result as written; the resolver masks the text it posts.
        resultJson: {
          nativeResult: result,
          finalizationPhase: "committed",
          finalizationReasonCode: decision.reasonCode,
        },
        preferFinalResponseOverExistingComment: true,
        externalChatResponseWakeSummaryAuthorized: true,
        externalChatCommittedResponseWakeSummaryAuthorized: true,
      });
      if (!resolved.text || resolved.decision.commentAction !== "create")
        return false;
      if (
        (await resolveChatRunPresentationAuthorizationReason(tx, input)) !==
        CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON
      )
        return false;
      if (await tooLateToPost()) return false;
      await authorizeCommittedChatResponse(db, tx, {
        ...input,
        agentId: run.agentId,
        resultId: accepted.id,
      });
      await notifyChatRunMilestones(tx, input);
      const comment = await issueService(db).addComment(
        input.issueId,
        resolved.text,
        { agentId: run.agentId, runId: run.id },
        { authorizationReason: CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON, completionReply: true },
        tx,
      );
      await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, comment.id, resolved.text);
      await announceRunReply(tx, run, issue, comment, CHAT_RUN_PRESENTATION_AUTHORIZATION_REASON,
        resolved.decision.chosenSource, replyActivity);
      const presentationDecision = {
        ...resolved.decision,
        commentId: comment.id,
        reasonCodes: [
          ...resolved.decision.reasonCodes,
          "committed_response_recovered",
        ],
      };
      await tx
        .update(heartbeatRuns)
        .set({
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(
            {
              presentationDecision,
              nativeCommittedChatResponse: {
                schema: "paperclip.native_committed_chat_response.v1",
                resultId: accepted.id,
                canonicalSha256: accepted.canonicalSha256,
                decisionId: decision.id,
              },
            },
          )}::jsonb`,
          updatedAt: new Date(),
        })
        .where(eq(heartbeatRuns.id, run.id));
      // The finalizer's transaction holds the task; a wake projection met held is promoted after it.
      promotionHeld = await projectCommittedRun({ db: tx, run, coordinator, deferPromotion: true, rootDb: db })
        ? { companyId: run.companyId, issueId: coordinator.issueId } : null;
      agentId = run.agentId;
      return true;
    }));
  } catch (error) {
    if (error instanceof CommittedChatResponseAuthorizationError) return false;
    throw error;
  } finally {
    entered();
  }
  for (const publication of replyActivity) publishActivity(publication);
  if (input.steeredRepliesOnly) return materialized;
  if (promotionHeld) await promoteDeferredWorkIntentsAfterCommit(db, { ...promotionHeld, trigger: "lock_released" });
  if (settledWithoutReply) await settleConversationTurnForRun(db, input.companyId, input.runId, { cardWaitNotice: true });
  if (materialized && agentId) {
    if (conversationReply) await settleConversationTurnForRun(db, input.companyId, input.runId);
    publishChatPublicationCommitSignal({
      ...input,
      agentId,
      eventType: "run.presentation.resolved",
    });
  }
  return materialized;
}

/** Presentation recovery is independent from re-arbitrating issue status. */
export async function repairCommittedNativeReviewResponse(
  db: Db,
  input: {
    companyId: string;
    issueId: string;
    runId: string;
    decisionId: string;
    resultId: string;
    assessmentId: string;
  },
) {
  if (await hasMaterializedNativeReviewResponse(db, input)) return;
  const restored = await db.transaction((tx) =>
    restoreNativeChatReviewPresentationInTransaction(
      tx as unknown as Db,
      input,
    ),
  );
  if (restored) await materializeCommittedReviewResponse(db, input.runId);
}
export async function recoverCommittedNativeReviewResponse(db: Db, input: {
  companyId: string; issueId: string; runId: string; decisionId: string;
  resultId: string; assessmentId: string; onlyWhenDue?: boolean;
}): Promise<boolean> {
  const materialized = await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;


    const [coordinator] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId),
        eq(nativeRunFinalizations.issueId, input.issueId), eq(nativeRunFinalizations.runId, input.runId))).for("update");
    if (!coordinator) return null;
    const [issue] = await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    if (!issue || await hasMaterializedNativeReviewResponse(tx, input)) return null;
    if (!await restoreNativeChatReviewPresentationInTransaction(tx, input)) return null;
    return materializeNativeReviewResponse(db, input.runId, tx);
  });
  if (materialized) publishNativeReviewResponse(materialized);
  return materialized !== null;
}

function unwrapSettled<T>(result: PromiseSettledResult<T>): T {
  if (result.status === "rejected") throw result.reason;
  return result.value;
}

export async function finalizeNativeRun(input: {
  db: Db;
  runId: string;
  workspaceFinalizeStatus: "succeeded" | "failed";

  onlyWhenDue?: boolean;
  /** Reconciliation owns terminal run projection; the live heartbeat does it afterward. */
  projectRunStatus?: boolean;
  skipNativeResponsePresentation?: boolean;
  skipNativeReviewResponse?: boolean;
  skipCommittedRunProjection?: boolean;
  skipExternalConversationSettlement?: boolean;
  skipExternalAgentSettlement?: boolean;
  skipNativeRecoveryNotices?: boolean;
  /** Workspace-only replay must not consume the provider recovery budget. */
  preserveProviderAttempt?: boolean;
  failpoint?: NativeStatusCommitFailpoint;
}) {
  const admittedRun = await input.db
    .select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
      nativeIssueId: heartbeatRuns.nativeIssueId,
      contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->>'issueId')`,
      nativePhase: heartbeatRuns.nativePhase, finishedAt: heartbeatRuns.finishedAt })
    .from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, input.runId))
    .limit(1)
    .then((rows) => rows[0] ?? null);
  if (!admittedRun || admittedRun.runtimeMode !== "native")
    throw new Error("native_finalization_run_missing");
  const claim = await claimCoordinator({
    db: input.db,
    runId: input.runId,
    preserveProviderAttempt: input.preserveProviderAttempt,
    onlyWhenDue: input.onlyWhenDue,
  });
  const coordinator = claim.coordinator;
  if (!claim.leaseOwner && coordinator.phase === "committed") {
    if (isNativeRunnerOwnershipHeld(admittedRun)) return coordinator;
    const presentationAlreadyMaterialized = input.skipNativeReviewResponse || (coordinator.decisionId
      ? await hasMaterializedNativeReviewResponse(input.db, {
          companyId: admittedRun.companyId,
          issueId: coordinator.issueId,
          runId: admittedRun.id,
          decisionId: coordinator.decisionId,
        })
      : false);
    if (
      !presentationAlreadyMaterialized &&
      coordinator.decisionId &&
      coordinator.resultId &&
      coordinator.assessmentId
    ) {
      await input.db.transaction((tx) =>
        restoreNativeChatReviewPresentationInTransaction(tx as unknown as Db, {
          companyId: admittedRun.companyId,
          issueId: coordinator.issueId,
          runId: admittedRun.id,
          decisionId: coordinator.decisionId!,
          resultId: coordinator.resultId!,
          assessmentId: coordinator.assessmentId!,
        }),
      );
    }
    if (input.projectRunStatus && !input.skipCommittedRunProjection)
      await projectCommittedRun({ db: input.db, run: admittedRun, coordinator });
    const replayPostCommit = await Promise.allSettled([
      (async () => {
        if (input.projectRunStatus && !presentationAlreadyMaterialized)
          await materializeCommittedReviewResponse(input.db, input.runId);
        if (input.projectRunStatus && !input.skipNativeResponsePresentation)
          await repairCommittedNativeChatResponse(input.db, {
            companyId: admittedRun.companyId,
            issueId: coordinator.issueId,
            runId: admittedRun.id,
          });
        if (input.projectRunStatus && !input.skipExternalConversationSettlement) {
          await settleExternalConversation(input.db, admittedRun.companyId, coordinator.issueId).catch((err) => {
            logger.warn({ err, runId: admittedRun.id }, "Slack conversation settlement deferred to reconciliation");
          });
        }
      })(),
      !input.skipNativeRecoveryNotices
        ? resolveCommittedNativeRecoveryNotices(input.db, { companyId: admittedRun.companyId, runId: admittedRun.id, issueId: coordinator.issueId })
            // Fork: and the card of the failed start that this run went on from.
            .then(() => settleAnsweredFailureNotice(input.db, { companyId: admittedRun.companyId, runId: admittedRun.id, issueId: coordinator.issueId }))
        : Promise.resolve(),
      input.projectRunStatus && !input.skipExternalAgentSettlement
        ? input.db.select({
            id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
            runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status,
            runnerProfileJson: sql<Record<string, unknown> | null>`case when ${heartbeatRuns.runnerProfileJson} is null then null
              else jsonb_build_object('nativeExecutionInput', jsonb_build_object(
                'schema', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,schema}',
                'provider', jsonb_build_object(
                  'kind', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,kind}',
                  'binding', jsonb_build_object(
                    'companyId', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,binding,companyId}',
                    'agentId', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,binding,agentId}',
                    'bindingId', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,binding,bindingId}'
                  )
                )
              )) end`,
          }).from(heartbeatRuns).where(eq(heartbeatRuns.id, admittedRun.id)).then(([projectedRun]) =>
            projectedRun ? reconcileMuseNativeTerminalRun(input.db, projectedRun) : undefined,
          )
        : Promise.resolve(),
    ]);
    for (const settled of replayPostCommit) unwrapSettled(settled);
    return coordinator;
  }
  const run = await input.db.select().from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, input.runId)).limit(1).then(rows => rows[0] ?? null);
  if (!run || run.runtimeMode !== "native") throw new Error("native_finalization_run_missing");
  const [resultRow, contractRow, sourceWake] = await Promise.all([
    input.db
      .select()
      .from(nativeRunResults)
      .where(
        and(
          eq(nativeRunResults.id, coordinator.resultId!),
          eq(nativeRunResults.companyId, run.companyId),
        ),
      )
      .limit(1)
      .then((rows) => rows[0] ?? null),
    input.db
      .select()
      .from(completionContracts)
      .where(
        and(
          eq(completionContracts.id, run.completionContractId!),
          eq(completionContracts.companyId, run.companyId),
          eq(completionContracts.issueId, coordinator.issueId),
        ),
      )
      .limit(1)
      .then((rows) => rows[0] ?? null),
    run.wakeupRequestId
      ? input.db.select({ payload: agentWakeupRequests.payload })
        .from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId)))
        .then((rows) => rows[0] ?? null)
      : Promise.resolve(null),
  ]);
  if (!resultRow) throw new Error("native_result_missing");
  if (!contractRow) throw new Error("native_completion_contract_missing");
  const envelope = record(resultRow.resultJson);
  const result = record(envelope.result);
  const terminal = record(envelope.terminal);
  if (!["succeeded", "failed", "cancelled"].includes(String(terminal.runTerminalState))) {
    throw new Error("native_finalization_invalid");
  }
  const acceptedOutcome = readNativeAcceptedOutcome(envelope);
  const terminalState = applyNativeAcceptedOutcome(acceptedOutcome, terminal).runTerminalState;

  const readyForAssessment = await input.db
    .update(nativeRunFinalizations)
    .set({ phase: "ready_for_assessment", updatedAt: new Date() })
    .where(
      and(
        eq(nativeRunFinalizations.runId, input.runId),
        eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner!),
      ),
    );
  // Several servers: a token write that changed nothing means another finalizer holds the run.
  if (crossProcessWorkEnabled() && readyForAssessment.count === 0) throw new NativeFinalizationDeferredError("lease_busy");
  const persistedIgnoredAttention = record(
    envelope.normalizationDiagnostics,
  ).ignoredAttentionRequests;

  // One follow-up may repair an incomplete report. Repeated incomplete results
  // require a visible recovery action instead of an unbounded wake loop.
  const allowIncompleteContinuation = record(sourceWake?.payload).continuationIdempotencyKey !== "native-completion-incomplete";
  let supersedesAssessmentId: string | null = coordinator.assessmentId;
  // A routed Stop whose turn ended on its own stopped nothing: settle it from
  // that evidence before its press mark can hold the task in progress.
  const stopOvertaken = crossProcessWorkEnabled() && await input.db.transaction(tx => settleOvertakenPersonStop(tx, run.companyId, run.id));
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const [savedStopSettled, authoritativeIssueSettled, classifiedAssessmentSettled] = await Promise.allSettled([
      attempt === 0 && !stopOvertaken
        ? Promise.resolve(run.resultJson)
        : input.db.select({ resultJson: heartbeatRuns.resultJson })
          .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)))
          .then(rows => rows[0]?.resultJson ?? run.resultJson),
      input.db
        .select()
        .from(issues)
        .where(
          and(
            eq(issues.id, coordinator.issueId),
            eq(issues.companyId, run.companyId),
          ),
        )
        .limit(1)
        .then((rows) => rows[0] ?? null),
      classifyNativeEvidence({
        db: input.db,
        companyId: run.companyId,
        issueId: coordinator.issueId,
        runId: run.id,
        contract: record(contractRow.contractJson),
        result,
      }),
    ]);
    const savedStop = unwrapSettled(savedStopSettled);
    const stopRequested = nativeRunHasStopRequest(savedStop);
    const authoritativeIssue = unwrapSettled(authoritativeIssueSettled);
    if (!authoritativeIssue)
      throw new Error("native_finalization_issue_missing");
    const classifiedAssessment = unwrapSettled(classifiedAssessmentSettled);
    if (attempt === 0) await dismissAutomaticCompletionReviews(input.db, coordinator.issueId);
    const assessment = {
      ...classifiedAssessment,
      ignoredAttentionRequests: [
        ...(Array.isArray(persistedIgnoredAttention)
          ? (persistedIgnoredAttention as PrpIgnoredAttentionRequest[])
          : []),
        ...classifiedAssessment.ignoredAttentionRequests,
      ],
    };
    const monitorWaitAt = scheduledIssueMonitorWait(authoritativeIssue, run.agentId);
    const preservedResult = run.status !== "running"
      ? readPreservedNativeResultFinalization(input.db, {
          companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId,
        }, false, assessment.continuation?.kind === "monitor" && authoritativeIssue.status === "blocked" && !isConversation(authoritativeIssue))
      : Promise.resolve(null);
    // An accepted monitor wait a person cleared before finalization (fork). The
    // governance gate is read later; the pause-hold read below already covers it.
    const clearedMonitorWaitBeforeGovernance = resultRow.schemaStatus === "accepted" && terminalState === "succeeded" &&
      input.workspaceFinalizeStatus === "succeeded" && assessment.reportedDisposition === "yielded" &&
      assessment.continuation?.kind === "monitor" &&
      hasClearedNativeMonitorWait(authoritativeIssue, {
        id: run.id, agentId: run.agentId, resultJson: savedStop,
      }, resultRow.createdAt);
    const reviewContext = readNativeReviewAssignmentContext(run.contextSnapshot);
    const childCompletionRecipient = {
      companyId: run.companyId, issueId: authoritativeIssue.id, agentId: run.agentId, runId: run.id,
      sourceIntentId: typeof record(run.contextSnapshot).nativeStatusWakeIntentId === "string"
        ? record(run.contextSnapshot).nativeStatusWakeIntentId as string : null,
    };
    const [
      preservedResultSettled,
      externalChatAuthSettled,
      preservedMonitorWaitSettled,
      planReviewSettled,
      dependencyReadinessSettled,
      resolvedInteractionSettled,
      pauseHoldSettled,
      nativeReviewSettled,
      planWaitSettled,
      failureEvidenceSettled,
      hasPendingChildCompletionSettled,
      monitorDeliverySettled,
      supersededMonitorWaitSettled,
      qualityReviewSettled,
      executionStageApprovedSettled,
      hasQueuedChatRequestSettled,
    ] = await Promise.allSettled([
      preservedResult,
      (async () => {
        const publishedReviewContinuation = assessment.reportedDisposition === "yielded" &&
          isPublishedGitHubReviewCompletionContinuation(assessment.continuation)
          ? await readPublishedGitHubReviewCompletionContinuation({ db: input.db,
              binding: { companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId } })
          : null;
        const externalChatResponseWaitAuthorization: "authorized" | "revoked" | "not_applicable" =
          assessment.reportedDisposition === "yielded" &&
          assessment.continuation?.kind === "response_wake"
            ? isPublishedGitHubReviewCompletionContinuation(assessment.continuation)
              ? publishedReviewContinuation?.idempotencyKey === assessment.continuation.idempotencyKey ? "authorized" : "revoked"
              : await resolveExternalChatResponseWaitAuthorization({
                db: input.db,
                binding: {
                  companyId: run.companyId,
                  issueId: authoritativeIssue.id,
                  runId: run.id,
                  agentId: run.agentId,
                },
              })
            : "not_applicable";
        return { publishedReviewContinuation, externalChatResponseWaitAuthorization };
      })(),
      terminalState === "succeeded" && input.workspaceFinalizeStatus === "succeeded" &&
        assessment.reportedDisposition === "yielded" && assessment.continuation?.kind === "monitor"
        ? preservedResult.then(proof => readNativePreservedMonitorWait(input.db, {
          companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId,
        }, authoritativeIssue, proof?.monitorRestoreStatus))
        : Promise.resolve(null),
      terminalState === "succeeded" && input.workspaceFinalizeStatus === "succeeded" &&
        // Fork: `done` from a run that was started in Plan mode needs its plan reviewed too. An ordinary run's `done` stays as it is.
        authoritativeIssue.workMode === "planning" && (result.reportedWorkDisposition !== "done" ||
          record(record(run.runnerProfileJson).nativeExecutionInput).executionMode === "plan") &&
        !isNativePlanWaitResult(result) &&
        !reviewContext
        ? ensureNativePlanReviewCard(input.db, {
            companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId,
          }).catch((error: unknown) => {
            logger.warn({ runId: run.id, issueId: authoritativeIssue.id, ...boundedErrorFields(error) }, "Plan review card could not be opened at settle; recovery will retry");
            return null;
          })
        : Promise.resolve(null),
      issueService(input.db).getDependencyReadiness(authoritativeIssue.id, input.db),
      assessment.reportedDisposition === "needs_review" || assessment.reportedDisposition === "blocked"
        ? acceptedInteractionFromRun({ db: input.db, companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id })
        : Promise.resolve(null),
      (terminalState === "failed" || (terminalState === "succeeded" && result.reportedWorkDisposition === "blocked") ||
      (assessment.reportedDisposition === "yielded" &&
      assessment.continuation?.kind === "response_wake" &&
      assessment.hasBlockingRemainingWork) || clearedMonitorWaitBeforeGovernance)
        ? issueTreeControlService(input.db).getActivePauseHoldGate(run.companyId, authoritativeIssue.id)
        : Promise.resolve(null),
      reviewContext
        ? getNativeReviewAssignment(input.db, {
            companyId: run.companyId, issueId: authoritativeIssue.id, agentId: run.agentId,
            contextSnapshot: reviewContext, allowResolvedByRunId: run.id,
          })
        : Promise.resolve(null),
      isNativePlanWaitResult(result)
        ? readNativePlanWait(input.db, { companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId })
        : Promise.resolve(null),
      acceptedOutcome
        ? Promise.resolve({ providerFailure: null, turnFailure: null, providerExplanation: null, initialPiRefusal: false, piRefusal: null })
        : readPersistedNativeFailureEvidence(input.db, run, resultRow.turnId, envelope.terminal as PrpTerminalState),
      !reviewContext
        ? hasPendingNativeChildCompletion(input.db, childCompletionRecipient)
        : Promise.resolve(false),
      assessment.reportedDisposition === "yielded" &&
        assessment.continuation?.kind === "monitor" &&
        authoritativeIssue.executionRunId !== run.id && authoritativeIssue.checkoutRunId !== run.id
        ? readNativeMonitorDelivery(input.db, { companyId: run.companyId, issueId: coordinator.issueId, runId: run.id })
        : Promise.resolve(null),
      terminalState === "succeeded" && input.workspaceFinalizeStatus === "succeeded" &&
        assessment.reportedDisposition === "yielded" && assessment.continuation?.kind === "monitor"
        ? readNativeSupersededMonitorWait(input.db, {
          companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId,
        }, authoritativeIssue)
        : Promise.resolve(null),
      readRequiredQualityReview(input.db, authoritativeIssue),
      executionStageApprovedByRun(input.db, run, authoritativeIssue),
      terminalState === "succeeded" && result.reportedWorkDisposition === "blocked"
        ? hasQueuedChatRequest(input.db, { companyId: run.companyId, issueId: authoritativeIssue.id, agentId: run.agentId })
        : Promise.resolve(false),
    ]);
    const preservedResultFinalization = unwrapSettled(preservedResultSettled);
    const { publishedReviewContinuation, externalChatResponseWaitAuthorization } = unwrapSettled(externalChatAuthSettled);
    const preservedMonitorWait = unwrapSettled(preservedMonitorWaitSettled);
    if (preservedMonitorWait && preservedMonitorWait.resultId !== resultRow.id) throw new NativeStatusRaceError();
    const planReview = unwrapSettled(planReviewSettled);
    const dependencyReadiness = unwrapSettled(dependencyReadinessSettled);
    const resolvedInteraction = unwrapSettled(resolvedInteractionSettled);
    const pauseHold = unwrapSettled(pauseHoldSettled);
    const nativeReview = unwrapSettled(nativeReviewSettled);
    const planWait = unwrapSettled(planWaitSettled);
    if (isNativePlanWaitResult(result) &&
        (!planWait || nativeSha256(planWait.result) !== nativeSha256(result))) {
      throw new Error("native_plan_wait_authority_lost");
    }
    const { providerFailure, turnFailure, providerExplanation, initialPiRefusal, piRefusal } = unwrapSettled(failureEvidenceSettled);
    const ownsProviderFailureDecision =
      (!authoritativeIssue.executionRunId || authoritativeIssue.executionRunId === run.id) &&
      (reviewContext ? nativeReview?.interaction.status === "pending"
        : authoritativeIssue.assigneeAgentId === run.agentId && !authoritativeIssue.assigneeUserId);
    const hasPendingChildCompletion = unwrapSettled(hasPendingChildCompletionSettled);
    const monitorDelivery = unwrapSettled(monitorDeliverySettled);
    const supersededMonitorWait = unwrapSettled(supersededMonitorWaitSettled);
    if (supersededMonitorWait && supersededMonitorWait.resultId !== resultRow.id) throw new NativeStatusRaceError();
    const qualityReview = unwrapSettled(qualityReviewSettled);
    const executionStageApproved = unwrapSettled(executionStageApprovedSettled);
    const queuedChatRequest = unwrapSettled(hasQueuedChatRequestSettled);
    const reviewStage = isConversation(authoritativeIssue) || reviewContext
      ? { kind: "none" as const } : completionReviewStageEntry(authoritativeIssue, run.agentId);

    const [
      governanceChainSettled,
      cancelContinuationSettled,
      toolReceiptLimitStoppedSettled,
      failedTurnContinuationUsedSettled,
      publishedExternalReviewSettled,
    ] = await Promise.allSettled([
      (async () => {
        const supersededReviews = terminalState === "succeeded" && input.workspaceFinalizeStatus === "succeeded" &&
          assessment.attentionRequests.length === 0 && (assessment.reportedDisposition === "done" ||
            (assessment.reportedDisposition === "yielded" && (externalChatResponseWaitAuthorization === "authorized" ||
              (assessment.continuation?.kind === "monitor" && monitorWaitAt !== null && !preservedMonitorWait))))
          ? await findSupersededExternalReviewRequests(input.db, {
            companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id, agentId: run.agentId,
          }) : [];
        const governanceGate = await pendingNativeGovernance({
          db: input.db,
          companyId: run.companyId,
          issueId: authoritativeIssue.id,
          runId: run.id,
          executionState: record(authoritativeIssue.executionState),
          ignoredInteractionIds: supersededReviews.map(({ interaction }) => interaction.id),
        });
        const boardResponseWaitOrigin =
          externalChatResponseWaitAuthorization === "not_applicable" &&
          assessment.reportedDisposition === "yielded" &&
          assessment.continuation?.kind === "response_wake" &&
          !governanceGate
            ? await readNativeBoardResponseWaitOrigin(input.db, {
                companyId: run.companyId,
                issueId: authoritativeIssue.id,
                runId: run.id,
                agentId: run.agentId,
              })
            : null;
        const boardResponseWait = boardResponseWaitOrigin
          ? await readNativeBoardResponseWaitSource(input.db, boardResponseWaitOrigin)
          : null;
        return { supersededReviews, governanceGate, boardResponseWaitOrigin, boardResponseWait };
      })(),
      cancelStoppedRunContinuation(input.db, { companyId: run.companyId, resultJson: savedStop }, toolCallLoopContinuationKey(run.id)),
      terminalState !== "succeeded" && ownsProviderFailureDecision && !reviewContext && !stopRequested
        ? readPersistedNativeToolReceiptLimitStop(input.db, run, resultRow.turnId)
        : Promise.resolve(false),
      terminalState === "failed" && ownsProviderFailureDecision && !reviewContext
        ? isFailedTurnContinuationRun(input.db, run, authoritativeIssue.id)
          .then(async used => used && !await wentBackUnheard(input.db, { companyId: run.companyId, runId: run.id })) // Fork
        : Promise.resolve(false),
      assessment.reportedDisposition === "yielded" &&
        (externalChatResponseWaitAuthorization === "authorized" || monitorWaitAt !== null)
        ? hasPublishedGitHubReview(input.db, {
            companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id,
          }).then(async (published) => published || (await readInheritedGitHubReviewWait(input.db, run))?.kind === "published")
        : Promise.resolve(false),
    ]);
    const { supersededReviews, governanceGate, boardResponseWaitOrigin, boardResponseWait } = unwrapSettled(governanceChainSettled);
    // Look after the pending gate, not before it: an answer can arrive between the two reads.
    const key = assessment.continuation?.idempotencyKey;
    const responseId = resultRow.schemaStatus === "accepted" && terminalState === "succeeded" && input.workspaceFinalizeStatus === "succeeded" &&
      assessment.reportedDisposition === "yielded" && assessment.continuation?.kind === "response_wake" &&
      key?.startsWith("interaction-response:") && key === record(result.continuation).idempotencyKey
      ? key.slice("interaction-response:".length) : null;
    const responsePath = responseId && !governanceGate
      ? await nativeInteractionResponsePath(input.db, authoritativeIssue, run.id, responseId) : null;
    const clearedMonitorWaitCandidate = clearedMonitorWaitBeforeGovernance && !governanceGate;
    unwrapSettled(cancelContinuationSettled);
    const toolReceiptLimitStopped = unwrapSettled(toolReceiptLimitStoppedSettled);
    const capSequence = ownsProviderFailureDecision && !reviewContext && !stopRequested
      ? await verifiedTurnSignalSequence(input.db, run, resultRow.turnId, NATIVE_TOOL_CALL_LIMIT_NOTICE) : null;
    const externalWaitRefusedAfterCap = capSequence !== null && assessment.blocker?.ownerKind === "external" &&
      await verifiedTurnSignalSequence(input.db, run, resultRow.turnId,
        { eventType: "harness.diagnostic", field: "code", value: "completion_wait_refused" }, capSequence) !== null;
    const failedTurnContinuationUsed = unwrapSettled(failedTurnContinuationUsedSettled);
    // Fork: a refusal after some work holds the task as one at the first call does. Only OpenAI's flag goes on once there.
    // A refused review is held where a lost review is asked again (pending-native-review-recovery.ts).
    const policyRefusal = Boolean(initialPiRefusal || (piRefusal && (failedTurnContinuationUsed || !isOpenAiFlagRefusal(providerExplanation))))
      && !reviewContext && !isConversation(authoritativeIssue);
    const publishedExternalReview = unwrapSettled(publishedExternalReviewSettled);
    const stalledTurn = await endedByStallInterrupt(input.db, { id: run.id, companyId: run.companyId, status: run.status, resultJson: savedStop ?? null });
    // Fork: a refused turn, before or after some work (model-after-refusal.fork.ts).
    const refusedTurn = piRefusal && !reviewContext && !stopRequested && ownsProviderFailureDecision && terminalState === "failed" && refusalRuleCovers(authoritativeIssue)
      ? await readRefusedTurn(input.db, { run, issue: authoritativeIssue, failure: providerExplanation, refusal: piRefusal }) : null;
    const statusInput: Parameters<typeof resolveNativeFinalizerStatus>[0] = {
      stallInterrupted: stalledTurn !== null,
      requiredQualityReviewSatisfied: qualityReview.satisfied,
      executionStageApprovedByRun: executionStageApproved,
      executionReviewStageStarts: reviewStage.kind === "starts",
      retiredCaseHandoffContinuation: hasRetiredCaseHandoffContinuation(result) && ownsProviderFailureDecision,
      retiredCaseHandoffSuperseded: hasRetiredCaseHandoffContinuation(result) && !ownsProviderFailureDecision,
      monitorWaitDispatched: monitorDelivery !== null,
      monitorWaitPreserved: preservedMonitorWait !== null,
      monitorRestoreStatus: preservedResultFinalization?.monitorRestoreStatus,
      monitorWaitSuperseded: supersededMonitorWait !== null,
      monitorWaitCleared: clearedMonitorWaitCandidate && pauseHold === null,
      monitorWaitAuthorized: authoritativeIssue.workMode === "standard" && authoritativeIssue.executionRunId === run.id && monitorWaitAt !== null,
      planWaitAuthorized: planWait !== null,
      planNotProduced: planReview?.kind === "no_plan" || planReview?.kind === "reviewed",
      hasPendingChildCompletion,
      providerModelRejected: providerFailure?.errorCode === "native_provider_model_rejected" && ownsProviderFailureDecision,
      providerOverloaded: providerFailure?.errorCode === "native_provider_overloaded" && ownsProviderFailureDecision,
      providerPolicyRefused: policyRefusal,
      refusedTurn,
      blockNamesNoPerson: !authoritativeIssue.unblockDescriptor ||
        (typeof authoritativeIssue.unblockDescriptor.owner === "object" && "agentId" in authoritativeIssue.unblockDescriptor.owner),
      providerFailureSuperseded: (providerFailure?.errorCode === "native_provider_overloaded" || policyRefusal) && !ownsProviderFailureDecision,
      toolReceiptLimitStopped,
      toolCallLimitStopped: capSequence !== null,
      externalWaitRefusedAfterCap,
      toolCallLimitContinuationCount: executionRetryAttemptCount(run, NATIVE_TOOL_CALL_LIMIT_CODE),
      toolCallLimitUnbounded: capSequence !== null && (isConversation(authoritativeIssue)
        || (await (await import("../authorization.js")).primaryAgentOwners(input.db, run.companyId, run.agentId)).length > 0),
      // A reason only a person can resolve (credential, permission, policy, budget) is never continued: the same
      // rule as the environment-blocker lane, read from the Runner's own list.
      toolCallLimitBlockerNeedsPerson: typeof (result.blocker as { reasonCode?: unknown } | null | undefined)?.reasonCode === "string"
        && !isNativeEnvironmentBlocker({ reportedWorkDisposition: "blocked",
          blocker: { owner: { kind: "system" }, reasonCode: (result.blocker as { reasonCode: string }).reasonCode } }),
      environmentBlocker: terminalState === "succeeded" && ownsProviderFailureDecision && !reviewContext && !stopRequested
        && isNativeEnvironmentBlocker(result),
      agentBlockerRecoverable: terminalState === "succeeded" && ownsProviderFailureDecision && !reviewContext && !stopRequested
        && result.reportedWorkDisposition === "blocked",
      // The earlier lookup covers successful blocked reports. A cap can also
      // end in a plain reply, yield or failure with older chat context.
      hasQueuedChatRequest: queuedChatRequest || (capSequence !== null &&
        !(terminalState === "succeeded" && result.reportedWorkDisposition === "blocked") &&
        await hasQueuedChatRequest(input.db, childCompletionRecipient)),
      failureRetryCount: executionFailureRetryCount(run),
      failedTurnContinuationUsed,
      toolCallLoopContinuation: assessment.reportedDisposition === "yielded"
        && assessment.continuation?.idempotencyKey === toolCallLoopContinuationKey(run.id)
        && !stopRequested,
      finishRefusedReply: assessment.reportedDisposition === "yielded" && !isConversation(authoritativeIssue) && !reviewContext
        && assessment.continuation?.idempotencyKey === nativeFinishRefusedContinuationKey(run.id),
      ...(reviewContext ? { nativeReviewOutcome: nativeReview
        ? nativeReview.interaction.status === "pending" ? "pending" as const : "resolved" as const
        : "stale" as const } : {}),
      assessment,
      terminalState: terminalState as "succeeded" | "failed" | "cancelled",
      workspaceFinalizeStatus: input.workspaceFinalizeStatus,
      governanceGate,
      allowIncompleteContinuation,
      completionClaimPolicyAccepted:
        contractRow.risk === "low" &&
        contractRow.completionAuthority === "agent_claim_policy",
      hasUnresolvedIssueBlockers:
        dependencyReadiness.unresolvedBlockerCount > 0,
      governanceResolvedForRun: resolvedInteraction !== null,
      interactionResponse: responseId && responsePath ? { id: responseId, path: responsePath } : null,
      externalChatResponseWaitAuthorization,
      hasUnprovenPreservedResultStatus: preservedResultFinalization?.statusRestoration === "unproven",
      publishedExternalReview,
      boardResponseWaitAuthorized: boardResponseWait !== null,
      boardResponseWaitOrigin: boardResponseWaitOrigin !== null,
      isConversation: isConversation(authoritativeIssue),
      hasActivePauseHold: pauseHold !== null,
      contextCompactionRun: isContextCompactionRun(run.contextSnapshot),
      reviewOwnerUserId: authoritativeIssue.responsibleUserId,
      agentId: run.agentId,
      priorIssueStatus: authoritativeStatus(authoritativeIssue.status),
    };
    let proposedDecision = resolveNativeFinalizerStatus(statusInput);
    // Already accepted results still require the server-owned first-task decision.
    // Keep the task open without inventing an interaction or rerunning the work.
    if (proposedDecision.statusAction === "done" && !await onboardingFirstTaskCompletionAllowed(input.db, {
      companyId: run.companyId, issueId: authoritativeIssue.id, runId: run.id,
    })) {
      proposedDecision = { ...proposedDecision, statusAction: "in_review", toStatus: "in_review",
        reasonCode: "onboarding_first_task_decision_required", unblockDescriptor: null, effects: [{ kind: "release_checkout" }] };
    }
    // A reassigned-away run keeps its accepted result, but cannot close the
    // new owner's task. The status committer rechecks this under the issue lock.
    if (!isConversation(authoritativeIssue)) {
      proposedDecision = supersedeStaleOwnerCompletion(proposedDecision, authoritativeIssue, run.agentId, run.id);
      if (!reviewContext) proposedDecision = supersedeHandedOffDecision(proposedDecision, authoritativeIssue);
    }
    // A later comment can make a pending question historical for governance,
    // but its answer still needs the review wait, even at cap exhaustion.
    const capDecision = (reason: string | null) => reason === NATIVE_TOOL_CALL_LIMIT_CODE || reason === NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE;
    const capReport = capDecision(proposedDecision.reasonCode);
    const providerReply = (proposedDecision.statusAction === "done" || (capReport && result.reportedWorkDisposition === "done"))
      && reportsOnlyProviderMessage(result);
    const ownQuestion = (providerReply || capReport) && !isConversation(authoritativeIssue)
      ? await pendingOwnQuestionId(input.db, { companyId: run.companyId, issueId: authoritativeIssue.id, agentId: run.agentId }) : null;
    if (ownQuestion) {
      proposedDecision = { ...proposedDecision, statusAction: "in_review", toStatus: "in_review",
        reasonCode: OWN_QUESTION_UNANSWERED_REASON, unblockDescriptor: null, effects: [{ kind: "release_checkout" }] };
    } else if (capReport && !isConversation(authoritativeIssue)) {
      // A dismissal before the status commit cannot have released an applied
      // question wait. Do not manufacture that wait or continue past it.
      const [dismissed] = await input.db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
        eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.issueId, authoritativeIssue.id),
        eq(issueThreadInteractions.sourceRunId, run.id), eq(issueThreadInteractions.kind, "ask_user_questions"),
        isNotNull(issueThreadInteractions.dismissedAt),
      )).limit(1);
      if (dismissed) {
        const action = redactNativeResultText(assessment.blocker?.unblockAction || CAP_START_MESSAGE);
        proposedDecision = { ...proposedDecision, statusAction: "blocked", toStatus: "blocked", reasonCode: CAP_START_REFUSED,
          unblockDescriptor: { owner: "board", action }, effects: [{ kind: "bind_blocker", owner: "board", action }] };
      }
    }
    if (proposedDecision.statusAction === "done" || proposedDecision.reasonCode === COMPLETION_REVIEW_STAGE_REASON) {
      if (authoritativeIssue.resultSchemaRef) {
        const priorRunComments = await input.db
          .select({
            id: issueComments.id,
            body: issueComments.body,
            schemaBlocks: issueComments.schemaBlocks,
          })
          .from(issueComments)
          .where(and(
            eq(issueComments.companyId, run.companyId),
            eq(issueComments.issueId, authoritativeIssue.id),
            eq(issueComments.createdByRunId, run.id),
            isNull(issueComments.deletedAt),
          ));
        const schemaCache = new Map<string, Record<string, unknown> | null>();
        for (const rc of priorRunComments) {
          await persistValidFencedSchemaBlocksOnComment(
            input.db,
            run.companyId,
            rc.id,
            rc.body,
            { existingSchemaBlocks: rc.schemaBlocks, schemaCache },
          );
        }
      }
      const continuation = record(run.contextSnapshot?.executionContinuation);
      const objective = typeof continuation.objective === "string" ? continuation.objective
        : [authoritativeIssue.title, authoritativeIssue.description].filter(Boolean).join("\n");
      try {
        await validateNativeDeliverableEvidence(input.db, { companyId: run.companyId, issueId: authoritativeIssue.id,
          runId: run.id, objective, semanticToolReceipts: run.resultJson?.semanticToolReceipts,
          enteringConfiguredReview: proposedDecision.reasonCode === COMPLETION_REVIEW_STAGE_REASON }, result);
      } catch (error) {
        if (!(error instanceof NativeDeliverableEvidenceError)) throw error;
        const incomplete = resolveNativeFinalizerStatus({ ...statusInput,
          assessment: { ...assessment, hasBlockingRemainingWork: true, continuation: null } });
        proposedDecision = { ...incomplete, effects: incomplete.effects.map(effect =>
          effect.kind === "enqueue_continuation" ? { ...effect, summary: error.message }
            : effect.kind === "record_finalization_error" ? { ...effect, nextAction: error.message } : effect) };
      }
    }
    // Seam 0237 (+0269): the comment ids our Pi driver handed back at a person's Stop arrive as the runner's provider notice
    // (category pi_stop_returned_input, details returnedCommentIds) and ride the run's personStop mark (the page restores them).
    // A manual Pause's turn stop (pauseTurnStop) gets them back too; they wait for its Resume (tracker #25601).
    // Fork: a stalled turn's interrupt gets them back as well; they wait for the next run (person-stop-before-turn.ts).
    const returned = !nativeRunTurnStopRequested(savedStop) && !readStallTurnStop(savedStop) ? [] : await input.db.select({ payload: heartbeatRunEvents.payload })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
        eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "provider.notice.recorded"),
        sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,category}' = 'pi_stop_returned_input'`));
    const returnedDetails = returned.flatMap(event => {
      const details = record(record(record(event.payload).prpEvent).payload).details;
      return Array.isArray(details) ? details : [];
    });
    const returnedIds = (Array.isArray(returnedDetails) ? returnedDetails : []).filter(detail => record(detail).name === "returnedCommentIds")
      .flatMap(detail => String(record(detail).value ?? "").split(",")).map(id => id.trim()).filter(id => id.length > 0);
    // Fork: a frozen provider hands nothing back when its turn fails. What was steered into the turn and never read waits again.
    if (stalledTurn) for (const { id } of await readUnreadSteeredMessages(input.db, { companyId: run.companyId, runId: run.id, issueId: authoritativeIssue.id }))
      if (!returnedIds.includes(id)) returnedIds.push(id);
    if (returnedIds.length) await settleProviderReturnedStopInput(input.db, run, returnedIds);
    // A person's Stop (0236) or manual agent pause ends the turn, never the task.
    // A person's Stop also starts no turn by itself: its decision carries no continuation wake.
    const stoppedContinuation = record(savedStop?.personStop).requestedAt !== undefined
      && proposedDecision.effects.some(effect => effect.kind === "enqueue_continuation"
        // Fork: so does a finished turn's own continuation, as after the tool-call limit.
        || (terminalState === "succeeded" && effect.kind === "schedule_retry"));
    // The wait that replaces such a retry keeps the retry's checks at the commit: the owner, and after the tool-call
    // limit also a child's report or a chat request that arrived since this decision was made.
    const stoppedRetry = stoppedContinuation && proposedDecision.effects.some(effect => effect.kind === "schedule_retry");
    const stoppedCapRetry = stoppedRetry && capDecision(proposedDecision.reasonCode);
    const stoppedStatusOverride = nativeRunTurnStopRequested(savedStop)
      && (proposedDecision.toStatus !== authoritativeIssue.status
        || ["done", "in_review"].includes(proposedDecision.statusAction));
    if (authoritativeIssue.status === "in_progress" && (stoppedStatusOverride || stoppedContinuation))
      proposedDecision = { ...proposedDecision, statusAction: "in_progress", toStatus: "in_progress",
        reasonCode: NATIVE_RESPONSE_WAKE_WAITING_REASON, unblockDescriptor: null, effects: [{ kind: "release_checkout" }] };
    // On any other status the task keeps the status and unblock note the person gave it.
    else if (stoppedStatusOverride || stoppedContinuation)
      proposedDecision = { ...proposedDecision, statusAction: "preserve", toStatus: authoritativeStatus(authoritativeIssue.status),
        reasonCode: NATIVE_RESPONSE_WAKE_WAITING_REASON, unblockDescriptor: null, effects: [{ kind: "release_checkout" }] };
    // Only replace the interrupted turn's own reply, continuation or ordinary failure.
    // Independent decisions (including a save repair) keep their effects even on a moved task.
    // After a repair, replay of this same result still sees the interrupt.
    // The controller's missing-result fallback is not an answer. Match its key to
    // this interrupted turn's terminal event, not just a prefix or a wait reason.
    const fallbackWait = stalledTurn?.completedEventId && assessment.continuation?.kind === "response_wake"
      && assessment.continuation.idempotencyKey === stalledTurnEndKey(stalledTurn.completedEventId)
      && ["board_response_waiting", "board_response_wait_superseded", "external_chat_response_waiting"].includes(proposedDecision.reasonCode ?? "");
    const turnOutcome = fallbackWait || proposedDecision.statusAction === "done" || [
      NATIVE_RESPONSE_WAKE_WAITING_REASON, "live_continuation_registered", "completion_evidence_incomplete", "prior_status_preserved_no_live_path",
      "run_failed_partial_evidence_preserved", "native_run_failed_continuation_exhausted", "cancellation_run_only",
    ].includes(proposedDecision.reasonCode ?? "");
    // The decision that a stall's own takes the place of. What that one had to find unchanged at the commit still has to be,
    // and so has the task's owner: a task that another agent or another run has by then gets no hold and no run from this one.
    let beforeStall: typeof proposedDecision | null = null;
    if (stalledTurn && turnOutcome && !governanceGate && !ownQuestion && !reviewContext && !pauseHold) {
      const ownTask = ["todo", "in_progress"].includes(authoritativeIssue.status)
        && authoritativeIssue.assigneeAgentId === run.agentId && !authoritativeIssue.assigneeUserId && !stoppedAsStalled(run)
        && (authoritativeIssue.executionRunId === null || authoritativeIssue.executionRunId === run.id);
      if (ownTask) beforeStall = proposedDecision;
      proposedDecision = ownTask
        ? stalledTurnDecision(proposedDecision, stalledTurn, run, await personOfRun(input.db, run),
          await stalledTurnHold(input.db, run, authoritativeIssue.id, stalledTurn))
        // Someone moved the task on meanwhile: it keeps the status they gave it. So does a task whose stalled run the stop
        // had to cancel: it has its hold, and a result that lands after that starts no run.
        : { ...proposedDecision, statusAction: "preserve", toStatus: authoritativeStatus(authoritativeIssue.status),
          reasonCode: NATIVE_RESPONSE_WAKE_WAITING_REASON, unblockDescriptor: null, effects: [{ kind: "release_checkout" }, ...ownCleanup(proposedDecision)] };
    }
    // A verified stall notice owns no task transition, even when its result
    // would request review, completion or a different blocker. Keep governance
    // and workspace repair, never schedule more work from the notification.
    // Fork: nor does a run whose task a person blocked while it worked. Their block and its note stay.
    const personBlock = proposedDecision.statusAction !== "preserve" && !isConversation(authoritativeIssue)
      && await personBlockedTaskDuringRun(input.db, authoritativeIssue, run);
    if (personBlock || (authoritativeIssue.status === "blocked" && run.wakeupRequestId &&
        coordinator.recoveryHistory?.some(entry => record(entry).blockerStallWakeId === run.wakeupRequestId))) {
      proposedDecision = { ...proposedDecision, statusAction: "preserve", toStatus: "blocked", unblockDescriptor: null,
        ...(personBlock ? { reasonCode: PERSON_BLOCK_PRESERVED_REASON } : {}),
        effects: proposedDecision.effects.filter(effect => effect.kind === "create_interaction" || effect.kind === "release_checkout" ||
          effect.kind === "release_run_resources" || (effect.kind === "record_finalization_error" && effect.cause === "workspace_finalization_failed")) };
    }
    proposedDecision = gateDoneOnConfiguredReview(proposedDecision, reviewStage, run.agentId);
    let decision = conversationNativeDecision({
      conversation: isConversation(authoritativeIssue), terminalState,
      workspaceFinalizeStatus: input.workspaceFinalizeStatus, hasGovernanceGate: !!governanceGate,
      priorStatus: authoritativeStatus(authoritativeIssue.status), decision: proposedDecision,
    });
    // A finished chat preserves in_progress until its answer is posted. Do not
    // preserve our temporary file block instead, or undo somebody else's block.
    if (decision.reasonCode === "conversation_turn_finished" && preservedResultFinalization?.statusRestoration === "owned") {
      decision = { ...decision, statusAction: "in_progress", toStatus: "in_progress" };
    }
    const assessmentRow = await recordNativeWorkAssessment({
      db: input.db,
      companyId: run.companyId,
      issueId: authoritativeIssue.id,
      runId: run.id,
      turnId: resultRow.turnId,
      contractId: resultRow.completionContractId,
      contractCanonicalSha256: contractRow.canonicalSha256,
      resultId: resultRow.id,
      resultCanonicalSha256: resultRow.canonicalSha256,
      priorIssueStatus: authoritativeIssue.status,
      priorStatusVersion: Number(authoritativeIssue.statusVersion),
      priorDecisionId: authoritativeIssue.lastStatusDecisionId,
      policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION,
      assessment,
      supersedesAssessmentId,
      workspaceFinalizeStatus: input.workspaceFinalizeStatus,
      interactionResponsePath: responsePath,
      monitorDelivery,
      monitorWaitAt: assessment.continuation?.kind === "monitor" ? monitorWaitAt : null,
      monitorWaitCleared: statusInput.monitorWaitCleared && proposedDecision.reasonCode === "scheduled_monitor_cleared",
      preservedMonitorWait,
      supersededMonitorWait,
    });
    const arbitrating = await input.db
      .update(nativeRunFinalizations)
      .set({
        phase: "arbitrating",
        // The old decision refers to its original assessment through a
        // composite foreign key. Replace this pair together in the status
        // committer, after the new decision and its effects are durable.
        // Before any decision exists, retain the assessment for crash recovery.
        assessmentId: sql`case when ${nativeRunFinalizations.decisionId} is null
          then ${assessmentRow.id}::uuid else ${nativeRunFinalizations.assessmentId} end`,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(nativeRunFinalizations.runId, input.runId),
          eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner!),
        ),
      );
    if (crossProcessWorkEnabled() && arbitrating.count === 0) throw new NativeFinalizationDeferredError("lease_busy");
    try {
      const decidedOn = (beforeStall ?? decision).reasonCode;
      const repairBoardResponseWait =
        boardResponseWait !== null &&
        assessment.hasBlockingRemainingWork &&
        ["completion_evidence_incomplete", "prior_status_preserved_no_live_path"].includes(decidedOn ?? "");
      const commitDecision = () => commitNativeStatusDecision({
        db: input.db,
        companyId: run.companyId,
        issueId: authoritativeIssue.id,
        runId: run.id,
        assessmentId: assessmentRow.id,
        priorStatus: authoritativeIssue.status,
        priorStatusVersion: Number(authoritativeIssue.statusVersion),
        priorDecisionId: authoritativeIssue.lastStatusDecisionId,
        decision,
        // piRefusal comes only from isPiPolicyRefusal on the bound turn's persisted failure.
        codingTurnRefused: Boolean(piRefusal) && ownsProviderFailureDecision && !stopRequested && !reviewContext &&
          !governanceGate && !pauseHold && terminalState === "failed" && input.workspaceFinalizeStatus === "succeeded",
        requirePreservedResultFinalization: preservedResultFinalization ?? undefined,
        companyStoppedResultId: input.workspaceFinalizeStatus === "succeeded" && terminalState === "succeeded"
          && stoppedByCompanyOnly(run) ? resultRow.id : undefined,
        supersededExternalReviewRequests: supersededReviews.length && !governanceGate &&
          ["completion_claim_policy_accepted", "completion_contract_satisfied", "external_chat_response_waiting", "scheduled_monitor_waiting"].includes(decision.reasonCode ?? "")
          ? { agentId: run.agentId, resultId: resultRow.id, interactionIds: supersededReviews.map(({ interaction }) => interaction.id) } : undefined,
        requireMonitorWait: decision.reasonCode === "scheduled_monitor_waiting" && monitorWaitAt
          ? { agentId: run.agentId, nextCheckAt: monitorWaitAt } : undefined,
        requireMonitorDelivery: decision.reasonCode === "scheduled_monitor_dispatched"
          ? monitorDelivery ?? undefined : undefined,
        requireSupersededMonitorWait: decision.reasonCode === "scheduled_monitor_superseded"
          || (proposedDecision.reasonCode === "scheduled_monitor_superseded" && supersededMonitorWait?.commentId === null)
          ? supersededMonitorWait ?? undefined : undefined,
        requirePreservedMonitorWait: decision.reasonCode === "scheduled_monitor_preserved"
          ? preservedMonitorWait ?? undefined : undefined,
        requirePlanWaitSource:
          decision.reasonCode === "native_plan_accepted_waiting_for_continuation"
            ? planWait?.source : undefined,
        requireInteractionResponse: responseId && (decision.reasonCode === "governance_response_continuation_queued" ||
          decision.reasonCode === "completion_evidence_incomplete" || decision.reasonCode === "prior_status_preserved_no_live_path" ||
          (decision.reasonCode === "governed_response_waiting" && governanceGate?.id === responseId))
          ? { id: responseId, path: responsePath } : undefined,
        requirePendingCapQuestionId: capReport && decision.reasonCode === OWN_QUESTION_UNANSWERED_REASON ? ownQuestion ?? undefined : undefined,
        requireNoPendingChildCompletion: (decision.statusAction === "done" || capDecision(decision.reasonCode) || stoppedCapRetry) && !reviewContext
          ? childCompletionRecipient : undefined,
        requireModelRejectionOwner: decision.reasonCode === "native_provider_model_rejected"
          ? { agentId: run.agentId, reviewContext }
          : undefined,
        requireProviderFailureOwner: decision.reasonCode?.startsWith("native_provider_overloaded")
          || decision.reasonCode === PROVIDER_POLICY_REFUSAL
          // Fork: a refused turn that goes on, on the same model or another, takes the same locked owner check as the refusal.
          || (refusedTurn !== null && decision.reasonCode === NATIVE_RUN_FAILED_CONTINUED_REASON)
          || beforeStall !== null || decision.reasonCode === "native_run_failed_continuation_exhausted"
          || decision.reasonCode === NATIVE_TOOL_RECEIPT_LIMIT_CODE
          || capDecision(decision.reasonCode) || decision.reasonCode === CAP_START_REFUSED
          || decision.reasonCode === NATIVE_ENVIRONMENT_BLOCKER_CODE
          || decision.reasonCode === NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE
          || decision.reasonCode === NATIVE_AGENT_BLOCKER_CONTINUATION_CODE
          || decision.reasonCode === NATIVE_AGENT_BLOCKER_HANDOFF_CODE
          || decision.reasonCode === RETIRED_CASE_HANDOFF_CONTINUATION_CODE || stoppedRetry
          ? { agentId: run.agentId, reviewContext, noQueuedChatRequest: stoppedCapRetry } : undefined,
        requireBoardResponseWaitSource:
          decidedOn === "board_response_waiting" || repairBoardResponseWait
            ? boardResponseWait?.source
            : undefined,
        requireBoardResponseWaitOrigin:
          decidedOn === "board_response_waiting" ||
          decidedOn === "board_response_wait_superseded" ||
          repairBoardResponseWait
            ? (boardResponseWaitOrigin ?? undefined)
            : undefined,
        requireExternalChatResponseWaitAuthorization:
          ["external_chat_response_waiting", "preserved_result_status_unproven"].includes(decidedOn ?? "")
            ? { agentId: run.agentId, ...(publishedReviewContinuation ? { completionContinuationKey: publishedReviewContinuation.idempotencyKey } : {}) }
            : undefined,
        reviewResponsePresentation:
          decision.reasonCode === "governed_response_waiting" &&
          governanceGate?.kind === "interaction" &&
          externalChatResponseWaitAuthorization === "authorized"
            ? {
                agentId: run.agentId,
                resultId: resultRow.id,
                gateId: governanceGate.id,
              }
            : undefined,
        externalChatResponseTurn: externalChatResponseWaitAuthorization !== "not_applicable",
        refusedRunsBefore: refusedTurn?.before,
        failpoint: input.failpoint,
        ...(crossProcessWorkEnabled() ? { requireFinalizer: { leaseOwner: claim.leaseOwner!,
          stopRequested, turnStopRequested: nativeRunTurnStopRequested(savedStop) } } : {}),
      });
      const committed = await commitDecision().catch((error: unknown) => {
        // A dependency refusal rolled back the whole decision, including
        // continuation wakes. Save the result without starting blocked work.
        const blockers = error instanceof HttpError && error.status === 422
          ? record(error.details).unresolvedBlockerIssueIds : null;
        if (decision.statusAction !== "in_progress" || !Array.isArray(blockers) || !blockers.length) throw error;
        // Plan delivery requires an in_progress projection. Keep its normal
        // retry instead of committing without the guarded plan comment.
        if (decision.reasonCode === "native_plan_accepted_waiting_for_continuation") throw error;
        // Keep the reason and its guards: the committer uses them to post a
        // Board answer exactly once and to revalidate external responses.
        // Only a continuation wake would start the blocked work.
        const blockedWake = decision.effects.some(effect => effect.kind === "enqueue_continuation");
        decision = { ...decision, statusAction: "preserve", toStatus: authoritativeStatus(authoritativeIssue.status),
          reasonCode: blockedWake ? "dependency_blocked_status_preserved" : decision.reasonCode,
          effects: decision.effects.map(effect => effect.kind === "enqueue_continuation" ? { kind: "release_checkout" } : effect) };
        return commitDecision();
      });
      decision = committed.appliedDecision;
      crashPoint("native.finalize.after_decision_before_projection");
      const now = new Date();
      const finalizationFailed = decision.effects.some(
        (effect) => effect.kind === "record_finalization_error",
      );
      const finalizationPhase = finalizationFailed
        ? "retryable_failure"
        : "committed";
      // commitNativeStatusDecision() already committed its own transaction above.
      // Its "cancel_continuations" effect (status-decision-committer.ts) writes a
      // terminal status to this same run and emits for it. Skip the emit here in
      // that case so one run reaching a terminal state emits exactly one event.
      const alreadyEmittedByCommittedDecision = decision.effects.some(
        (effect) => effect.kind === "cancel_continuations",
      );
      const clearExecutionFailure = input.projectRunStatus && finalizationPhase === "committed" && terminalState === "succeeded";
      const finalizationMetadata = {
        ...(providerExplanation ? { providerFailure: providerExplanation } : {}),
        ...(providerFailure ? { nativeProviderFailure: providerFailure.diagnostic } : {}),
        ...(turnFailure ? { nativeTurnFailure: turnFailure } : {}),
        // Fork: the watchdog's own interrupt is the recorded reason of this cancellation.
        ...(stalledTurn && terminalState === "cancelled" && !record(savedStop).cancellation ? { cancellation: cancelledByInterrupt(stalledTurn) } : {}),
        finalizationPhase,
        ...(finalizationPhase === "committed" ? { failureCode: null, originalFailureCode: null, nextAttemptAt: null } : {}),
        assessmentId: assessmentRow.id,
        decisionId: committed.decision.id,
        authoritativeDecision: decision.toStatus,
        finalizationPolicyVersion: decision.policyVersion,
        finalizationReasonCode: decision.reasonCode,
        // Only the locked status transaction can mint this presentation
        // proof. Never carry a runner-provided marker forward.
        externalChatReviewPresentation: record(
          committed.decision.decisionJson,
        ).externalChatReviewPresentation
          ? {
              ...record(
                record(committed.decision.decisionJson)
                  .externalChatReviewPresentation,
              ),
              decisionId: committed.decision.id,
            }
          : null,
        ...(record(committed.decision.decisionJson)
          .externalChatReviewPresentation
          ? { nativeResult: redactNativeResultText(result) }
          : {}),
        verificationCaveats: redactNativeResultText(assessment.verificationCaveats),
        ignoredAttentionRequests: redactNativeResultText(assessment.ignoredAttentionRequests),
        issueStatusBefore: authoritativeIssue.status,
        issueStatusAfter: committed.issue.status,
        statusVersionBefore: Number(authoritativeIssue.statusVersion),
        statusVersionAfter: Number(committed.issue.statusVersion),
        workspaceFinalizeStatus: input.workspaceFinalizeStatus,
      };
      const projectedStatus = terminalState === "succeeded" ? "succeeded" as const
        : terminalState === "cancelled" ? "cancelled" as const : "failed" as const;
      // Workspace persistence may finish after Stop has already cancelled the
      // run. Preserve that terminal outcome while retaining the accepted result
      // and finalization receipts. Evaluate against the locked current row,
      // including a cancellation that won after this finalizer read the run.
      const projectedRunStatus = sql`case when ${heartbeatRuns.status} = 'cancelled'
        then ${heartbeatRuns.status} else ${projectedStatus} end`;
      const projectedResult = sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
        || ${JSON.stringify(finalizationMetadata)}::jsonb
        || ${clearExecutionFailure ? sql`case when ${heartbeatRuns.status} = 'cancelled' then '{}'::jsonb
          else ${recoveredExecutionFailureMetadata()} end` : sql`'{}'::jsonb`}`;
      const providerFailureLine = !providerFailure && typeof record(run.resultJson).nativeProviderFailureLine === "string"
        ? nativeProviderFailureLineFromText(record(run.resultJson).nativeProviderFailureLine as string) : null;
      const failedTurnHadGenericMessage = sql`(${heartbeatRuns.error} is null or btrim(${heartbeatRuns.error}) = ''
        or btrim(${heartbeatRuns.error}) = 'Native session failed')`;
      const nextError = providerFailure ? sql`coalesce(${heartbeatRuns.error}, ${providerFailure.errorMessage})`
        : providerFailureLine && !clearExecutionFailure
          ? sql`case when ${failedTurnHadGenericMessage}
              then ${appendNativeProviderFailureLine("Native session failed", providerFailureLine)}
              else ${heartbeatRuns.error} end`
          : clearExecutionFailure ? sql`null` : sql`${heartbeatRuns.error}`;
      const nextErrorCode = providerFailure ? sql`coalesce(${heartbeatRuns.errorCode}, ${providerFailure.errorCode})`
        : clearExecutionFailure ? sql`null` : sql`${heartbeatRuns.errorCode}`;
      // A run projected to failed always records why, even when the provider
      // reported a failed terminal without a classified failure. A recorded
      // runner turn failure names that cause.
      const projectsFailedStatus = input.projectRunStatus && projectedStatus === "failed";
      // Ours: the run's Runner hit a full sandbox disk (its executor saw the Runner's ENOSPC and marked the run), and the
      // turn then failed with no provider cause. The message names the full disk; the code stays the ordinary one, so
      // the task's usual automatic continuation still applies.
      const turnExplanation = explainNativeTurnFailure(turnFailure) ?? NATIVE_RUN_FAILED_UNEXPLAINED;
      const sandboxDiskFull = !providerFailure && record(run.resultJson).sandboxDiskFull !== undefined
        ? { errorCode: turnExplanation.errorCode, error: NATIVE_SANDBOX_DISK_FULL_TURN_MESSAGE } : null;
      // Ours: the Runner was lost in the middle of the turn, and the restored turn failed with no provider cause. The
      // message names the loss and the tool call it cut off; the ordinary code still continues the task.
      const runnerLost = !providerFailure && record(run.resultJson).nativeRunnerLost !== undefined
        ? { errorCode: turnExplanation.errorCode, error: nativeRunnerLostTurnMessage(record(run.resultJson).nativeRunnerLost) } : null;
      const stderrFailure = providerFailureLine && !explainNativeTurnFailure(turnFailure)
        ? { errorCode: turnExplanation.errorCode, error: appendNativeProviderFailureLine("Native session failed", providerFailureLine)! } : null;
      const explained = projectsFailedStatus
        ? explainFailedRun(sandboxDiskFull ?? runnerLost ?? stderrFailure ?? turnExplanation, { error: nextError, errorCode: nextErrorCode })
        : null;
      const projectedError = explained?.error ?? sql`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.error}
        else ${nextError} end`;
      const projectedErrorCode = explained?.errorCode ?? sql`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.errorCode}
        else ${nextErrorCode} end`;
      const projectionChanged = or(
        sql`${heartbeatRuns.nativePhase} is distinct from ${finalizationPhase}`,
        sql`${heartbeatRuns.resultJson} is distinct from ${projectedResult}`,
        sql`${heartbeatRuns.error} is distinct from ${projectedError}`,
        sql`${heartbeatRuns.errorCode} is distinct from ${projectedErrorCode}`,
        ...(clearExecutionFailure && projectedStatus === "succeeded" ? [eq(heartbeatRuns.livenessState, "failed")] : []),
        ...(input.projectRunStatus ? [
          sql`${heartbeatRuns.status} is distinct from ${projectedRunStatus}`,
          isNull(heartbeatRuns.finishedAt),
        ] : []),
      );
      const projectRun = (tx: Db) => tx
        .update(heartbeatRuns)
        .set({
          executionStatusDeliveryId: sql`case when ${projectionChanged}
            then ${randomUUID()}::uuid else ${heartbeatRuns.executionStatusDeliveryId} end`,
          ...(input.projectRunStatus
            ? {
                status: projectedRunStatus,
                finishedAt: sql`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.finishedAt}
                  when ${heartbeatRuns.status} is distinct from ${projectedStatus} then ${now.toISOString()}::timestamptz else coalesce(${heartbeatRuns.finishedAt}, ${now.toISOString()}::timestamptz) end`,
              }
            : {}),
          nativePhase: finalizationPhase,
          nativePhaseUpdatedAt: now,
          ...(clearExecutionFailure || providerFailure || projectsFailedStatus ? { error: projectedError, errorCode: projectedErrorCode } : {}),
          ...(clearExecutionFailure && projectedStatus === "succeeded" ? recoveredFailedLivenessFields() : {}),
          resultJson: projectedResult,
          updatedAt: now,
        })
        .where(eq(heartbeatRuns.id, run.id))
        .returning();
      const projection = await input.db.transaction(async transaction => {
        const tx = transaction as unknown as Db;



        const [before] = await tx.select({ status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode,
          nativePhase: heartbeatRuns.nativePhase, finishedAt: heartbeatRuns.finishedAt })
          .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)))
          .for("update").limit(1);
        if (!before) return null;
        if (input.projectRunStatus) await notifyExternalAgentSettlement(tx, { companyId: run.companyId, runId: run.id });
        await notifyNativeRecoveryNotices(tx, { companyId: run.companyId, runId: run.id });
        await notifyNativeRunProjection(tx, { companyId: run.companyId, runId: run.id });
        await notifyNativeEnvironmentSettlement(tx, { companyId: run.companyId, runId: run.id });
        await notifyRetainedNativeSessionCleanup(tx, { companyId: run.companyId, runId: run.id });
        if (input.projectRunStatus) await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
        if (input.projectRunStatus) await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
        if (input.projectRunStatus) await notifyUnsafeWorkspaceExportRunChange(tx, run);
        if (input.projectRunStatus) await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
        await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
        await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId: coordinator.issueId });
        const [after] = await projectRun(tx);
        if (after && input.projectRunStatus) {
          await answerCustody.release(tx, after);
          await settleNativeTerminalWake(tx, after);
        }
        return after ? { before, after } : null;
      });
      const updatedRun = projection?.after;
      // Fork: a person pressed Stop after the decision above, on the run they still saw.
      if (updatedRun && nativeRunTurnStopRequested(updatedRun.resultJson))
        await withdrawContinuationOfStoppedRun(input.db, updatedRun, coordinator.issueId);
      // A run that left running wakes its workspace-busy waiters after the
      // commit, never under this transaction's run lock.
      if (input.projectRunStatus && projection?.before.status === "running")
        await wakeWorkspaceWaitersAfterRunEnded(input.db, run.id);
      const postCommitSettled = await Promise.allSettled([
        (async () => {
          if (
            input.projectRunStatus &&
            !alreadyEmittedByCommittedDecision &&
            projection && projection.after.status !== projection.before.status
          ) {
            await emitAgentTaskRun(input.db, projection.after);
            void reportRunFailure(input.db, projection.after);
          } else if (input.projectRunStatus && !alreadyEmittedByCommittedDecision && projection
            && isNewTerminalRunFailure(projection.before, projection.after)) {
            void emitAgentTaskRun(input.db, projection.after);
            void reportRunFailure(input.db, projection.after);
          }
        })(),
        (async () => {
          if (input.projectRunStatus)
            await materializeCommittedReviewResponse(input.db, input.runId);
          if (input.projectRunStatus && finalizationPhase === "committed" && !input.skipNativeResponsePresentation)
            await repairCommittedNativeChatResponse(input.db, {
              companyId: run.companyId,
              issueId: coordinator.issueId,
              runId: run.id,
            });
          if (input.projectRunStatus && finalizationPhase === "committed" && !input.skipExternalConversationSettlement) {
            await settleExternalConversation(input.db, run.companyId, coordinator.issueId).catch((err) => {
              logger.warn({ err, runId: run.id }, "Slack conversation settlement deferred to reconciliation");
            });
          }
        })(),
        finalizationPhase === "committed" && !input.skipNativeRecoveryNotices
          ? resolveCommittedNativeRecoveryNotices(input.db, { companyId: run.companyId, runId: run.id, issueId: coordinator.issueId })
            // Fork: and the card of the failed start that this run went on from.
            .then(() => settleAnsweredFailureNotice(input.db, { companyId: run.companyId, runId: run.id, issueId: coordinator.issueId }))
          : Promise.resolve(),
        input.projectRunStatus && updatedRun && !input.skipExternalAgentSettlement
          ? reconcileMuseNativeTerminalRun(input.db, updatedRun)
          : Promise.resolve(),
      ]);
      for (const settled of postCommitSettled) unwrapSettled(settled);
      return {
        ...coordinator,
        phase: finalizationPhase,
        assessmentId: assessmentRow.id,
        decisionId: committed.decision.id,
        ...(stalledTurn && decision.reasonCode === "finalization_failed_claim_preserved" ? { stalledWorkspaceRepair: true } : {}),
      };
    } catch (error) {
      if (error instanceof NativeStatusRaceError && attempt < 2) {
        supersedesAssessmentId = assessmentRow.id;
        await new Promise((resolve) => setTimeout(resolve, 25 * (attempt + 1)));
        continue;
      }
      return recordRetryableFailure({
        db: input.db,
        run,
        coordinator,
        failureCode:
          error instanceof NativeStatusRaceError
            ? "status_cas_exhausted"
            : "side_effect_planning_failed",
        message: error instanceof Error ? error.message : String(error),
        nextAction:
          error instanceof NativeStatusRaceError
            ? "Reassess against the latest authoritative issue status version."
            : "Retry atomic status and liveness materialization from the persisted assessment.",
        projectRunStatus: input.projectRunStatus,
      });
    }
  }
  throw new Error("native_finalization_status_race");
}
