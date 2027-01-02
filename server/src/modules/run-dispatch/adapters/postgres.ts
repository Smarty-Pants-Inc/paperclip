import { randomUUID } from "node:crypto";
import { notFound } from "../../../errors.js";
import { notifyExecutionRunWork } from "../../../services/execution-control-notifications.js";
import { removalForRun, settleRemovalReadiness, type RemovalWait } from "../../../services/last-blocker-removal.fork.js";
import { wakeWorkspaceWaitersAfterCommit } from "../../../services/workspace-busy-wake-after-run-end.js";
import { notifyDeferredExecutionWork, notifyDeferredWakesForIssue } from "../../../services/deferred-execution-notifications.js";
import { hasRequiredWorkspaceRecovery } from "../../../services/workspace-restore-recovery-state.js";
import { readNativeWorkspaceSyncReference } from "../../../services/native-runtime/native-workspace-sync.js";
import { isPreDispatchExecutionWaitVerified } from "../../../services/pre-dispatch-execution-wait.js";
import { isUnstartedAttempt } from "../../../services/unstarted-run-permission.fork.js";
import { isUserCommentContinuationReason } from "../../../services/explicit-native-continuation.js";
import { sealLegacyAnswers } from "../../../services/native-runtime/first-turn-queued-input.js";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../../../lib/queued-comment-context.js";
import { notifyExternalAgentSettlement } from "../../external-agents/index.js";
import { notifyUnsafeWorkspaceExportRecovery } from "../../../services/unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../../../services/cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../../../services/instruction-collection-notifications.js";
import { notifyScheduledRetryCancellation } from "../../../services/scheduled-retry-cancellation-notifications.js";
import { personBlockedWaitingRun } from "../../../services/native-runtime/person-block.fork.js";
import { savedStallNoticeDenied } from "../../../services/native-runtime/stall-notice-access.fork.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE } from "../../../services/native-runtime/native-tool-call-limit.js";
import { ANSWERED_FROM_ALARM, ANSWERED_FROM_ALARM_MESSAGE, answeredStart, restAnsweredChat } from "../../../services/native-runtime/alarm-answer.fork.js";
import { beforeCapTurn, capStart, withdrawnBeforeTurn } from "../../../services/native-runtime/cap-start.fork.js";
import { lockedRun as runUnderLock, lockRunRow, type LoadedRun } from "../../../services/heartbeat/loaded-run.js";
import { readClaimedNativeStopRecovery } from "../../../services/native-runtime/native-cancellation-request.js";
import { currentCrashReceipt, withCurrentCrashReceipt } from "../../../services/native-runtime/crash-start-moved.fork.js";
import { automaticCrashResume, automaticTurnStillOwned, crashDecisionCurrent, crashTurnTaskFields } from "../../../services/native-runtime/native-terminal-hold.js";
import { hasConversationContinuationPolicy } from "../../../services/conversation-continuation.js";
import { recordedUserStop, requestedRunCancellation, userStopBoundaryAt } from "../../../services/run-cancellation.js";
import { unnamedExecutionWait } from "../../../services/deferred-execution-wait.js";
import { getExecutionBlocker } from "../../../services/execution-blocker.js";
import { isSupersededReviewStop } from "../../../services/superseded-review-stop.js";
import { continueFreshInTransaction, recordFreshContinuationCheck } from "../../../services/fresh-continuation-fallback.js";
import { validateReconstructedWorkspaceDispatch } from "../../../services/native-runtime/native-workspace-reconstruction.js";
import { getNativeReviewAssignment } from "../../../services/native-runtime/native-review-participant.js";
import { and, asc, eq, gte, inArray, isNull, lt, lte, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  agents,
  budgetReservations,
  companies,
  connectionIntentDeliveries,
  heartbeatRuns,
  issueRecoveryActions,
  issueComments,
  issueThreadInteractions,
  issueTreeHolds,
  issues,
  nativeRunFinalizations,
  projects,
} from "@paperclipai/db";
import { pendingCardAddressedTo } from "../../../services/addressed-interaction-card.js";
import { ISSUE_DISPOSITION_REPAIR_RETRY_REASON, isUuidLike } from "@paperclipai/shared";
import { textAsUuid } from "../../../database-id-filter.js";
import {
  withOperationAccountingTransaction,
  withPipelinedCompanyLockAccountingTransaction,
} from "../../../services/accounting-transaction.js";
import { lockBudgetAdmissionControls } from "../../../services/budget-admission-controls.js";
import type { ActivityPublication } from "../../../services/activity-log.js";
import { parseObject } from "../../../adapters/utils.js";
import { evaluateAgentInvokabilityFromDb } from "../../../services/agent-invokability.js";
import {
  agentScopeFields,
  budgetService,
  budgetServiceInTransaction,
  companyScopeFields,
  loadActiveHardStopBudgetPoliciesForReservation,
  projectScopeFields,
  recheckAdmittedRunBudgetReadOnly,
  type RetainedBudgetScopeRows,
} from "../../../services/budgets.js";
import { lockRunBudgetRecoveryOwnerInTransaction, recheckRunBudgetReservationInTransaction } from "../../../services/budget-reservations.js";
import { isCompletedOnboardingHandoffWake } from "../../../services/chat-completion-delivery.js";
import { isUnstartedTaskQuestionAnswer } from "../../../services/unstarted-task-question-answer.js";
import { isVerifiedDependencyInteractionResponse } from "../../../services/queued-interaction-response.js";
import { returnAnswerRefusedByBlock } from "../../../services/waiting-answer-on-blocked-task.fork.js";
import { agentBlockingQuestionState } from "../../../services/blocked-question-answer.js";
import { startsLikeMessage } from "../../../services/person-answer-start.fork.js";
import { restoreSavedReceipt, savedDecision, savedReceiptCurrent, savedRunCurrent } from "../../../services/saved-receipt-authority.js";
import { isHeartbeatWakeOnDemandEnabled } from "../../../services/heartbeat-policy.js";
import { notifyChatRunMilestones } from "../../../services/chat-run-milestone-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../../services/delivery-work-notifications.js";
import { connectionContinuationPendingResponse } from "../../../services/satisfied-connection-intents.js";
import { hasPendingLinkedApproval } from "../../../services/issue-approvals.js";
import { collectDispositionRepairSourceState } from "../../../services/recovery/disposition-repair.js";
import { legacyDispositionEpisode, legacyDispositionFingerprint } from "../../../services/recovery/legacy-continuation.js";
import { appendHeartbeatRunEvent } from "../../../services/heartbeat-run-events.js";
import { heartbeatRunJsonKeys } from "../../../services/heartbeat/run-json-keys.js";
import { emitAgentTaskRun } from "../../../services/agent-task-run-telemetry.js";
import { issueService } from "../../../services/issues.js";
import { verifyBlockerStallWake } from "../../../services/recovery/blocker-stall-wakeups.js";
import { verifyIssueMonitorWake } from "../../../services/issue-monitors.js";
import { readPredecessorRetirementFallback } from "../../../services/native-runtime/predecessor-retirement.js";
import {
  issueTreeControlService,
  isVerifiedIssueTreeControlInteractionWake,
  ISSUE_PAUSED_ERROR_CODE,
  ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
  pauseSuppressionResult,
} from "../../../services/issue-tree-control.js";
import {
  continuationSummaryParksExecutor,
  getIssueContinuationSummaryDocument,
} from "../../../services/issue-continuation-summary.js";
import { parseIssueExecutionState } from "../../../services/issue-execution-policy.js";
import { decideQueuedRunStaleness, decideScheduledRetryGate } from "../domain/policy.js";
import type {
  QueuedRunFacts,
  ReviewParticipantFacts,
  RetryReasonKind,
  ScheduledRetryFacts,
} from "../domain/policy.js";
import {
  MAX_TURN_CONTINUATION_RETRY_REASON,
  PENDING_INTERACTION_WAKE_REASON,
  WORKSPACE_BUSY_RETRY_REASON,
  allowsIssueInteractionWake,
  deriveCommentId,
  isNonAssigneeWorkspaceBusyRetry,
  isRefusalRelayContext,
  isResolvedInteractionContinuationWakeContext,
} from "../domain/wake-context.js";
import type {
  CancelStaleQueuedRunInput,
  AdmitReplacementRunnerLaunchInput,
  AdmitReplacementRunnerLaunchOutcome,
  DispatchResolvedInteractionInput,
  DispatchResolvedInteractionOutcome,
  DueRetryRun,
  EvaluateScheduledRetryGateInput,
  ListDueRetriesInput,
  PromoteOrCancelDueRetryInput,
  RunDispatchWriter,
  ScheduledRetryReader,
} from "../application/ports.js";
import type {
  CancelStaleQueuedRunOutcome,
  PostCommitEffect,
  PromoteScheduledRetryOutcome,
} from "../application/types.js";
import { RunDispatchApplicationError } from "../application/types.js";
import { parkWorkspaceBusyRetryInTx } from "./workspace-busy-wait.js";
import { parkEnvironmentProviderWaitInTx } from "./environment-provider-wait.js";
import { runContextWithRedactionHistory } from "../../../services/run-secret-redaction.js";
import { saveRefusedPersonMessages } from "./refused-person-messages.js";
import { saveRefusedAgentDirection } from "../../../services/agent-direction.fork.js";
import { keepActOfRefusedRun, returnKeptDecision } from "../../../services/acts-during-save.fork.js";

type HeartbeatRun = typeof heartbeatRuns.$inferSelect;

// An uncorrelated board Stop commits executionCancellation before its
// startup fence. Neither budget admission nor handoff may bridge that gap.
function dispatchStopped(run: HeartbeatRun) {
  return Boolean(run.resultJson?.cancellation || run.resultJson?.startupCancellation ||
    (run.runtimeMode === "native" && run.resultJson?.executionCancellation));
}
type LoadGateFactsInput = {
  conversationContinuation: boolean;
  responsibleUserId: string | null;
  runId: string;
  companyId: string;
  agentId: string;
  contextSnapshot: Record<string, unknown>;
  scheduledRetryReason: string | null;
  retryReasonOverride?: string | null;
  wakeupRequestId: string | null;
};
type LoadGateFactsResult =
  | { agentFound: true; facts: ScheduledRetryFacts }
  | { agentFound: false; issueId: string | null };
type LoadStalenessFactsInput = {
  /** Fork: the run itself while it waits in the queue. */
  waitingRun?: HeartbeatRun;
  saved: ReturnType<typeof savedDecision>;
  requireExecution: boolean;
  requiresRemovalCheckout: boolean;
  responsibleUserId: string | null;
  conversationContinuation: boolean;
  runId: string;
  companyId: string;
  agentId: string;
  issueId: string;
  contextSnapshot: Record<string, unknown>;
  scheduledRetryReason: string | null;
};
type CancelSuppressedRetryInput = {
  removalWait?: RemovalWait;
  runId: string;
  companyId: string;
  now: Date;
  reason: string;
  errorCode: string;
  issueId: string | null;
  details: Record<string, unknown>;
};
type CancelSuppressedRetryResult = { applied: true; run: HeartbeatRun } | { applied: false };

const NO_REVIEW_PARTICIPANT: ReviewParticipantFacts = {
  isInReview: false,
  hasParticipant: false,
  participantIsAgent: false,
  participantAgentId: null,
  currentStageType: null,
  currentParticipant: null,
};

async function readNativeReviewParticipantFacts(db: Db, input: {
  companyId: string; issueId: string; agentId: string; contextSnapshot: unknown;
}): Promise<ReviewParticipantFacts | null> {
  const review = await getNativeReviewAssignment(db, input);
  return review ? {
    isInReview: true, hasParticipant: true, participantIsAgent: true,
    participantAgentId: input.agentId, currentStageType: "native_completion_review",
    currentParticipant: { type: "agent", agentId: input.agentId, interactionId: review.interaction.id },
  } : null;
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

async function continuesNoWorkRunOnBlockedTask(dbOrTx: Db,
  input: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await dbOrTx.select({ resultJson: heartbeatRuns.resultJson, retryOfRunId: heartbeatRuns.retryOfRunId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  let fallback = readPredecessorRetirementFallback(run?.resultJson);
  if (!fallback && run?.retryOfRunId) {
    const [source] = await dbOrTx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.retryOfRunId)));
    fallback = readPredecessorRetirementFallback(source?.resultJson);
  }
  return fallback?.issueStatusAtFailure === "blocked";
}

function classifyRetryReasonKind(retryReason: string | null, contextSnapshot?: Record<string, unknown>): RetryReasonKind {
  // Fork: a tool-call-cap continuation stays one through a resource wait (workspace_busy keeps the wake's context):
  // a person's block after scheduling still stops it.
  if (contextSnapshot?.livenessContinuationReason === NATIVE_TOOL_CALL_LIMIT_CODE) return "native_safe_replacement";
  if (retryReason === MAX_TURN_CONTINUATION_RETRY_REASON) return "max_turn_continuation";
  if (retryReason === ISSUE_DISPOSITION_REPAIR_RETRY_REASON) return "disposition_repair";
  if ((retryReason === "ai_connection_busy" || retryReason === "ai_connection_pool_wait" || retryReason === "provider_limit_wait")) return "ai_connection_wait";
  if (["native_safe_replacement", "native_provider_overloaded", "native_environment_blocker", "native_agent_blocker_continuation",
    "native_resume_refused_continuation", "interrupted_preparation",
    // Fork: the Pi driver's tool-call cap continuation is owned like the other native continuations: a person's
    // later block or another run's lock stops it before dispatch.
    NATIVE_TOOL_CALL_LIMIT_CODE].includes(retryReason ?? "")) return "native_safe_replacement";
  return "other";
}

function buildReviewParticipantFacts(input: {
  isInReview: boolean;
  executionState: ReturnType<typeof parseIssueExecutionState>;
}): ReviewParticipantFacts {
  const isPending = input.executionState?.status === "pending";
  const currentParticipant = isPending ? (input.executionState?.currentParticipant ?? null) : null;
  return {
    isInReview: input.isInReview,
    hasParticipant: currentParticipant !== null,
    participantIsAgent: currentParticipant?.type === "agent",
    participantAgentId:
      currentParticipant?.type === "agent" ? (currentParticipant.agentId ?? null) : null,
    currentStageType: isPending ? (input.executionState?.currentStageType ?? null) : null,
    currentParticipant: currentParticipant as Record<string, unknown> | null,
  };
}

function queuedEffect(run: HeartbeatRun): PostCommitEffect {
  return {
    kind: "run_queued",
    companyId: run.companyId,
    runId: run.id,
    agentId: run.agentId,
    invocationSource: run.invocationSource,
    triggerDetail: run.triggerDetail,
    wakeupRequestId: run.wakeupRequestId,
  };
}

function statusEffect(run: HeartbeatRun, previousStatus: string | null): PostCommitEffect {
  return {
    kind: "run_status_published",
    companyId: run.companyId,
    runId: run.id,
    agentId: run.agentId,
    status: run.status,
    invocationSource: run.invocationSource,
    triggerDetail: run.triggerDetail,
    error: run.error,
    errorCode: run.errorCode,
    contextSource: readNonEmptyString(parseObject(run.contextSnapshot).source),
    startedAt: run.startedAt,
    finishedAt: run.finishedAt,
    result: parseObject(run.resultJson),
    issueId: readNonEmptyString(parseObject(run.contextSnapshot).issueId),
    previousStatus,
  };
}

export function createPostgresRunDispatchAdapter(
  db: Db,
): ScheduledRetryReader & RunDispatchWriter & {
  cancelOnIssueCompletion(run: HeartbeatRun, issueId: string, monitorSettled?: boolean): Promise<CancelStaleQueuedRunOutcome>;
} {
  const budgets = budgetService(db);
  const treeControlSvc = issueTreeControlService(db);
  const issuesSvc = issueService(db);

  async function withRunOwnershipLocks<T>(
    input: { runId: string; companyId: string; recoveryLeaseOwner?: string; enforceContinuationOwnership?: boolean },
    onMissing: () => T,
    operation: (
      tx: Db,
      run: HeartbeatRun,
      publications: ActivityPublication[],
      retainedScopeRows?: RetainedBudgetScopeRows,
    ) => Promise<T>,
    mode: "accounting" | "ownership",
    isolation: "snapshot" | "read committed" = "snapshot",
    configurationFence?: DispatchResolvedInteractionInput<unknown>["configurationFence"],
    admittedContext?: HeartbeatRun["contextSnapshot"],
  ): Promise<T> {
    // Queue editing and claiming already use issue -> wake -> run. Read the
    // immutable issue reference without a lock first, then acquire issue ->
    // run here as well. Locking the run first can deadlock with a claimant
    // that owns the issue lock and is waiting for the run.
    for (let attempt = 0; attempt < 3; attempt += 1) {
      // Phase one already read the workspace approval target. Re-read on a
      // changed target or a standalone replacement launch, never after locking the run.
      const skipPreTxHint = mode === "ownership" && admittedContext !== undefined && attempt === 0;
      const hint = skipPreTxHint
        ? null
        : await db
            .select({
              // Every key issueToLock reads.
              contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId", "workspaceWaitIssueId"]),
              agentId: heartbeatRuns.agentId, projectId: budgetReservations.projectId })
            .from(heartbeatRuns)
            .leftJoin(budgetReservations, and(eq(budgetReservations.runId, heartbeatRuns.id), eq(budgetReservations.companyId, heartbeatRuns.companyId)))
            .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)))
            .then((rows) => rows[0] ?? null);
      if (!skipPreTxHint && !hint) return onMissing();
      // Already-admitted ordinary work owes the budget/run gate, not another
      // continuation or chat-control issue lock. Its authority is captured on
      // the run and reservation; protected recovery retains its admission.
      // A workspace successor needs the issue lock for approval links even
      // when a distinct reviewer cannot own the assignee's execution lock.
      const issueToLock = (snapshot: unknown) => {
        const context = parseObject(snapshot);
        const id = readNonEmptyString(context.issueId);
        return input.enforceContinuationOwnership !== false || context.workspaceWaitIssueId === id ? id : null;
      };
      const hintedIssueId = issueToLock(skipPreTxHint ? admittedContext : hint!.contextSnapshot);

      const finishLocked = async (
        typedTx: Db,
        run: HeartbeatRun | null,
        publications: ActivityPublication[],
        retainedScopeRows?: RetainedBudgetScopeRows,
      ) => {
        if (!run) return { kind: "missing" as const };

        const lockedIssueId = issueToLock(run.contextSnapshot);
        if (lockedIssueId !== hintedIssueId) return { kind: "retry" as const };
        return { kind: "value" as const, value: await operation(typedTx, run, publications, retainedScopeRows) };
      };

      const lockedFallback = async (typedTx: Db, publications: ActivityPublication[]) => {
        if (mode === "accounting") {
          await lockBudgetAdmissionControls(typedTx, input.companyId, hint!.projectId);
          await typedTx.select({ id: agents.id }).from(agents)
            .where(and(eq(agents.id, hint!.agentId), eq(agents.companyId, input.companyId))).for("share");
        }
        // The configuration fence owns the point at which coordinator and issue
        // locks may be taken. Only an unfenced read may pipeline issue and run.
        const lockCoordinator = () => lockRunBudgetRecoveryOwnerInTransaction(
          typedTx, input.companyId, input.runId, input.recoveryLeaseOwner,
        );
        if (configurationFence) {
          let issueLocked = false;
          await configurationFence(typedTx, hintedIssueId, async () => {
            if (issueLocked) throw new Error("run-dispatch: configuration fence acquired issue locks twice");
            await lockCoordinator();
            if (hintedIssueId) {
              await typedTx.select({ id: issues.id }).from(issues)
                .where(and(eq(issues.id, hintedIssueId), eq(issues.companyId, input.companyId))).for("update");
            }
            issueLocked = true;
          });
          if (!issueLocked) throw new Error("run-dispatch: configuration fence skipped issue validation/locks");
        } else {
          await lockCoordinator();
        }
        let run: HeartbeatRun | null;
        if (hintedIssueId && !configurationFence) {
          const [, runRows] = await Promise.all([
            typedTx
              .select({ id: issues.id })
              .from(issues)
              .where(and(eq(issues.id, hintedIssueId), eq(issues.companyId, input.companyId)))
              .for("update"),
            typedTx
              .select()
              .from(heartbeatRuns)
              .where(
                and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)),
              )
              .for("update"),
          ]);
          run = runRows[0] ?? null;
        } else {
          run = await typedTx
            .select()
            .from(heartbeatRuns)
            .where(
              and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)),
            )
            // Keep the run status stable through the semantic decision and any
            // resulting mutation and synchronous dispatch handoff. Never await
            // adapter-owned work while this transaction holds the row locks.
            .for("update")
            .then((rows) => rows[0] ?? null);
        }
        return finishLocked(typedTx, run, publications);
      };

      const isolationOptions = isolation === "read committed" ? { isolationLevel: "read committed" as const } : {};
      const result: { kind: "missing" | "retry" } | { kind: "value"; value: T } =
        mode === "accounting" && !input.recoveryLeaseOwner && !configurationFence
          ? await withPipelinedCompanyLockAccountingTransaction(
              db,
              input.companyId,
              async (typedTx) => {
                // Pipeline shared admission fences + agent/issue/run locks using lazy
                // Drizzle queries so lock acquisition order stays strictly:
                // companies -> projects -> agents -> issues -> heartbeat_runs.
                // Select the budget scope fields on these locked rows so Phase 1
                // admission reuses them without re-querying companies/projects/agents.
                const [companyRows, projectRows, agentRows] = await Promise.all([
                  typedTx.select({ id: companies.id, ...companyScopeFields }).from(companies)
                    .where(eq(companies.id, input.companyId)).for("share"),
                  hint!.projectId
                    ? typedTx.select({ id: projects.id, ...projectScopeFields }).from(projects)
                        .where(and(eq(projects.id, hint!.projectId), eq(projects.companyId, input.companyId))).for("share")
                    : Promise.resolve(null),
                  typedTx.select({ id: agents.id, lifecycleState: agents.lifecycleState, ...agentScopeFields }).from(agents)
                    .where(and(eq(agents.id, hint!.agentId), eq(agents.companyId, input.companyId))).for("share"),
                ]);
                const company = companyRows[0] ?? null;
                if (!company || company.id !== input.companyId) {
                  return { company: null, project: null, agent: null, run: null };
                }
                const [, runRows] = await Promise.all([
                  hintedIssueId
                    ? typedTx
                        .select({ id: issues.id })
                        .from(issues)
                        .where(and(eq(issues.id, hintedIssueId), eq(issues.companyId, input.companyId)))
                        .for("update")
                    : Promise.resolve(null),
                  typedTx
                    .select()
                    .from(heartbeatRuns)
                    .where(
                      and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)),
                    )
                    .for("update"),
                ]);
                return {
                  company,
                  project: projectRows?.[0] ?? null,
                  agent: agentRows[0] ?? null,
                  run: runRows[0] ?? null,
                };
              },
              async (typedTx, locks, publications) => {
                if (hint!.projectId && !locks.project) throw notFound("Budget project not found");
                const retainedScopeRows: RetainedBudgetScopeRows = {
                  company: locks.company,
                  ...(locks.agent ? { agent: locks.agent } : {}),
                  ...(locks.project ? { project: locks.project } : {}),
                };
                return finishLocked(typedTx, locks.run, publications, retainedScopeRows);
              },
              isolationOptions,
            )
          : mode === "accounting"
            ? await withOperationAccountingTransaction(db, input.companyId, lockedFallback, isolationOptions)
            : await db.transaction(tx => lockedFallback(tx as unknown as Db, []),
              isolation === "read committed" ? isolationOptions : undefined);

      if (result.kind === "missing") return onMissing();
      if (result.kind === "value") return result.value;
    }

    throw new Error(
      `run-dispatch: run ${input.runId} changed issue context repeatedly while acquiring locks`,
    );
  }

  /** Accounting phase under issue -> run locks. Gate decisions that combine
   * many facts (retry promotion, stale-run cancellation) keep one repeatable-
   * read snapshot. The final dispatch gate passes READ COMMITTED: run-log
   * appends and output progress update a running row while it waits, and a
   * snapshot taken before the run lock went stale on each one until every
   * retry was spent. Its mutable reads all follow the admission fences and the
   * issue/run locks, budget exposure is one statement, and its ownership phase
   * re-reads the staleness facts at READ COMMITTED under the same locks. */
  function withIssueThenRunLocks<T>(
    input: { runId: string; companyId: string; recoveryLeaseOwner?: string; enforceContinuationOwnership?: boolean },
    onMissing: () => T,
    operation: (
      tx: Db,
      run: HeartbeatRun,
      publications: ActivityPublication[],
      retainedScopeRows?: RetainedBudgetScopeRows,
    ) => Promise<T>,
    isolation: "snapshot" | "read committed" = "snapshot",
  ) {
    return withRunOwnershipLocks(input, onMissing, operation, "accounting", isolation);
  }

  async function loadGateFacts(
    input: LoadGateFactsInput,
    now: Date,
    tx?: unknown,
    publications?: ActivityPublication[],
  ): Promise<LoadGateFactsResult> {
    // Semantic adapter operations pass their transaction here so the fact
    // read and the state transition share one unit of work. This helper is
    // deliberately not exposed through the module's public API.
    const dbOrTx = (tx as Db | undefined) ?? db;
    const budgetsForRead = tx ? budgetServiceInTransaction(dbOrTx, publications) : budgets;
    const treeControlForRead = tx ? issueTreeControlService(dbOrTx) : treeControlSvc;
    const issuesSvcForRead = tx ? issueService(dbOrTx) : issuesSvc;

    const agent = await dbOrTx
      .select()
      .from(agents)
      .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!agent) {
      return { agentFound: false, issueId: readNonEmptyString(input.contextSnapshot.issueId) };
    }

    const retryReason =
      input.retryReasonOverride ??
      readNonEmptyString(input.contextSnapshot.retryReason) ??
      input.scheduledRetryReason ??
      null;
    const issueId = readNonEmptyString(input.contextSnapshot.issueId);
    const retryReasonKind = classifyRetryReasonKind(retryReason, input.contextSnapshot);

    // Facts fill in through the same rule order `decideScheduledRetryGate`
    // evaluates. A field still awaiting its own read keeps a value that
    // rule never blocks on, EXCEPT `issueFound`, which starts unresolved
    // and gets an explicit early check once the issue read lands — a
    // false default there would look exactly like "the issue is gone" the
    // moment `issueId` is set, before the read that would prove it. Once a
    // group of fields is real, this calls the gate on the facts gathered
    // so far, so a rule an earlier read already decided stops the run
    // before it pays for a later, unrelated read — a sweep of many due
    // retries must not query pause holds or dependencies for a retry a
    // budget block or a stale assignment already suppresses.
    const facts: ScheduledRetryFacts = {
      runId: input.runId,
      runAgentId: input.agentId,
      issueId,
      retryReasonKind,
      enforceIssueExecutionLock: retryReasonKind === "max_turn_continuation" || retryReasonKind === "ai_connection_wait",
      isNonAssigneeWorkspaceBusyRetry: isNonAssigneeWorkspaceBusyRetry(retryReason, input.contextSnapshot),
      budgetBlock: null,
      agentInvokable: true,
      agentInvokabilityDetails: {},
      agentInvokabilityInvalidOrgChain: false,
      heartbeatWakeOnDemandEnabled: true,
      issueFound: false,
      issueStatus: null,
      issueAssigneeAgentId: null,
      issueExecutionRunId: null,
      reviewParticipant: NO_REVIEW_PARTICIPANT,
      activePauseHold: null,
      dependenciesBlocked: null,
      dispositionRepair: null,
    };
    const isBlocked = () => !decideScheduledRetryGate(facts, now).allowed;

    const budgetBlock = await budgetsForRead.getInvocationBlock(input.companyId, input.agentId, {
      issueId,
      projectId: readNonEmptyString(input.contextSnapshot.projectId),
    });
    facts.budgetBlock = budgetBlock
      ? { reason: budgetBlock.reason, scopeType: budgetBlock.scopeType, scopeId: budgetBlock.scopeId }
      : null;
    if (facts.budgetBlock) return { agentFound: true, facts };

    const agentInvokability = await evaluateAgentInvokabilityFromDb(dbOrTx, agent);
    facts.agentInvokable = agentInvokability.invokable;
    facts.agentInvokabilityDetails = agentInvokability.invokable ? {} : agentInvokability.details;
    facts.agentInvokabilityInvalidOrgChain = agentInvokability.invokable
      ? false
      : agentInvokability.invalidOrgChain;
    if (!facts.agentInvokable) return { agentFound: true, facts };

    facts.heartbeatWakeOnDemandEnabled = isHeartbeatWakeOnDemandEnabled(agent);
    if (!facts.heartbeatWakeOnDemandEnabled) return { agentFound: true, facts };

    if (!issueId) return { agentFound: true, facts };

    const issueQuery = dbOrTx
      .select({
        id: issues.id,
        companyId: issues.companyId,
        projectId: issues.projectId,
        status: issues.status,
        assigneeAgentId: issues.assigneeAgentId,
        assigneeUserId: issues.assigneeUserId,
        responsibleUserId: issues.responsibleUserId,
        executionRunId: issues.executionRunId,
        checkoutRunId: issues.checkoutRunId,
        executionPolicy: issues.executionPolicy,
        executionState: issues.executionState,
        monitorNextCheckAt: issues.monitorNextCheckAt,
      })
      .from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId)));
    // Locking the row here, only when a caller opened a transaction for the
    // promote-or-cancel write, is what makes that write's decision hold: a
    // concurrent reassignment, pause, or status change blocks on this lock
    // instead of landing between this read and that write.
    const issue = await (tx ? issueQuery.for("update") : issueQuery).then(
      (rows) => rows[0] ?? null,
    );

    facts.issueFound = issue !== null;
    if (!facts.issueFound) return { agentFound: true, facts };

    facts.issueStatus = issue.status;
    facts.continuesNoWorkRunOnBlockedTask = retryReasonKind === "native_safe_replacement" && issue.status === "blocked"
      && await continuesNoWorkRunOnBlockedTask(dbOrTx as unknown as Db, { companyId: input.companyId, runId: input.runId });
    facts.issueAssigneeAgentId = issue.assigneeAgentId;
    facts.issueExecutionRunId = issue.executionRunId;
    facts.issueCheckoutRunId = issue.checkoutRunId;
    if (input.conversationContinuation || retryReason === "interrupted_preparation") {
      facts.pendingResponse = await connectionContinuationPendingResponse(dbOrTx as unknown as Db,
        issue, input.responsibleUserId, input.runId);
    } else if (input.contextSnapshot.workspaceWaitIssueId === issueId &&
      await hasPendingLinkedApproval(dbOrTx as unknown as Db, input.companyId, issueId)) {
      facts.pendingResponse = "approval";
    }
    facts.reviewParticipant = await readNativeReviewParticipantFacts(dbOrTx, {
      companyId: input.companyId, issueId, agentId: input.agentId,
      contextSnapshot: input.contextSnapshot,
    }) ?? buildReviewParticipantFacts({
      isInReview: issue.status === "in_review",
      executionState: parseIssueExecutionState(issue.executionState),
    });

    // The gate checks a disposition repair's own supersession before it
    // checks ownership or status, so this read must land before the next
    // isBlocked() call — checking isBlocked() first would report the wrong
    // suppression reason for a superseded repair.
    if (retryReasonKind === "disposition_repair") {
      const expectedFingerprint = readNonEmptyString(input.contextSnapshot.dispositionRepairFingerprint);
      const sourceState = await collectDispositionRepairSourceState(dbOrTx, {
        issue,
        excludeRunId: input.runId,
        excludeWakeupRequestId: input.wakeupRequestId,
      });
      let currentFingerprint = sourceState.fingerprint;
      let validSource = true;
      if (readNonEmptyString(parseObject(input.contextSnapshot.legacyDispositionEpisode).id)) {
        // Legacy repair reserves a slot in a persisted episode. Its fingerprint
        // identifies that episode, not the older parked-summary state snapshot.
        // Still recheck every active/wait/ownership gate before promotion.
        const episode = legacyDispositionEpisode({ id: input.runId, contextSnapshot: input.contextSnapshot });
        const sourceId = readNonEmptyString(input.contextSnapshot.dispositionRepairSourceRunId)
          ?? readNonEmptyString(input.contextSnapshot.retryOfRunId);
        const source = sourceId ? await dbOrTx.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, sourceId), eq(heartbeatRuns.companyId, input.companyId),
        )).limit(1).then(rows => rows[0]) : null;
        validSource = Boolean(source && source.status === "succeeded" && source.agentId === input.agentId
          && (source.contextSnapshot?.issueId ?? source.contextSnapshot?.taskId) === issueId
          && legacyDispositionEpisode(source).id === episode.id
          && episode.attempt >= 1 && episode.attempt <= episode.maxAttempts);
        currentFingerprint = legacyDispositionFingerprint(input.companyId, issueId, input.agentId, episode.id);
      }
      facts.dispositionRepair = {
        expectedFingerprintPresent: expectedFingerprint !== null,
        fingerprintMatches: validSource && currentFingerprint === expectedFingerprint,
        hasActiveExecutionPath: sourceState.hasActiveExecutionPath,
        hasDurableWaitingPath: sourceState.hasDurableWaitingPath,
        expectedFingerprint,
        currentFingerprint,
        durablePathReason: sourceState.durablePathReason,
      };
    }
    if (isBlocked()) return { agentFound: true, facts };

    const activePauseHold = await treeControlForRead.getActivePauseHoldGate(input.companyId, issueId);
    facts.activePauseHold = activePauseHold
      ? { holdId: activePauseHold.holdId, rootIssueId: activePauseHold.rootIssueId }
      : null;
    if (isBlocked()) return { agentFound: true, facts };

    const dependencyReadiness = await issuesSvcForRead.listDependencyReadiness(input.companyId, [issueId]);
    const readiness = dependencyReadiness.get(issueId);
    // A verified stall wake runs while its stalled dependency is unresolved,
    // including after a resource wait replaced it with a scheduled retry.
    const stallAdmitted = readiness && !readiness.isDependencyReady && input.contextSnapshot.blockerStall
      ? await verifyBlockerStallWake(db, { companyId: input.companyId, issueId, contextSnapshot: input.contextSnapshot,
          requestedByActorType: input.wakeupRequestId ? await db.select({ actor: agentWakeupRequests.requestedByActorType })
            .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
              eq(agentWakeupRequests.id, input.wakeupRequestId))).then(rows => rows[0]?.actor ?? null) : null })
      : false;
    const responseAdmitted = readiness && !readiness.isDependencyReady
      && input.contextSnapshot.dependencyBlockedInteraction === true
      && await isVerifiedDependencyInteractionResponse(dbOrTx, { companyId: input.companyId,
        issueId, agentId: input.agentId, context: input.contextSnapshot });
    const preparationWait = input.contextSnapshot.preparationWait;
    const preparationWaitAdmitted = Boolean(readiness && !readiness.isDependencyReady
      && input.contextSnapshot.dependencyBlockedInteraction === true
      && preparationWait && typeof preparationWait === "object" && !Array.isArray(preparationWait)
      && typeof (preparationWait as Record<string, unknown>).kind === "string");
    // A person's comment that admission ran in the reply-only scope keeps that scope and its wake
    // reason through its workspace-busy retry (heartbeat/retries.ts finalizeWorkspaceBusyDeferral).
    const commentRetryAdmitted = Boolean(readiness && !readiness.isDependencyReady
      && retryReason === WORKSPACE_BUSY_RETRY_REASON && input.contextSnapshot.dependencyBlockedInteraction === true
      && allowsIssueInteractionWake(input.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS));
    const monitorAdmitted = readiness && !readiness.isDependencyReady
      ? await verifyIssueMonitorWake(dbOrTx, {
          companyId: input.companyId,
          issueId,
          agentId: input.agentId,
          contextSnapshot: input.contextSnapshot,
          wakeupRequestId: input.wakeupRequestId,
        })
      : false;
    facts.dependenciesBlocked =
      readiness && !readiness.isDependencyReady && !stallAdmitted && !responseAdmitted && !preparationWaitAdmitted
        && !commentRetryAdmitted && !monitorAdmitted && !facts.continuesNoWorkRunOnBlockedTask
        ? {
            unresolvedBlockerIssueIds: readiness.unresolvedBlockerIssueIds,
            unresolvedBlockerCount: readiness.unresolvedBlockerCount,
          }
        : null;

    return { agentFound: true, facts };
  }

  async function evaluateScheduledRetryGate(input: EvaluateScheduledRetryGateInput) {
    const run = await db
      .select()
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!run) {
      throw new RunDispatchApplicationError(
        "run_not_found",
        `run-dispatch: run ${input.runId} was not found while evaluating retry eligibility`,
      );
    }
    const factsResult = await loadGateFacts(
      {
        runId: run.id,
        companyId: run.companyId,
        agentId: run.agentId,
        conversationContinuation: run.runtimeMode === "legacy" && hasConversationContinuationPolicy(run.resultJson),
        responsibleUserId: run.responsibleUserId,
        contextSnapshot: parseObject(run.contextSnapshot),
        scheduledRetryReason: run.scheduledRetryReason,
        retryReasonOverride: input.retryReasonOverride,
        wakeupRequestId: run.wakeupRequestId,
      },
      input.now,
    );
    if (!factsResult.agentFound) {
      return {
        allowed: false as const,
        reason: "Scheduled retry suppressed because the agent no longer exists",
        errorCode: "agent_not_invokable" as const,
        issueId: factsResult.issueId,
        details: { agentId: run.agentId },
      };
    }
    return decideScheduledRetryGate(factsResult.facts, input.now);
  }

  async function nextScheduledRetryAt(input: { cutoff: Date | null }): Promise<number | null> {
    const [row] = await db.select({ at: heartbeatRuns.scheduledRetryAt }).from(heartbeatRuns)
      .where(and(
        sql`${heartbeatRuns.status} = 'scheduled_retry'`,
        sql`jsonb_typeof(${heartbeatRuns.resultJson}->'startupCancellation') is distinct from 'object'`,
        input.cutoff ? gte(heartbeatRuns.createdAt, input.cutoff) : undefined))
      .orderBy(asc(heartbeatRuns.scheduledRetryAt)).limit(1);
    return row?.at?.getTime() ?? null;
  }

  async function listDueRetries(input: ListDueRetriesInput): Promise<DueRetryRun[]> {
    const rows = await db
      .select({
        id: heartbeatRuns.id,
        companyId: heartbeatRuns.companyId,
      })
      .from(heartbeatRuns)
      .where(
        and(
          sql`${heartbeatRuns.status} = 'scheduled_retry'`,
          sql`jsonb_typeof(${heartbeatRuns.resultJson}->'startupCancellation') is distinct from 'object'`,
          lte(heartbeatRuns.scheduledRetryAt, input.now),
          input.cutoff ? gte(heartbeatRuns.createdAt, input.cutoff) : undefined,
        ),
      )
      .orderBy(
        asc(heartbeatRuns.scheduledRetryAt),
        asc(heartbeatRuns.createdAt),
        asc(heartbeatRuns.id),
      )
      .limit(input.limit);

    return rows.map((row) => ({
      runId: row.id,
      companyId: row.companyId,
    }));
  }

  async function loadStalenessFacts(
    input: LoadStalenessFactsInput,
    _now: Date,
    tx?: unknown,
    prefetchedIssue?: StalenessIssueRow | null,
  ): Promise<QueuedRunFacts> {
    const dbOrTx = (tx as Db | undefined) ?? db;
    const issueId = input.issueId;
    const context = input.contextSnapshot;

    const issue =
      prefetchedIssue !== undefined
        ? prefetchedIssue
        : await (() => {
            const issueQuery = dbOrTx
              .select(stalenessIssueFields)
              .from(issues)
              .where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId)));
            return tx ? issueQuery.for("update") : issueQuery;
          })().then((rows) => rows[0] ?? null);

    const decisionChanged = input.saved && (!issue || !await savedReceiptCurrent(dbOrTx, issue, input.agentId,
      input.saved, input.runId, input.requireExecution));
    const wakeCommentId = deriveCommentId(context);
    // A run that a manual Pause kept is closed by its own check at the claim (heartbeat/queue.ts).
    const wakeCommentBeforeCancel = issue?.status === "cancelled" && issue.cancelledAt !== null &&
      wakeCommentId !== null && isUuidLike(wakeCommentId) && (await dbOrTx.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, input.companyId), eq(issueComments.id, wakeCommentId),
        lt(issueComments.createdAt, issue.cancelledAt), sql`not exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${input.runId}
          and ${heartbeatRuns.resultJson}->'manualPauseKept' = 'true'::jsonb)`))).length > 0;
    const isInteractionWake = !isRefusalRelayContext(context) && allowsIssueInteractionWake(
      context,
      ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS,
    );
    const resumeIntent = context.resumeIntent === true || context.followUpRequested === true;
    const wakeReason = readNonEmptyString(context.wakeReason);
    const retryReason =
      readNonEmptyString(context.retryReason) ?? input.scheduledRetryReason ?? null;
    const interactionResolvedAt = readNonEmptyString(context.interactionResolvedAt);
    const hasResolvedInteractionEvidence =
      interactionResolvedAt !== null && !Number.isNaN(Date.parse(interactionResolvedAt));
    const isResolvedInteractionContinuation = isResolvedInteractionContinuationWakeContext(context);

    const continuationParkApplies = Boolean(
      issue &&
        issue.status === "in_progress" &&
        !wakeCommentId &&
        !hasResolvedInteractionEvidence &&
        (wakeReason === "issue_continuation_needed" || retryReason === "issue_continuation_needed"),
    );
    let continuationSummaryBody: string | null = null;
    let continuationParksExecutor = false;
    if (continuationParkApplies) {
      const queuedWake = parseObject(context.paperclipWake);
      const queuedContinuationSummary =
        readNonEmptyString(parseObject(context.paperclipContinuationSummary).body) ??
        readNonEmptyString(parseObject(queuedWake.continuationSummary).body);
      const currentContinuationSummary = queuedContinuationSummary
        ? null
        : await getIssueContinuationSummaryDocument(dbOrTx, issueId);
      continuationSummaryBody = queuedContinuationSummary ?? currentContinuationSummary?.body ?? null;
      continuationParksExecutor = continuationSummaryParksExecutor(continuationSummaryBody);
    }

    const recoveryActionId = readNonEmptyString(context.recoveryActionId);
    const isAuthorizedSourceScopedRecovery =
      issue && wakeReason === "source_scoped_recovery_action" && recoveryActionId
        ? await dbOrTx
            .select({ id: issueRecoveryActions.id })
            .from(issueRecoveryActions)
            .where(
              and(
                eq(issueRecoveryActions.id, recoveryActionId),
                eq(issueRecoveryActions.companyId, input.companyId),
                eq(issueRecoveryActions.sourceIssueId, issue.id),
                eq(issueRecoveryActions.ownerAgentId, input.agentId),
                inArray(issueRecoveryActions.status, ["active", "escalated"]),
              ),
            )
            .limit(1)
            .then((rows) => Boolean(rows[0]))
        : false;

    const retryReasonKind = classifyRetryReasonKind(retryReason, context);
    // A card wake for an agent that is not the assignee: name the card when it
    // is still pending and addressed to this agent, so the gate can say why.
    // Read in the caller's transaction, under the issue lock when it holds one.
    const cardId = readNonEmptyString(context.interactionId);
    const pendingAddressedCardId = issue && issue.assigneeAgentId !== input.agentId &&
      wakeReason === PENDING_INTERACTION_WAKE_REASON && cardId && isUuidLike(cardId) &&
      await dbOrTx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
        .where(pendingCardAddressedTo({ companyId: input.companyId, issueId, interactionId: cardId, agentId: input.agentId }))
        .limit(1).then((rows) => rows.length > 0)
      ? cardId : null;
    // Dependency edges can change after scheduled promotion without changing
    // the displayed status. Read them again under the queued/final issue lock.
    const replacementReadiness = issue && retryReasonKind === "native_safe_replacement"
      ? (await issueService(dbOrTx).listDependencyReadiness(input.companyId, [issueId])).get(issueId)
      : null;
    const readiness = replacementReadiness && !replacementReadiness.isDependencyReady && (
      (context.blockerStall && await verifyBlockerStallWake(dbOrTx as unknown as Db, { companyId: input.companyId, issueId,
        contextSnapshot: context, requestedByActorType: null })) ||
      await verifyIssueMonitorWake(dbOrTx, { companyId: input.companyId, issueId, agentId: input.agentId, contextSnapshot: context })
    )
      ? null : replacementReadiness;
    const continuesNoWorkRun = retryReasonKind === "native_safe_replacement" && issue?.status === "blocked"
      && await continuesNoWorkRunOnBlockedTask(dbOrTx as unknown as Db, { companyId: input.companyId, runId: input.runId });
    const [completedOnboardingHandoffWake, nativeReviewParticipant] = await Promise.all([
      isCompletedOnboardingHandoffWake(dbOrTx, {
        companyId: input.companyId, issueId, agentId: input.agentId,
        reason: wakeReason, contextSnapshot: context,
      }),
      issue
        ? readNativeReviewParticipantFacts(dbOrTx, {
            companyId: input.companyId, issueId, agentId: input.agentId,
            contextSnapshot: context,
          })
        : Promise.resolve(null),
    ]);
    return {
      runId: input.runId,
      runAgentId: input.agentId,
      issueId,
      retryReasonKind,
      continuesNoWorkRunOnBlockedTask: continuesNoWorkRun,
      dependenciesBlocked: readiness && !readiness.isDependencyReady && !continuesNoWorkRun ? {
        unresolvedBlockerIssueIds: readiness.unresolvedBlockerIssueIds,
        unresolvedBlockerCount: readiness.unresolvedBlockerCount,
      } : null,
      pendingResponse: issue && (input.conversationContinuation || retryReason === "interrupted_preparation" || context.connectionIntentResolution === "existing_connection")
        ? await connectionContinuationPendingResponse(dbOrTx as unknown as Db, issue, input.responsibleUserId, input.runId)
        : issue && context.workspaceWaitIssueId === issueId && await hasPendingLinkedApproval(dbOrTx as unknown as Db, input.companyId, issueId)
          ? "approval" : null,
      issueFound: issue !== null,
      personBlockedSince: Boolean(issue && input.waitingRun && await personBlockedWaitingRun(dbOrTx, issue, input.waitingRun)),
      continuationDecisionChanged: Boolean(decisionChanged || (issue && automaticCrashResume(context)
        && !crashDecisionCurrent(issue, await currentCrashReceipt(dbOrTx as unknown as Db, input.companyId, context), input.runId))),
      issueStatus: issue?.status ?? null,
      issueAssigneeAgentId: issue?.assigneeAgentId ?? null,
      issueExecutionRunId: issue?.executionRunId ?? null,
      issueCheckoutRunId: issue?.checkoutRunId ?? null,
      requiresRemovalCheckout: input.requiresRemovalCheckout,
      isResolvedInteractionContinuation,
      isDependencyBlockedInteractionResponse: Boolean(isResolvedInteractionContinuation && issue?.status === "blocked"
        && context.dependencyBlockedInteraction === true
        && await isVerifiedDependencyInteractionResponse(dbOrTx, { companyId: input.companyId, issueId,
          agentId: input.agentId, context })),
      isAgentBlockingQuestionAnswer: Boolean(isResolvedInteractionContinuation && issue?.status === "blocked"
        && await agentBlockingQuestionState(dbOrTx, { companyId: input.companyId, issueId,
          agentId: input.agentId, context })),
      // Fork: only the verified answer whose own settlement moved the task
      // to todo. A later decision, version change, or Stop still vetoes it.
      liftedForAnswer: isResolvedInteractionContinuation && !decisionChanged && input.saved?.kind === "answer"
        && input.saved.status === "todo" && input.saved.liftedForAnswer === true,
      startsLikeMessageFrom: isResolvedInteractionContinuation && issue
        ? (await startsLikeMessage(dbOrTx, { companyId: input.companyId, issueId, context }))?.status : null,
      isUnstartedTaskQuestionAnswer: Boolean(isResolvedInteractionContinuation && issue?.status === "todo" &&
        await isUnstartedTaskQuestionAnswer(dbOrTx, { companyId: input.companyId, issueId, interactionId: context.interactionId })),
      isConnectionContinuation: (isResolvedInteractionContinuation && context.interactionKind === "connection_intent")
        || context.source === "connection_tools.refreshed",
      isInteractionWake,
      isAuthorizedSourceScopedRecovery,
      isNonAssigneeWorkspaceBusyRetry: isNonAssigneeWorkspaceBusyRetry(retryReason, context),
      pendingAddressedCardId,
      resumeIntent,
      wakeCommentIdPresent: Boolean(wakeCommentId),
      wakeCommentBeforeCancel,
      isCompletedOnboardingHandoffWake: completedOnboardingHandoffWake,
      continuationParkApplies,
      continuationParksExecutor,
      continuationSummaryBody,
      wakeReason,
      retryReason,
      reviewParticipant: issue
        ? nativeReviewParticipant ?? buildReviewParticipantFacts({
            isInReview: issue.status === "in_review",
            executionState: issue.status === "in_review" ? parseIssueExecutionState(issue.executionState) : null,
          })
        : NO_REVIEW_PARTICIPANT,
    };
  }

  async function promoteDueRetryInTx(
    tx: Db,
    input: PromoteOrCancelDueRetryInput,
    issueId: string | null,
  ): Promise<
    | { applied: true; run: HeartbeatRun; postCommitEffects: PostCommitEffect[] }
    | { applied: false }
  > {
    await notifyExecutionRunWork(tx, { companyId: input.companyId, runId: input.runId });
    await notifyInstructionCollection(tx, { companyId: input.companyId, runId: input.runId });
    await notifyCancelledWorkspacePreservation(tx, { companyId: input.companyId, runId: input.runId });
    await notifyScheduledRetryCancellation(tx, { companyId: input.companyId, runId: input.runId });
    await notifyChatRunMilestones(tx, { companyId: input.companyId, issueId: issueId ?? undefined, runId: input.runId });
    const [row] = await tx
      .update(heartbeatRuns)
      .set({
        status: "queued",
        updatedAt: input.now,
        resultJson: sql`case when ${heartbeatRuns.resultJson}->'executionWait'->>'cause' = 'execution_owner_active'
          then ${heartbeatRuns.resultJson} - 'executionWait' else ${heartbeatRuns.resultJson} end`,
      })
      .where(
        and(
          eq(heartbeatRuns.id, input.runId),
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.status, "scheduled_retry"),
          // General/manual retry cannot bypass supersession-owned teardown.
          sql`coalesce(${heartbeatRuns.resultJson}#>>'{configurationSupersession,state}', '') <> 'cleanup_pending'`,
          lte(heartbeatRuns.scheduledRetryAt, input.now),
        ),
      )
      .returning();
    if (!row) return { applied: false };

    await appendHeartbeatRunEvent(tx as unknown as Db, {
      companyId: row.companyId,
      runId: row.id,
      agentId: row.agentId,
      eventType: "lifecycle",
      stream: "system",
      level: "info",
      message: "Scheduled retry became due and was promoted to the queued run pool",
      payload: {
        scheduledRetryAttempt: row.scheduledRetryAttempt,
        scheduledRetryAt: row.scheduledRetryAt ? new Date(row.scheduledRetryAt).toISOString() : null,
        scheduledRetryReason: row.scheduledRetryReason,
      },
    });

    return { applied: true as const, run: row, postCommitEffects: [queuedEffect(row)] };
  }

  // Both retry promotion and dispatch may discover the same new wait. Only
  // a verified system receipt can restore it on the locked task.
  async function settleRefusedRemoval(tx: Db, run: HeartbeatRun, issueId: string, phase: "pending" | "dispatch") {
    const removal = await removalForRun(tx, run);
    if (!removal) return;
    const ready = await settleRemovalReadiness(tx, removal, issueId, phase);
    if (typeof ready !== "boolean") return ready;
  }

  async function cancelSuppressedRetryInTx(
    tx: Db,
    input: CancelSuppressedRetryInput,
  ): Promise<CancelSuppressedRetryResult> {
    // A retry a pause refused is owed one re-dispatch when that pause is released.
    const pauseHoldId = input.errorCode === ISSUE_PAUSED_ERROR_CODE ? readNonEmptyString(input.details.holdId) : null;
    if (pauseHoldId) {
      // Hold the pause against a concurrent release until this refusal commits,
      // so release either sees the refused retry or the retry sees no pause.
      // Under a released pause the retry stays parked for the next promotion.
      const [active] = await tx.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(and(
        eq(issueTreeHolds.companyId, input.companyId), eq(issueTreeHolds.id, pauseHoldId),
        eq(issueTreeHolds.status, "active"))).for("share");
      if (!active) return { applied: false };
    }
    await notifyExecutionRunWork(tx, { companyId: input.companyId, runId: input.runId });
    await notifyInstructionCollection(tx, { companyId: input.companyId, runId: input.runId });
    await notifyExternalAgentSettlement(tx, { companyId: input.companyId, runId: input.runId });
    await notifyCancelledWorkspacePreservation(tx, { companyId: input.companyId, runId: input.runId });
    await notifyScheduledRetryCancellation(tx, { companyId: input.companyId, runId: input.runId });
    await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.issueId ?? undefined });
    await notifyChatRunMilestones(tx, { companyId: input.companyId, issueId: input.issueId ?? undefined, runId: input.runId });
    const pauseSuppression = pauseHoldId ? pauseSuppressionResult({
      holdId: pauseHoldId, rootIssueId: readNonEmptyString(input.details.rootIssueId),
    }) : null;
    const [row] = await tx
      .update(heartbeatRuns)
      .set({
        status: "cancelled",
        // Gate refusals bypass the normal run lifecycle. Give the status
        // worker notified above a durable cancellation to publish on commit.
        executionStatusDeliveryId: randomUUID(),
        finishedAt: input.now,
        error: input.removalWait ? null : input.reason,
        errorCode: input.errorCode,
        ...(input.removalWait ? {
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
            stopReason: input.errorCode, timeoutSource: "stale_queued_run_gate", timeoutFired: false,
            cancellation: requestedRunCancellation(null, input.reason),
          })}::jsonb`,
        } : {}),
        ...(pauseSuppression ? {
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(pauseSuppression)}::jsonb`,
        } : {}),
        updatedAt: input.now,
      })
      .where(
        and(
          eq(heartbeatRuns.id, input.runId),
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.status, "scheduled_retry"),
          lte(heartbeatRuns.scheduledRetryAt, input.now),
        ),
      )
      .returning();
    if (!row) return { applied: false };

    if (row.wakeupRequestId) {
      await tx
        .update(agentWakeupRequests)
        .set({ status: "cancelled", finishedAt: input.now, error: input.reason, updatedAt: input.now })
        .where(
          and(
            eq(agentWakeupRequests.id, row.wakeupRequestId),
            eq(agentWakeupRequests.companyId, row.companyId),
          ),
        );
    }

    if (input.issueId) {
      await tx
        .update(issues)
        .set({
          executionRunId: null,
          executionAgentNameKey: null,
          executionLockedAt: null,
          updatedAt: input.now,
        })
        .where(
          and(
            eq(issues.companyId, row.companyId),
            eq(issues.id, input.issueId),
            eq(issues.executionRunId, row.id),
          ),
        );
    }

    await appendHeartbeatRunEvent(tx as unknown as Db, {
      companyId: row.companyId,
      runId: row.id,
      agentId: row.agentId,
      eventType: "lifecycle",
      stream: "system",
      level: "warn",
      message: input.reason,
      payload: {
        ...input.details,
        scheduledRetryAttempt: row.scheduledRetryAttempt,
        scheduledRetryAt: row.scheduledRetryAt ? new Date(row.scheduledRetryAt).toISOString() : null,
        scheduledRetryReason: row.scheduledRetryReason,
      },
    });

    return { applied: true, run: row };
  }

  async function promoteOrCancelDueRetry(
    input: PromoteOrCancelDueRetryInput,
  ): Promise<PromoteScheduledRetryOutcome> {
    const now = input.now;

    const promoteLockedRun = async (tx: Db, run: HeartbeatRun, publications: ActivityPublication[]) => {
      if (
        run.status !== "scheduled_retry" ||
        // The locked row is also the cancellation claim. If Stop won first,
        // leave settlement to that owner rather than promote its parked run.
        run.resultJson?.startupCancellation ||
        !run.scheduledRetryAt ||
        new Date(run.scheduledRetryAt).getTime() > now.getTime()
      ) {
        return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }
      const factsResult = await loadGateFacts(
        {
          runId: run.id,
          companyId: run.companyId,
          agentId: run.agentId,
          conversationContinuation: run.runtimeMode === "legacy" && hasConversationContinuationPolicy(run.resultJson),
          responsibleUserId: run.responsibleUserId,
          contextSnapshot: parseObject(run.contextSnapshot),
          scheduledRetryReason: run.scheduledRetryReason,
          retryReasonOverride: run.scheduledRetryReason,
          wakeupRequestId: run.wakeupRequestId,
        },
        now,
        tx,
        publications,
      );

      if (!factsResult.agentFound) {
        const cancelled = await cancelSuppressedRetryInTx(tx as unknown as Db, {
          runId: input.runId,
          companyId: input.companyId,
          now,
          reason: "Scheduled retry suppressed because the agent no longer exists",
          errorCode: "agent_not_invokable",
          issueId: factsResult.issueId,
          details: { agentId: run.agentId },
        });
        return cancelled.applied
          ? {
              outcome: {
                outcome: "gate_suppressed" as const,
                reason: "Scheduled retry suppressed because the agent no longer exists",
                errorCode: "agent_not_invokable" as const,
              },
              telemetryRun: cancelled.run,
            }
          : { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }

      let gate = decideScheduledRetryGate(factsResult.facts, now);
      // Fork: a newer start in this chat has taken this one's message along (interruptedCommentsForFollowup). It is settled when that one ended well, or
      // when a Stop gave the message back to the person. While that one can still have its turn, this one waits. Otherwise nobody else would answer it.
      const newer = gate.allowed && run.issueId && run.retryOfRunId && run.contextSnapshot?.wakeCommentId ? await tx.select({ status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt,
        returned: sql<boolean>`coalesce(${heartbeatRuns.resultJson}#>'{personStop,returned}' ? ${String(run.contextSnapshot.wakeCommentId)}, false)` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
        eq(heartbeatRuns.issueId, run.issueId), sql`${heartbeatRuns.id} <> ${run.id} and ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds' ? ${String(run.contextSnapshot.wakeCommentId)}
          and ${heartbeatRuns.createdAt} > (select fell.created_at from ${heartbeatRuns} fell join ${issues} chat on chat.id = fell.issue_id and chat.conversation_agent_id is not null where fell.id = ${run.retryOfRunId})`)) : [];
      const settled = newer.some(start => start.status === "succeeded" || start.returned);
      // Of two planned starts only the older one waits, so they never wait for each other.
      if (!settled && newer.some(start => ["queued", "running"].includes(start.status) || start.status === "scheduled_retry" && start.createdAt > run.createdAt)) {
        const scheduledRetryAt = new Date(now.getTime() + 30_000);
        await notifyScheduledRetryCancellation(tx, { companyId: run.companyId, runId: run.id });
        await tx.update(heartbeatRuns).set({ scheduledRetryAt, updatedAt: now, contextSnapshot: runContextWithRedactionHistory({ ...parseObject(run.contextSnapshot), scheduledRetryAt: scheduledRetryAt.toISOString() }) })
          .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
        return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }
      if (settled)
        gate = { allowed: false, issueId: factsResult.facts.issueId, errorCode: "issue_execution_lock_changed", reason: "A newer message has started this chat again, with this one", details: {} };
      if (beforeCapTurn(run)) {
        // Fork: the stopped run can still hold the task. capStart tells its lock from another run's.
        const result = await capStart(tx, run, gate.allowed || gate.errorCode === "issue_execution_lock_changed" ? "check" : "refusal", publications);
        // Fork: the stopped run's clean-up isn't done. The same attempt waits for it.
        if (result === "cleanup" && await deferRetryForCleanupInTx(tx, run, run.issueId!, now, capCleanup(run))) {
          return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
        }
        if (result === "restored" || result === "handed_over" || (gate.allowed && result === "superseded")) {
          gate = { allowed: false, issueId: factsResult.facts.issueId, errorCode: CAP_START_REFUSED,
            reason: CAP_START_MESSAGE, details: {} };
        }
      }

      // Preserve legacy transient retry behavior for runs that only carry a
      // loose task context rather than a persisted issue row: a missing
      // issue suppresses a max-turn continuation, but every other retry
      // reason proceeds to promotion anyway.
      const isLegacyMissingIssueException =
        !hasConversationContinuationPolicy(run.resultJson) &&
        !gate.allowed &&
        gate.errorCode === "issue_not_found" &&
        factsResult.facts.retryReasonKind !== "max_turn_continuation" &&
        factsResult.facts.retryReasonKind !== "native_safe_replacement";

      if (!gate.allowed && !isLegacyMissingIssueException) {
        // A pending response can close the gate before dependency evaluation.
        const removalWait = gate.issueId && (gate.errorCode === "issue_dependencies_blocked" || gate.errorCode === "issue_waiting_for_response")
          ? await settleRefusedRemoval(tx, run, gate.issueId, "pending") : undefined;
        const errorCode = removalWait ? "issue_dependencies_blocked" : gate.errorCode;
        const reason = removalWait ? `Waiting for ${removalWait.waitFor} before starting work` : gate.reason;
        const cancelled = await cancelSuppressedRetryInTx(tx as unknown as Db, {
          removalWait,
          runId: input.runId,
          companyId: input.companyId,
          now,
          reason,
          errorCode,
          issueId: gate.issueId,
          details: gate.details,
        });
        return cancelled.applied
          ? {
              outcome: {
                outcome: "gate_suppressed" as const,
                reason,
                errorCode,
              },
              telemetryRun: cancelled.run,
            }
          : { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }

      const issueId = factsResult.facts.issueId;
      if (issueId && (await deferRetryForCleanupInTx(tx, run, issueId, now))) {
        return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }
      if (await parkWorkspaceBusyRetryInTx(tx, run, now)) {
        return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }
      if (await parkEnvironmentProviderWaitInTx(tx, run, now)) {
        return { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
      }

      const promoted = await promoteDueRetryInTx(tx as unknown as Db, {
        runId: input.runId,
        companyId: input.companyId,
        now,
      }, issueId);
      return promoted.applied
        ? {
            outcome: {
              outcome: "promoted" as const,
              postCommitEffects: promoted.postCommitEffects,
            },
            telemetryRun: null,
          }
        : { outcome: { outcome: "not_promoted" as const }, telemetryRun: null };
    };
    const transactionResult = await withIssueThenRunLocks(
      input,
      () => ({ outcome: { outcome: "not_promoted" as const }, telemetryRun: null }),
      promoteLockedRun,
    );

    // Telemetry is best-effort background work; fire it only after the
    // transaction above has committed, so a suppressed retry is never
    // published before its cancellation is durable, and never published at
    // all if the transaction rolled back.
    if (transactionResult.telemetryRun) {
      void emitAgentTaskRun(db, transactionResult.telemetryRun);
    }

    return transactionResult.outcome;
  }

  /**
   * A system retry of an unstarted user turn (a workspace wait or an
   * admission retry) still carries that user's message, but its own receipt
   * is system-owned. Find the originating user receipt through a bounded chain
   * of retries that never reached the provider, so the message can be saved
   * under the user's authority instead of being dropped with the retry.
   */
  async function unstartedUserTurnOrigin(tx: Db, run: HeartbeatRun, issueId: string) {
    let current = run;
    // Comments can coalesce into any retry in the chain while it waits.
    const chainRunIds: string[] = [], chainWakeIds: string[] = [];
    for (let hop = 0; hop < 8 && current.retryOfRunId; hop++) {
      const [parent] = await tx.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
        eq(heartbeatRuns.id, current.retryOfRunId), eq(heartbeatRuns.status, "cancelled"),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      )).for("update");
      if (!parent?.wakeupRequestId) return null;
      if (!await isUnstartedAttempt(tx, parent)) return null;
      const [wake] = await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
        eq(agentWakeupRequests.id, parent.wakeupRequestId), eq(agentWakeupRequests.runId, parent.id),
      )).for("update");
      if (!wake) return null;
      chainRunIds.push(parent.id); chainWakeIds.push(wake.id);
      if (wake.requestedByActorType === "user")
        return ["cancelled", "skipped"].includes(wake.status) ? { run: parent, wake, chainRunIds, chainWakeIds } : null;
      current = parent;
    }
    return null;
  }

  async function deferUnstartedUserComment(tx: Db, run: HeartbeatRun, issueId: string, now: Date) {
    if (!run.wakeupRequestId || !await isPreDispatchExecutionWaitVerified(tx, run)) return null;
    const wait = parseObject(run.resultJson?.executionWait);
    const recoveryActionId = typeof wait.recoveryActionId === "string" ? wait.recoveryActionId : null;
    const [preservation] = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.id, textAsUuid(sql`${recoveryActionId}::text`)),
    )).for("update");
    const sourceRunId = typeof preservation?.evidence.runId === "string" ? preservation.evidence.runId : null;
    const [source] = preservation ? await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"), inArray(heartbeatRuns.status, ["cancelled", "failed"]),
      eq(heartbeatRuns.id, textAsUuid(sql`${sourceRunId}::text`)),
    )) : [];
    // A user-stopped run can settle as failed when its unreachable runner's
    // transport fails closed. Only that recorded Stop makes a failed source eligible.
    if (!preservation || !source || (source.status === "failed" && !recordedUserStop(source))) return null;
    const baseline = readNativeWorkspaceSyncReference(source.runnerProfileJson?.nativeWorkspaceSync);
    // Copyback from a native baseline replays the saved turn. Without one, only
    // a message sent after the Stop is saved; admission still applies all gates.
    const copybackReplay = hasRequiredWorkspaceRecovery(source.resultJson) && !!baseline && baseline.state !== "finalized" &&
      preservation.fingerprint === `native-workspace:${source.id}`;
    const runContext = parseObject(run.contextSnapshot), commentId = deriveCommentId(runContext);
    const commentIds = queuedCommentIdsFromRunContext(runContext);
    if (!commentId || !commentIds.includes(commentId)) return null;
    const [ownWake] = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
      inArray(agentWakeupRequests.status, ["queued", "claimed"]),
    )).for("update");
    if (!ownWake) return null;
    const origin = ownWake.requestedByActorType === "system" ? await unstartedUserTurnOrigin(tx, run, issueId) : null;
    if (ownWake.requestedByActorType !== "user" && !origin) return null;
    const wake = origin?.wake ?? ownWake;
    const receiptRunId = origin?.run.id ?? run.id;
    const runIds = [run.id, ...(origin?.chainRunIds ?? [])];
    // A retry's context names the retry reason. Save the user's original wake
    // context together with every message the retry carried.
    const context = origin ? withQueuedCommentIdsInRunContext(parseObject(origin.run.contextSnapshot), commentIds) : runContext;
    if (!isUserCommentContinuationReason(readNonEmptyString(context.wakeReason))) return null;
    const payload = parseObject(wake.payload);
    const originalCommentId = readNonEmptyString(payload.commentId);
    if (!wake.requestedByActorId || payload.issueId !== issueId ||
        !originalCommentId || !commentIds.includes(originalCommentId)) return null;
    const comments = await tx.select().from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId),
      inArray(issueComments.id, commentIds), eq(issueComments.authorType, "user"),
      sql`${issueComments.deletedAt} is null`, sql`${issueComments.createdByRunId} is null`,
    ));
    if (comments.length !== commentIds.length || comments.some(comment =>
      !comment.body.trim() || !comment.authorUserId) ||
      comments.find(comment => comment.id === originalCommentId)?.authorUserId !== wake.requestedByActorId) return null;
    const latest = comments.find(comment => comment.id === commentId);
    const stoppedAt = userStopBoundaryAt(source);
    // Fork: somebody else's message from before the Stop starts when the stopped run ends (otherAuthorsAtStop, wake-queue). The hold for that
    // run's files can come right after. The Stop took nothing of it back, so it is saved whenever it was written.
    const ofAnotherPerson = payload.promotedAfterPersonStopRunId === source.id;
    if (!copybackReplay && !ofAnotherPerson && (!stoppedAt || !latest || latest.createdAt <= stoppedAt)) return null;
    const sourceIds = runContext.queuedCommentSourceWakeIds;
    if (sourceIds !== undefined && (!Array.isArray(sourceIds) || sourceIds.some(id => typeof id !== "string" || !isUuidLike(id)))) return null;
    const sourceWakeIds = Array.isArray(sourceIds) ? [...new Set(sourceIds as string[])] : [];
    const adopted = sourceWakeIds.length ? await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      inArray(agentWakeupRequests.runId, runIds), eq(agentWakeupRequests.status, "coalesced"),
      inArray(agentWakeupRequests.id, sourceWakeIds),
      sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`,
    )).for("update") : [];
    if (adopted.length !== sourceWakeIds.length) return null;
    const mergeTargets = [...new Set([wake.id, ownWake.id, ...(origin?.chainWakeIds ?? []), ...adopted.map(receipt => receipt.id)])];
    const coalesced = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`,
      or(and(inArray(agentWakeupRequests.runId, runIds), eq(agentWakeupRequests.reason, "issue_execution_same_name")),
        and(or(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.runId, runIds)),
          inArray(sql<string>`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId'`, mergeTargets))),
    )).for("update");
    const authors = new Map(comments.map(comment => [comment.id, comment.authorUserId]));
    const recordedCommentIds = new Set([wake, ...adopted, ...coalesced].flatMap(receipt => {
      const recordedPayload = parseObject(receipt.payload), actorId = readNonEmptyString(receipt.requestedByActorId);
      const recordedCommentId = readNonEmptyString(recordedPayload.commentId);
      return receipt.requestedByActorType === "user" && recordedPayload.issueId === issueId && actorId &&
        recordedCommentId && authors.get(recordedCommentId) === actorId ? [recordedCommentId] : [];
    }));
    if (commentIds.some(id => !recordedCommentIds.has(id))) return null;
    await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: wake.id });
    const [deferred] = await tx.update(agentWakeupRequests).set({
      status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null,
      payload: withQueuedCommentIdsInWakePayload({ ...payload, _paperclipWakeContext: context,
        executionWait: { ...parseObject(run.resultJson?.executionWait),
          ...unnamedExecutionWait(parseObject(run.resultJson?.executionWait).recoveryActionId) } }, commentIds), updatedAt: now,
    }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, receiptRunId),
      inArray(agentWakeupRequests.status, origin ? ["cancelled", "skipped"] : ["queued", "claimed"])))
      .returning({ id: agentWakeupRequests.id });
    return deferred?.id ?? null;
  }

  async function cancelStaleRunInTx(
    tx: Db,
    run: HeartbeatRun,
    issueId: string,
    decision: Extract<ReturnType<typeof decideQueuedRunStaleness>, { stale: true }>,
    expectedStatus: "queued" | "running",
    now: Date,
    providerDispatchNotStarted = false,
    wait?: RemovalWait,
    completion?: { byAssignee: true },
  ): Promise<CancelStaleQueuedRunOutcome> {
      // A preparation retry can hit generic replacement staleness at either
      // gate. Re-read the verified removal under the same issue → run locks.
      // A refused checkout has not acquired checkout ownership yet.
      if (!wait && (decision.errorCode === "issue_dependencies_blocked" || decision.errorCode === "issue_waiting_for_response" ||
          (!providerDispatchNotStarted && decision.errorCode === "issue_execution_lock_changed"))) {
        wait = await settleRefusedRemoval(tx, run, issueId, providerDispatchNotStarted ? "dispatch" : "pending");
        if (wait) {
          decision = { ...decision, errorCode: "issue_dependencies_blocked", reason: `Waiting for ${wait.waitFor} before starting work` };
        }
      }
      await notifyExecutionRunWork(tx, { companyId: run.companyId, agentId: run.agentId, runId: run.id });
      await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
      await notifyExternalAgentSettlement(tx, { companyId: run.companyId, runId: run.id });
      await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: run.companyId, issueId });
      await notifyChatRunMilestones(tx, { companyId: run.companyId, issueId });
      const [row] = await tx
        .update(heartbeatRuns)
        .set({
          status: "cancelled",
          finishedAt: now,
          error: wait ? null : decision.reason,
          errorCode: decision.errorCode,
          resultJson: {
            ...parseObject(run.resultJson),
            stopReason: decision.errorCode,
            ...(wait ? { cancellation: requestedRunCancellation(null, decision.reason) } : {}),
            ...(providerDispatchNotStarted && decision.errorCode === "issue_waiting_for_response"
              ? { preDispatchResponseWait: { version: 1, providerWorkStarted: false } }
              : {}),
            ...(decision.errorCode === "execution_reconciliation_required"
              ? { executionWait: decision.details }
              : {}),
            effectiveTimeoutSec: 0,
            timeoutConfigured: false,
            timeoutSource: wait ? "dependency_handoff_gate" : "stale_queued_run_gate",
            timeoutFired: false,
          },
          updatedAt: now,
        })
        .where(
          and(
            eq(heartbeatRuns.id, run.id),
            eq(heartbeatRuns.companyId, run.companyId),
            eq(heartbeatRuns.status, expectedStatus),
          ),
        )
        .returning();
      // A concurrent claimant or canceller already moved the run off
      // `expectedStatus`: the caller's staleness decision lost the race, so
      // this write must not overwrite whatever status won it.
      if (!row) return { outcome: "lost_race" };
      // A running run that ends here wakes its workspace-busy waiters after
      // the caller's transaction commits, never under this run lock.
      if (expectedStatus === "running") wakeWorkspaceWaitersAfterCommit(db, run.id);

      // An explicit completion consumes this start; it must not go back on the queue.
      const restored = completion?.byAssignee ? null : await restoreSavedReceipt(tx, row, now);
      if (restored) {
        await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"savedReceiptReturned":true}'::jsonb` })
          .where(and(eq(heartbeatRuns.companyId, row.companyId), eq(heartbeatRuns.id, row.id)));
        await notifyDeferredExecutionWork(tx, { companyId: row.companyId, requestId: restored });
      }
      const deferredWakeRequestId = restored ??
        (expectedStatus === "queued" || providerDispatchNotStarted
          ? await returnAnswerRefusedByBlock(tx, row, issueId, decision.errorCode, now) : null) ??
        (expectedStatus === "queued" && decision.errorCode === "execution_reconciliation_required"
        // Fork: or the comment by which another agent broke the last turn off.
        ? await deferUnstartedUserComment(tx, row, issueId, now) ?? await saveRefusedAgentDirection(tx, row, issueId, now)
          // Fork: or what a person did between two tries of a save.
          ?? await keepActOfRefusedRun(tx, row, issueId, now) : null)
        // Fork: or a decision from a save, on a task that a person has put aside since.
        ?? (expectedStatus === "queued" ? await returnKeptDecision(tx, row, issueId, now) : null);
      if (!deferredWakeRequestId && expectedStatus === "queued" && decision.errorCode === "execution_reconciliation_required")
        await saveRefusedPersonMessages(tx, row, issueId, now);
      // A retry's system receipt still settles when its user's message was
      // saved on the originating user receipt.
      if (row.wakeupRequestId && deferredWakeRequestId !== row.wakeupRequestId) {
        await tx
          .update(agentWakeupRequests)
          .set({ status: "skipped", finishedAt: now, error: decision.reason, updatedAt: now })
          .where(
            and(
              eq(agentWakeupRequests.id, row.wakeupRequestId),
              eq(agentWakeupRequests.companyId, row.companyId),
              eq(agentWakeupRequests.agentId, row.agentId),
              eq(agentWakeupRequests.runId, row.id),
              inArray(agentWakeupRequests.status, ["queued", "claimed"]),
            ),
          );
      }

      const context = parseObject(row.contextSnapshot);
      if (decision.errorCode === "issue_waiting_for_response" && context.connectionIntentResolution === "existing_connection"
        && context.source === "connection_intent.resolved" && context.interactionKind === "connection_intent"
        && typeof context.interactionId === "string") {
        // The partial wake-key uniqueness fence permits another delivery after
        // this skipped receipt. Rearm atomically so restored access or a later
        // answer can resume the untouched request after a restart.
        await tx.update(connectionIntentDeliveries).set({ deliveredAt: null, nextAttemptAt: now }).where(and(
          eq(connectionIntentDeliveries.companyId, row.companyId),
          eq(connectionIntentDeliveries.interactionId, context.interactionId),
        ));
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.connection);
      }

      await tx.update(issues).set({
        executionRunId: null, executionAgentNameKey: null, executionLockedAt: null,
        updatedAt: wait ? sql`statement_timestamp()` : now,
      }).where(and(eq(issues.companyId, row.companyId), eq(issues.id, issueId), eq(issues.executionRunId, row.id)));
      if (decision.errorCode === "issue_assignee_changed" || decision.errorCode === "interaction_addressee_cannot_run") {
        await notifyDeferredWakesForIssue(tx, { companyId: row.companyId, issueId });
      }

      await appendHeartbeatRunEvent(tx as unknown as Db, {
        companyId: row.companyId,
        runId: row.id,
        agentId: row.agentId,
        eventType: "lifecycle",
        stream: "system",
        level: "warn",
        message: decision.reason,
        payload: decision.details,
      });

      return {
        outcome: "cancelled",
        reason: decision.reason,
        errorCode: decision.errorCode,
        postCommitEffects: [statusEffect(row, expectedStatus)],
      };
  }

  const stalenessIssueFields = {
    id: issues.id,
    companyId: issues.companyId,
    projectId: issues.projectId,
    assigneeUserId: issues.assigneeUserId,
    responsibleUserId: issues.responsibleUserId,
    status: issues.status,
    cancelledAt: issues.cancelledAt,
    statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId,
    blockedTransitionAt: issues.blockedTransitionAt,
    assigneeAgentId: issues.assigneeAgentId,
    executionRunId: issues.executionRunId,
    checkoutRunId: issues.checkoutRunId,
    executionState: issues.executionState,
  };
  type StalenessIssueRow = Pick<typeof issues.$inferSelect, keyof typeof stalenessIssueFields>;

  async function decideCurrentRunStaleness(
    tx: Db,
    run: HeartbeatRun,
    now: Date,
    publications?: ActivityPublication[],
    prefetchedIssue?: StalenessIssueRow | null,
  ) {
    const contextSnapshot = parseObject(run.contextSnapshot);
    const issueId = readNonEmptyString(contextSnapshot.issueId);
    if (!issueId) return { issueId: null, facts: null, executionBlocker: null, decision: { stale: false as const } };
    if (typeof contextSnapshot.workspaceReconstructionActionId === "string") {
      try {
        await validateReconstructedWorkspaceDispatch(tx, run);
        const current = await loadGateFacts({ runId: run.id, companyId: run.companyId, agentId: run.agentId,
          responsibleUserId: run.responsibleUserId, conversationContinuation: true, contextSnapshot,
          scheduledRetryReason: run.scheduledRetryReason, retryReasonOverride: "native_safe_replacement", wakeupRequestId: run.wakeupRequestId,
        }, now, tx, publications);
        if (!current.agentFound || !decideScheduledRetryGate(current.facts, now).allowed) throw new Error("reconstruction_execution_not_eligible");
      }
      catch {
        return { issueId, facts: null, executionBlocker: null, decision: { stale: true as const,
          errorCode: "execution_reconciliation_required" as const,
          reason: "Workspace reconstruction changed before execution. Inspect the saved sources and current task before continuing.",
          details: { issueId, recoveryActionId: contextSnapshot.workspaceReconstructionActionId },
        } };
      }
    }
    const [recovery, facts] = await Promise.all([
      getExecutionBlocker(tx, run.companyId, issueId, {
        conversationResetCommentId: deriveCommentId(contextSnapshot),
        resumingNativeRunId: run.runtimeMode === "native" ? run.id : null,
      }),
      loadStalenessFacts(
        {
          ...(run.status === "queued" ? { waitingRun: run } : {}),
          saved: savedDecision(run), requireExecution: run.status === "running",
          requiresRemovalCheckout: run.status === "running" && Boolean(await removalForRun(tx, run)),
          runId: run.id,
          companyId: run.companyId,
          agentId: run.agentId,
          responsibleUserId: run.responsibleUserId,
          conversationContinuation: run.runtimeMode === "legacy" && hasConversationContinuationPolicy(run.resultJson),
          issueId,
          contextSnapshot,
          scheduledRetryReason: run.scheduledRetryReason,
        },
        now,
        tx,
        prefetchedIssue,
      ),
    ]);
    if (recovery) return { issueId, facts: null, executionBlocker: recovery, decision: { stale: true as const,
      errorCode: "execution_reconciliation_required" as const, reason: recovery.nextAction,
      details: { issueId, recoveryActionId: recovery.recoveryActionId },
    } };
    return { issueId, facts, executionBlocker: null, decision: decideQueuedRunStaleness(facts, now) };
  }

  // Fork: capStart has seen that the stopped run still cleans up. Its answer stands for the read of deferRetryForCleanupInTx.
  const capCleanup = (run: HeartbeatRun) => ({ cause: "execution_owner_active", runId: run.retryOfRunId }) as Awaited<ReturnType<typeof getExecutionBlocker>>;

  /**
   * Keep the existing attempt durable while the previous execution releases
   * ownership. Only an unstarted legacy conversation retry can wait here;
   * reconciliation of uncertain actions and native execution retain their gates.
   * Both callers hold the issue and run locks, in that order.
   */
  async function deferRetryForCleanupInTx(
    tx: Db,
    run: HeartbeatRun,
    issueId: string,
    now: Date,
    observedBlocker?: Awaited<ReturnType<typeof getExecutionBlocker>>,
  ) {
    if (
      run.runtimeMode !== "legacy" || !run.retryOfRunId || run.startedAt ||
      run.processPid || run.processGroupId ||
      (!hasConversationContinuationPolicy(run.resultJson) && !beforeCapTurn(run)) || // Fork: or the continuation after a limit.
      !["scheduled_retry", "queued"].includes(run.status)
    ) return null;
    // Use the dispatch gate's observation when supplied. A second read could
    // see cleanup finish and accidentally cancel the retry for the old hold.
    const blocker = observedBlocker === undefined
      ? await getExecutionBlocker(tx, run.companyId, issueId)
      : observedBlocker;
    if (blocker?.cause !== "execution_owner_active") return null;

    const previousWait = parseObject(run.resultJson?.executionWait);
    const scheduledRetryAt = new Date(now.getTime() + 30_000);
    const executionWait = { issueId, runId: blocker.runId, cause: blocker.cause };
    await notifyScheduledRetryCancellation(tx, { companyId: run.companyId, runId: run.id });
    if (run.status === "queued") await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: run.companyId, issueId });
    const [waiting] = await tx.update(heartbeatRuns)
      .set({
        status: "scheduled_retry",
        scheduledRetryAt,
        updatedAt: now,
        contextSnapshot: runContextWithRedactionHistory({ ...parseObject(run.contextSnapshot), scheduledRetryAt: scheduledRetryAt.toISOString() }),
        resultJson: { ...parseObject(run.resultJson), executionWait },
      })
      .where(and(
        eq(heartbeatRuns.id, run.id),
        eq(heartbeatRuns.companyId, run.companyId),
        eq(heartbeatRuns.status, run.status),
      ))
      .returning();
    if (!waiting) return null;
    // Repeated sweeps retain one wait diagnostic, not a new attempt or event.
    if (previousWait.cause !== blocker.cause || previousWait.runId !== blocker.runId) {
      await appendHeartbeatRunEvent(tx, {
        companyId: run.companyId,
        runId: run.id,
        agentId: run.agentId,
        eventType: "lifecycle",
        stream: "system",
        level: "info",
        message: "Scheduled retry is waiting for execution cleanup; the same attempt will continue after ownership is released",
        payload: { ...executionWait, scheduledRetryAttempt: run.scheduledRetryAttempt },
      });
    }
    return { outcome: "deferred" as const, postCommitEffects: [statusEffect(waiting, run.status)] };
  }

  /** Fork: the hold of a review that the system stopped for a newer one refused that newer review before it started. Its request
   * is input that nobody has read, so it waits again as it did before its run was made. The held-review pass starts it once
   * the hold is settled: only that pass can read the pull request's head, so the hold is not settled here. */
  async function returnNewerReviewRequest(tx: Db, run: HeartbeatRun, issueId: string,
    blocker: NonNullable<Awaited<ReturnType<typeof getExecutionBlocker>>>, now: Date): Promise<boolean> {
    if (!run.wakeupRequestId || run.startedAt || !blocker.runId || blocker.runId === run.id) return false;
    const [stopped] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.id, blocker.runId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, issueId)));
    if (!stopped || !isSupersededReviewStop(stopped) || stopped.wakeupRequestId === run.wakeupRequestId) return false;
    const [returned] = await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null,
      finishedAt: null, error: null, updatedAt: now }).where(and(eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.id, run.wakeupRequestId),
      eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "skipped"),
      sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).returning({ id: agentWakeupRequests.id });
    if (!returned) return false;
    await notifyDeferredExecutionWork(tx, { companyId: run.companyId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
    return true;
  }

  async function settleOlderRunHold(tx: Db, run: HeartbeatRun, issueId: string,
    blocker: NonNullable<Awaited<ReturnType<typeof getExecutionBlocker>>>, now: Date) {
    if (!blocker.recoveryActionId || !blocker.runId || blocker.runId === run.id) return;
    const [issue] = await tx.select({ conversationAgentId: issues.conversationAgentId }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId)));
    if (!issue || issue.conversationAgentId) return;
    const fresh = await continueFreshInTransaction(tx, { companyId: run.companyId, runId: blocker.runId,
      trigger: "continuation_wake", delivery: "record", now });
    if (fresh.kind === "exact_recovery_pending")
      await recordFreshContinuationCheck(tx, { companyId: run.companyId, actionId: blocker.recoveryActionId }, fresh, now);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
  }

  async function cancelStaleQueuedRun(
    input: CancelStaleQueuedRunInput,
  ): Promise<CancelStaleQueuedRunOutcome> {
    if (input.expectedStatus === "queued") {
      const hintedIssueId =
        input.issueId ??
        (await db
          .select({ contextSnapshot: heartbeatRuns.contextSnapshot })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)))
          .limit(1)
          .then((rows) => {
            const row = rows[0];
            if (!row) {
              throw new RunDispatchApplicationError(
                "run_not_found",
                `run-dispatch: run ${input.runId} disappeared during stale-run validation`,
              );
            }
            return readNonEmptyString(parseObject(row.contextSnapshot).issueId);
          }));
      if (hintedIssueId) {
        const loaded = input.loaded as LoadedRun | null | undefined;
        const fastPathOutcome = await db.transaction(
          async (rawTx) => {
            const tx = rawTx as unknown as Db;
            const runScope = and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId));
            const [lockedIssueRows, lockedRunRows] = await Promise.all([
              tx
                .select(stalenessIssueFields)
                .from(issues)
                .where(and(eq(issues.id, hintedIssueId), eq(issues.companyId, input.companyId)))
                .for("update"),
              lockRunRow(tx, runScope, loaded),
            ]);
            const lockedRun = await runUnderLock(tx, runScope, lockedRunRows, loaded);
            if (!lockedRun) return { kind: "missing" as const };
            if (lockedRun.status !== "queued") return { kind: "lost_race" as const };
            const precheckContext = parseObject(lockedRun.contextSnapshot);
            const lockedIssueId = readNonEmptyString(precheckContext.issueId);
            if (!lockedIssueId) return { kind: "not_stale" as const };
            if (
              lockedIssueId !== hintedIssueId ||
              beforeCapTurn(lockedRun) ||
              typeof precheckContext.workspaceReconstructionActionId === "string" ||
              await answeredStart(tx, lockedRun)
            ) {
              return { kind: "fallback" as const };
            }
            const { facts, decision } = await decideCurrentRunStaleness(
              tx,
              lockedRun,
              input.now,
              undefined,
              lockedIssueRows[0] ?? null,
            );
            if (decision.stale || !facts) return { kind: "fallback" as const };
            const existingProfile = parseObject(lockedRun.runnerProfileJson);
            const nextNonAssigneeCommentWake = facts.issueAssigneeAgentId !== lockedRun.agentId;
            if (facts.isInteractionWake && existingProfile.aiConnectionNonAssigneeCommentWake !== nextNonAssigneeCommentWake) {
              return { kind: "fallback" as const };
            }
            return { kind: "not_stale" as const };
          },
          { isolationLevel: "read committed" },
        );
        if (fastPathOutcome.kind === "missing") {
          throw new RunDispatchApplicationError(
            "run_not_found",
            `run-dispatch: run ${input.runId} disappeared during stale-run validation`,
          );
        }
        if (fastPathOutcome.kind === "lost_race") return { outcome: "lost_race" as const };
        if (fastPathOutcome.kind === "not_stale") return { outcome: "not_stale" as const };
      }
    }

    const cancelLockedRun = async (tx: Db, run: HeartbeatRun, publications: ActivityPublication[]) => {
      if (run.status !== input.expectedStatus) return { outcome: "lost_race" as const };
      const { issueId, facts, decision, executionBlocker } = await decideCurrentRunStaleness(tx, run, input.now, publications);
      // A retained lease may enter cleanup after promotion. Do not strand
      // the continuation at the predecessor check or create a cleanup retry.
      if (issueId && run.status === "queued" && beforeCapTurn(run)) {
        const result = await capStart(tx, run, decision.stale && decision.errorCode !== "issue_execution_lock_changed" ? "refusal" : "check", publications);
        if (result === "cleanup") { // Fork: as at promotion.
          const deferred = await deferRetryForCleanupInTx(tx, run, issueId, input.now, capCleanup(run));
          if (deferred) return deferred;
        }
        if (result === "restored" || result === "handed_over" || (!decision.stale && result === "superseded")) {
          return cancelStaleRunInTx(tx, run, issueId, { stale: true, reason: CAP_START_MESSAGE, details: {},
            errorCode: result === "restored" || result === "handed_over" ? CAP_START_REFUSED : "issue_execution_lock_changed" }, "queued", input.now);
        }
      }
      // Fork: the agent has answered its message from the alarm's task.
      if (issueId && run.status === "queued" && await answeredStart(tx, run)) {
        const ended = await cancelStaleRunInTx(tx, run, issueId, { stale: true, reason: ANSWERED_FROM_ALARM_MESSAGE, details: {}, errorCode: ANSWERED_FROM_ALARM }, "queued", input.now);
        await restAnsweredChat(tx, { companyId: run.companyId, issueId }, run.id);
        return ended;
      }
      if (!decision.stale || !issueId) {
        if (input.expectedStatus === "queued" && facts?.isInteractionWake) {
          const existingProfile = parseObject(run.runnerProfileJson);
          const nextNonAssigneeCommentWake = facts.issueAssigneeAgentId !== run.agentId;
          if (existingProfile.aiConnectionNonAssigneeCommentWake !== nextNonAssigneeCommentWake) {
            await tx.update(heartbeatRuns).set({
              runnerProfileJson: {
                ...existingProfile,
                aiConnectionNonAssigneeCommentWake: nextNonAssigneeCommentWake,
              },
            }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
          }
        }
        return { outcome: "not_stale" as const };
      }
      if (input.expectedStatus === "queued" && decision.errorCode === "execution_reconciliation_required") {
        const deferred = await deferRetryForCleanupInTx(tx, run, issueId, input.now, executionBlocker);
        if (deferred) return deferred;
      }
      const cancelled = await cancelStaleRunInTx(tx, run, issueId, decision, input.expectedStatus, input.now);
      if (cancelled.outcome === "cancelled" && executionBlocker && !await returnNewerReviewRequest(tx, run, issueId, executionBlocker, input.now))
        await settleOlderRunHold(tx, run, issueId, executionBlocker, input.now);
      return cancelled;
    };

    return withIssueThenRunLocks(
      input,
      () => {
        throw new RunDispatchApplicationError(
          "run_not_found",
          `run-dispatch: run ${input.runId} disappeared during stale-run validation`,
        );
      },
      cancelLockedRun,
    );
  }

  async function dispatchResolvedInteractionIfCurrent<T>(
    input: DispatchResolvedInteractionInput<T>,
  ): Promise<DispatchResolvedInteractionOutcome<T>> {
    // A workspace retry without full continuation ownership still has to
    // check its linked approval at both handoffs.
    const cancelForApproval = async (tx: Db, run: HeartbeatRun) => {
      const context = parseObject(run.contextSnapshot);
      const issueId = readNonEmptyString(context.issueId);
      if (!issueId || context.workspaceWaitIssueId !== issueId || !await hasPendingLinkedApproval(tx, run.companyId, issueId)) return null;
      return cancelStaleRunInTx(tx, run, issueId, {
        stale: true, errorCode: "issue_waiting_for_response", reason: "The task is waiting for a linked approval",
        details: { issueId, pendingResponse: "approval" },
      }, input.expectedStatus, input.now, true);
    };
    const dispatchLockedRun = async (
      tx: Db,
      run: HeartbeatRun,
      publications: ActivityPublication[],
      retainedScopeRows?: RetainedBudgetScopeRows,
    ) => {
      const stopRecovery = await readClaimedNativeStopRecovery(tx, run, input.recoveryLeaseOwner);
      if (run.status !== input.expectedStatus || (dispatchStopped(run) && !stopRecovery)) {
        return { dispatched: false as const, cancellation: { outcome: "lost_race" as const } };
      }
      if (!stopRecovery && input.enforceContinuationOwnership !== false) {
        const { issueId, facts, decision: initialDecision } = await decideCurrentRunStaleness(
          tx,
          run,
          input.now,
          publications,
        );
        const decision =
          !initialDecision.stale && issueId && facts?.issueExecutionRunId !== run.id
            ? {
                stale: true as const,
                errorCode: "issue_execution_lock_changed" as const,
                reason:
                  "Cancelled because continuation no longer owns the issue execution lock before adapter dispatch",
                details: {
                  issueId,
                  expectedExecutionRunId: run.id,
                  currentExecutionRunId: facts?.issueExecutionRunId ?? null,
                },
              }
            : initialDecision;

        if (decision.stale && issueId) {
          const cancellation = await cancelStaleRunInTx(
            tx,
            run,
            issueId,
            decision,
            input.expectedStatus,
            input.now,
            true, // This locked gate has not handed off to the provider callback.
          );
          return { dispatched: false as const, cancellation };
        }
      } else if (!stopRecovery) {
        const cancellation = await cancelForApproval(tx, run);
        if (cancellation) return { dispatched: false as const, cancellation };
      }

      const admissionBlockReason = await recheckRunBudgetReservationInTransaction(
        tx, publications, run, input.reservationId, input.recoveryLeaseOwner, retainedScopeRows,
      );
      // Commit budget-owned hold/enforcement changes before the caller handles
      // denial. Throwing here would roll back the very stop intent we found.
      if (admissionBlockReason) return { dispatched: false as const, admissionBlockReason };

      const priorDispatch = parseObject(parseObject(run.usageJson).budgetDispatch);
      const recoveryLeaseOwner = input.recoveryLeaseOwner ?? null;
      if (priorDispatch.reservationId === input.reservationId && (priorDispatch.recoveryLeaseOwner ?? null) === recoveryLeaseOwner)
        return { dispatched: false as const, admissionBlockReason: "Provider dispatch already admitted this reservation generation" };
      // The committed claim is the dispatch linearization point. A concurrent
      // charge wins before it, or targets already-admitted work afterwards.
      // Preserve usage/cancellation evidence and fence duplicate handoffs even
      // for zero-valued holds. A newly proven native recovery owner has its own
      // generation; its ordinary stopped-execution checks remain upstream.
      const claim = { reservationId: input.reservationId, recoveryLeaseOwner, admittedAt: new Date().toISOString() };
      await tx.update(heartbeatRuns).set({
        usageJson: sql`coalesce(${heartbeatRuns.usageJson}, '{}'::jsonb) || ${JSON.stringify({ budgetDispatch: claim })}::jsonb`,
      }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
      return { dispatched: true as const, claim, contextSnapshot: run.contextSnapshot };
    };

    const admission = await withIssueThenRunLocks(
      input,
      () => {
        throw new RunDispatchApplicationError(
          "run_not_found",
          `run-dispatch: run ${input.runId} disappeared before resolved-interaction dispatch`,
        );
      },
      dispatchLockedRun,
      "read committed",
    );
    if (!admission.dispatched) return admission;
    // Accounting has committed. Close the separate issue/run ownership race
    // under short row locks, without reacquiring company accounting or awaiting
    // provider work. Mutating budget evaluation never runs in this second phase.
    // The caller's configuration fence runs here, once, under these final locks
    // and immediately before the handoff it certifies, for cold and warm turns.
    return withRunOwnershipLocks<DispatchResolvedInteractionOutcome<T>>(input, () => ({ dispatched: false as const,
      cancellation: { outcome: "lost_race" as const } }), async (tx, run) => {
      const claim = parseObject(parseObject(run.usageJson).budgetDispatch);
      const stopRecovery = await readClaimedNativeStopRecovery(tx, run, input.recoveryLeaseOwner);
      if (run.status !== input.expectedStatus || run.costAccountedAt || (dispatchStopped(run) && !stopRecovery)
        || claim.reservationId !== admission.claim.reservationId || claim.recoveryLeaseOwner !== admission.claim.recoveryLeaseOwner
        || claim.admittedAt !== admission.claim.admittedAt || claim.handedOffAt)
        return { dispatched: false as const, cancellation: { outcome: "lost_race" as const } };

      const contextSnapshot = parseObject(run.contextSnapshot);
      const continuationIssueId = !stopRecovery && input.enforceContinuationOwnership !== false
        ? readNonEmptyString(contextSnapshot.issueId)
        : null;
      const [[scope], preloadedPolicies, continuation] = await Promise.all([
        tx.select({ companyStatus: companies.status, agentStatus: agents.status,
          lifecycleState: agents.lifecycleState, reservationId: budgetReservations.id,
          reservationAmountCents: budgetReservations.amountCents,
          projectId: budgetReservations.projectId, currentProjectId: projects.id, projectPausedAt: projects.pausedAt })
          .from(companies).innerJoin(agents, and(eq(agents.companyId, companies.id), eq(agents.id, run.agentId)))
          .leftJoin(budgetReservations, and(eq(budgetReservations.companyId, companies.id), eq(budgetReservations.runId, run.id),
            eq(budgetReservations.id, input.reservationId), eq(budgetReservations.agentId, run.agentId), eq(budgetReservations.state, "held")))
          .leftJoin(projects, and(eq(projects.companyId, companies.id), eq(projects.id, budgetReservations.projectId)))
          .where(eq(companies.id, run.companyId)),
        stopRecovery
          ? Promise.resolve(undefined)
          : loadActiveHardStopBudgetPoliciesForReservation(tx, {
              companyId: run.companyId,
              agentId: run.agentId,
              runId: run.id,
              reservationId: input.reservationId,
            }),
        continuationIssueId
          ? removalForRun(tx, run).then(async (removal) => {
              const facts = await loadStalenessFacts({
                runId: run.id,
                companyId: run.companyId,
                agentId: run.agentId,
                saved: savedDecision(run),
                requireExecution: true,
                requiresRemovalCheckout: Boolean(removal),
                responsibleUserId: run.responsibleUserId,
                conversationContinuation: run.runtimeMode === "legacy" && hasConversationContinuationPolicy(run.resultJson),
                issueId: continuationIssueId,
                contextSnapshot,
                scheduledRetryReason: run.scheduledRetryReason,
              }, input.now, tx);
              return { removal, facts };
            })
          : Promise.resolve(null),
      ]);
      if (!scope || scope.reservationId !== input.reservationId)
        return { dispatched: false as const, admissionBlockReason: "Provider dispatch no longer owns a held budget reservation" };
      if (!stopRecovery && scope.projectId && !scope.currentProjectId)
        return { dispatched: false as const, admissionBlockReason: "Reserved project no longer exists" };
      if (!stopRecovery && (scope.companyStatus !== "active" || scope.projectPausedAt || scope.lifecycleState !== "ready"
        || ["paused", "terminated", "pending_approval"].includes(scope.agentStatus)))
        return { dispatched: false as const, admissionBlockReason: "Execution scope is paused or no longer ready for work" };

      if (continuationIssueId && continuation) {
        const { facts: continuationFacts, removal } = continuation;
        const semantic = decideQueuedRunStaleness(continuationFacts, input.now);
        // A new wait can leave both checkout and execution ownership intact.
        if (!semantic.stale && removal) {
          const ready = await settleRemovalReadiness(tx, removal, continuationIssueId, "dispatch");
          if (ready !== true) {
            const wait = ready === false ? undefined : ready;
            return { dispatched: false as const, cancellation: await cancelStaleRunInTx(tx, run, continuationIssueId, {
              stale: true, errorCode: "issue_dependencies_blocked",
              reason: wait ? `Waiting for ${wait.waitFor} before starting work` : "The task is no longer ready for this dependency wake",
              details: { issueId: continuationIssueId },
            }, input.expectedStatus, input.now, true, wait) };
          }
        }
        const decision = semantic.stale || continuationFacts.issueExecutionRunId === run.id ? semantic : {
          stale: true as const, errorCode: "issue_execution_lock_changed" as const,
          reason: "Cancelled because continuation no longer owns the issue execution lock before adapter dispatch",
          details: { issueId: continuationIssueId, expectedExecutionRunId: run.id, currentExecutionRunId: continuationFacts.issueExecutionRunId },
        };
        if (decision.stale) return { dispatched: false as const,
          cancellation: await cancelStaleRunInTx(tx, run, continuationIssueId, decision, input.expectedStatus, input.now, true) };
      } else if (!stopRecovery && input.enforceContinuationOwnership === false) {
        const cancellation = await cancelForApproval(tx, run);
        if (cancellation) return { dispatched: false as const, cancellation };
      }
      const budgetBlock = stopRecovery ? null : await recheckAdmittedRunBudgetReadOnly(tx, { companyId: run.companyId, agentId: run.agentId,
        runId: run.id, projectId: scope.projectId, reservationId: input.reservationId,
        reservationAmountCents: scope.reservationAmountCents ?? undefined,
        preloadedPolicies,
        admittedRecovery: Boolean(input.recoveryLeaseOwner) });
      if (budgetBlock) return { dispatched: false as const, admissionBlockReason: budgetBlock };
      if (input.recoveryLeaseOwner) {
        const [owner] = run.runtimeMode === "native" ? await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
          eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
          eq(nativeRunFinalizations.leaseOwner, input.recoveryLeaseOwner), sql`${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()`)) : [];
        if (!owner) return { dispatched: false as const, admissionBlockReason: "Native recovery no longer owns provider dispatch" };
        // The budget wait can outlive the permission checked during preparation.
        if (!stopRecovery && await savedStallNoticeDenied(tx, run)) {
          return { dispatched: false as const, admissionBlockReason: "The saved notification is no longer permitted" };
        }
      }
      const taskId = readNonEmptyString(run.contextSnapshot?.issueId);
      const answers = run.runtimeMode === "legacy" && taskId ? await sealLegacyAnswers(tx, {
        companyId: run.companyId, issueId: taskId, runId: run.id, agentId: run.agentId }) : undefined;
      await tx.update(heartbeatRuns).set({ usageJson: sql`coalesce(${heartbeatRuns.usageJson}, '{}'::jsonb)
        || ${JSON.stringify({ budgetDispatch: { ...claim, handedOffAt: new Date().toISOString() } })}::jsonb` })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
      let resultPromise: Promise<T>;
      try { resultPromise = Promise.resolve(input.dispatch(() => {}, answers)); }
      catch (error) { resultPromise = Promise.reject(error); }
      void resultPromise.catch(() => {});
      return { dispatched: true as const, resultPromise };
      // The ownership transaction keeps the database's default isolation, as it
      // did before the fence moved here; only the fence argument is added.
    }, "ownership", undefined, input.configurationFence, admission.contextSnapshot);
  }

  /** Guarded admission for a replacement Runner launched after the handoff (see the port). It mutates
   * nothing: it runs the caller's fence under the same final locks, then requires that this run is still
   * handed off to the same recovery owner. A refusal leaves the launch to the caller's failure path. */
  async function admitReplacementRunnerLaunch(input: AdmitReplacementRunnerLaunchInput): Promise<AdmitReplacementRunnerLaunchOutcome> {
    return withRunOwnershipLocks<AdmitReplacementRunnerLaunchOutcome>(input,
      () => ({ admitted: false as const, reason: "The run no longer exists" }), async (tx, run) => {
        const claim = parseObject(parseObject(run.usageJson).budgetDispatch);
        if (run.status !== input.expectedStatus || run.costAccountedAt || dispatchStopped(run) || !claim.handedOffAt
          || (claim.recoveryLeaseOwner ?? null) !== (input.recoveryLeaseOwner ?? null))
          return { admitted: false as const, reason: "Provider dispatch no longer owns this run", withdrawn: withdrawnBeforeTurn(run),
            ...(dispatchStopped(run) && { stopped: true }) };
        if (input.enforceContinuationOwnership && (automaticCrashResume(run.contextSnapshot ?? {}) || savedDecision(run))) {
          const [task] = await tx.select(crashTurnTaskFields).from(issues).where(and(
            eq(issues.companyId, run.companyId), eq(issues.id, String(run.contextSnapshot?.issueId))));
          if (!automaticTurnStillOwned(task, await withCurrentCrashReceipt(tx, run)) || !await savedRunCurrent(tx, run, "dispatch")) return { admitted: false as const, reason: "The task changed before Runner launch." };
        }
        if (input.recoveryLeaseOwner) {
          const [owner] = run.runtimeMode === "native" ? await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
            eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
            eq(nativeRunFinalizations.leaseOwner, input.recoveryLeaseOwner), sql`${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()`)) : [];
          if (!owner) return { admitted: false as const, reason: "Native recovery no longer owns provider dispatch" };
          if (await savedStallNoticeDenied(tx, run)) {
            return { admitted: false as const, reason: "The saved notification is no longer permitted" };
          }
        }
        return { admitted: true as const };
      }, "ownership", undefined, input.configurationFence);
  }

  return {
    evaluateScheduledRetryGate,
    nextScheduledRetryAt,
    listDueRetries,
    cancelStaleQueuedRun,
    // The caller owns the issue, wake and unstarted run locks in this transaction.
    cancelOnIssueCompletion: (run, issueId, monitorSettled) => cancelStaleRunInTx(db, run, issueId, monitorSettled ? {
      stale: true, errorCode: "issue_monitor_settled", details: { issueId },
      reason: "The task monitor was handled before this check started.",
    } : {
      stale: true, errorCode: "issue_terminal_status", details: { issueId, currentStatus: "done" },
      reason: "The assignee completed the issue before the queued run started.",
    }, "queued", new Date(), false, undefined, { byAssignee: true }),
    dispatchResolvedInteractionIfCurrent,
    admitReplacementRunnerLaunch,
    promoteOrCancelDueRetry,
  };
}
