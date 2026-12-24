import { settleAnsweredCrashStarts } from "./native-runtime/crash-start-returned.fork.js";
import { settleOperatorContainedNativeOwner } from "./native-runtime/native-failed-run-owner-release.js";
import { freshAfterUnfinishedRun } from "./native-runtime/last-saved-turn-pin.fork.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { notifyNativeStatusReassessment } from "./native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { notifyChatResponseAvailability } from "./chat-response-availability.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyExecutionRunWork } from "./execution-control-notifications.js";
import { hasWorkspaceRestoreFailure } from "@paperclipai/shared";
import { randomUUID } from "node:crypto";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { conversationRecoveryActionPredicate, getConversationOwnershipBlocker } from "./conversation-continuation.js";
import { refuseCapRetry } from "./native-runtime/cap-start.fork.js";
import { STALL_HOLD_CAUSES } from "./native-runtime/kept-restart-source.fork.js";
import { CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE } from "./native-runtime/native-tool-call-limit.js";
import { isInterruptedNativePreparationCandidate } from "./cancelled-native-startup.js";
import { persistActivity } from "./activity-log.js";
import { issueRecoveryActionService, logRecoveryAssignment, SOURCE_TERMINAL_RESOLUTION } from "./issue-recovery-actions.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { foldWaitingRetriesIntoContinuation } from "./fresh-continuation-retry-fold.js";
import { endedBeforeStartingWorkSql } from "./fresh-continuation-eligibility.js";
import { logger } from "../middleware/logger.js";
import { and, asc, eq, exists, inArray, isNull, not, notInArray, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  agents,
  chatActions,
  environmentLeases,
  heartbeatRuns,
  issueRecoveryActions,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import { conflict, HttpError } from "../errors.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import {
  EXECUTION_RECONCILIATION_CAUSES,
  type ExecutionReconciliation,
} from "@paperclipai/shared";
import { parseIssueExecutionState } from "./issue-execution-policy.js";
import { listIssueDependencyReadinessMap } from "./issues.js";
import { isSupersededConversationRun } from "./agent-conversations.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { unreadSaveAction } from "./native-runtime/unread-saved-conversation.fork.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { isReattachPhaseActive } from "./heartbeat/run-admission.js";
import { provenGoneLegacyControllerBootId } from "./legacy-controller-lease.js";
import { executionRetryAccounting, executionRetryAttemptCount } from "./execution-recovery-attempt.js";
import { isLegacyPreparationWait } from "./legacy-execution-recovery.js";
import { reserveAutomaticRunCreation } from "./recovery/automatic-run-brake.js";
import { automaticFollowUpPacing } from "./recovery/automatic-follow-up-pacing.js";
import { personInputAwaitsContinuation } from "./recovery/person-input-awaiting-continuation.js";
import { continuationDeliveryDue, deferContinuationDelivery, deferForUnwakeableAssignee, followsFailedSameRunRetry, recordContinuationDeliveryAttempt } from "./recovery/continuation-delivery-attempt.js";
import {
  FRESH_CONTINUATION_CHECK_KEY,
  FRESH_CONTINUATION_SCHEMA,
  FRESH_CONTINUATION_LIMIT_REACHED_REASON,
  requiresCrashResume,
  restartOwnsKeep,
  continueFreshInTransaction,
  continueHeldExecutions,
  freshContinuationKeepsSession,
  freshContinuationCheckDue,
  recordFreshContinuationCheck,
  settleCoalescedFreshContinuationHolds,
} from "./fresh-continuation-fallback.js";
import { legacyPreTurnWriter } from "./native-runtime/pre-turn-session.js";
import { continueNativeInterruption, handOffProviderCrash, nativeInterruptionHold } from "./native-interruption-continuation.js";
import { alias } from "drizzle-orm/pg-core";
import { RECOVERY_BACKLOG_AGE_MS, RECOVERY_WAKE_REASONS } from "./heartbeat/queued-run-dispatch-order.js";
import { agentRecoveryQueueIsFull } from "./recovery-queue-admission.js";
import { parseHeartbeatPolicy } from "./heartbeat/timer-policy.js";

import { RECOVERY_CONTINUATIONS_PER_COMPANY_PER_PASS, RECOVERY_CONTINUATION_BACKLOG_SHARE_PER_PASS, RECOVERY_CONTINUATION_MAX_HOLD_MS,
  recoveryContinuationHeldSince } from "./recovery-continuation-pacing.js";
import { emitSystemTaskBlockedAfterCommit } from "./product-telemetry.js";
import { parseObject } from "../adapters/utils.js";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { evaluatePluginRpcRecoveryBackoff } from "./recovery/plugin-rpc-recovery-backoff.js";
export {
  PLUGIN_RPC_RECOVERY_BACKOFF_BASE_MS,
  PLUGIN_RPC_RECOVERY_BACKOFF_MAX_MS,
  PLUGIN_RPC_RECOVERY_MAX_ATTEMPTS,
} from "./recovery/plugin-rpc-recovery-backoff.js";
import { notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import {
  NATIVE_HANDOFF_CAUSES, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, NATIVE_TERMINAL_HOLD_CAUSE, NATIVE_TERMINAL_HOLD_HANDOFF_MS,
  AWAITS_REVIEW_STOP_KEY, boardHeldReviewStopCondition, nativeTerminalHoldBoundFromSql, nativeTerminalHoldHandOffAtSql, runOnlyCancellationCondition,
  savedWorkspaceForRunCondition, systemSignInWait, SIGN_IN_HANDOFF, timedNativeTerminalHoldCondition,
} from "./native-runtime/native-terminal-hold.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "./execution-control-deadline.js";
import { hasNativeProviderOrRunnerEvidence, isUnacknowledgedPersonRunOnlyStop } from "./native-runtime/pre-provider-person-stop.js";
import { readPendingNativeRunStop } from "./native-runtime/native-cancellation-request.js";

export { RECOVERY_CONTINUATIONS_PER_COMPANY_PER_PASS, RECOVERY_CONTINUATION_DELIVERY_BOUND_MS,
  RECOVERY_CONTINUATION_MAX_HOLD_MS } from "./recovery-continuation-pacing.js";
const RECOVERY_CONTINUATION_PAGES_PER_PASS = 8;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** The system stopped this GitHub review because a newer review of the current head was queued
 * (`stopSupersededGitHubReviewRun`). Continuing it would review an old head again. */
function isSupersededGitHubReviewRun(run: { status: string; errorCode: string | null }): boolean {
  return run.status === "cancelled" && run.errorCode === "github_review_superseded";
}

/** SQL, for the run joined as `heartbeat_runs`: a later run of its task follows it, by the fresh-continuation fallback's
 * own rule (`continueFreshInTransaction`, "something already follows this run"): a live run of the task, or one created
 * after it, except a run the execution gate cancelled before it started. The fallback then leaves the hold, so a completed
 * save in that state is not selected: it would only be taken and left again on every pass. */
function laterTaskRunFollowsSql() {
  return sql`exists (select 1 from heartbeat_runs later_run
    where later_run.company_id = ${heartbeatRuns.companyId} and later_run.id <> ${heartbeatRuns.id}
      and (later_run.native_issue_id = ${issueRecoveryActions.sourceIssueId} or later_run.issue_id = ${issueRecoveryActions.sourceIssueId}
        or later_run.context_snapshot->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text)
      and not coalesce(later_run.status = 'cancelled' and later_run.started_at is null
        and later_run.error_code = 'execution_reconciliation_required', false)
      and (later_run.status in ('queued', 'running', 'scheduled_retry')
        or (later_run.created_at, later_run.id) > (${heartbeatRuns.createdAt}, ${heartbeatRuns.id})))`;
}

/** An operator records observed outcomes; this is not permission to blindly retry. */
/**
 * The user-facing note for a settled recovery hold. A restart-recovery hold
 * names its own cause: a workspace export retried after that hold does not
 * mean the user must repair the workspace.
 */
export function executionRecoverySettlementNote(input: {
  current: boolean; cause: string; workspaceRestoreFailed: boolean;
  /** The hold's recorded trigger; a same-run retry is not a server restart. */
  trigger?: unknown;
}): string {
  if (!input.current) return "Recovery closed because the task's owner, execution, or status changed. No work was replayed.";
  if (input.cause === "native_restart_recovery_blocked" && input.trigger === "same_run_retry") {
    return "Automatic retry of this run stopped. Saved work is preserved; actions with unverified outcomes will not be repeated.";
  }
  if (input.cause === "native_restart_recovery_blocked") {
    return "Automatic recovery stopped after a server restart because the previous execution could not be verified. Saved work is preserved; actions with unverified outcomes will not be repeated.";
  }
  return input.workspaceRestoreFailed
    ? "Workspace repair required. Verify safe staging or repair before continuing. Saved work and approval decisions remain in force."
    : "Automatic recovery stopped. Recorded work is preserved; actions with unverified outcomes will not be repeated.";
}

type ExecutionReconciliationBaseInput = {
  db: Db;
  companyId: string;
  issueId: string;
  agentId: string | null;
  sourceRunId: unknown;
  decision: ExecutionReconciliation | undefined;
  /** Board-only source repair: never authorize a continuation of this run. */
  workspaceRepairOnly?: boolean;
};

type ExecutionReconciliationInput =
  | (ExecutionReconciliationBaseInput & {
      controllerContainment: { actionId: string; actorId: string };
      /** Root database handle for post-commit telemetry (required so containment never queries a finished outer transaction). */
      telemetryDb: Db;
    })
  | (ExecutionReconciliationBaseInput & {
      controllerContainment?: undefined;
      /** Optional root database handle for post-commit telemetry when `db` is an outer transaction. */
      telemetryDb?: Db;
    });

export async function validateExecutionReconciliation(input: ExecutionReconciliationInput) {
  if (input.controllerContainment) {
    if (!input.telemetryDb) {
      throw new Error("controller_containment_requires_root_telemetry_db");
    }
    const { telemetryDb } = input;
    // Validation and contained-owner settlement must roll back together even
    // when a caller is not already inside the board route's transaction.
    return input.db.transaction(tx =>
      validateExecutionReconciliationInScope({ ...input, db: tx as unknown as Db }, telemetryDb),
    );
  }
  return validateExecutionReconciliationInScope(input, input.telemetryDb);
}

async function validateExecutionReconciliationInScope(
  input: ExecutionReconciliationInput,
  telemetryDb: Db | undefined,
) {
  const { db, companyId, issueId, agentId, decision } = input;
  if (!decision || decision.runId !== input.sourceRunId || (!agentId && !input.workspaceRepairOnly)) {
    throw conflict(
      "Reconcile the recorded execution and its action outcomes before continuing this task.",
    );
  }
  let operatorContained = false;
  if (decision.controllerStopped !== undefined || decision.controllerAuthorityDigest !== undefined) {
    if (!decision.controllerStopped || !decision.controllerAuthorityDigest || !input.controllerContainment
      || input.workspaceRepairOnly) throw conflict("Original-host controller containment requires its exact user recovery action.");
    if (!telemetryDb) {
      throw new Error("controller_containment_requires_root_telemetry_db");
    }
    operatorContained = await settleOperatorContainedNativeOwner(db, {
      companyId, issueId, runId: decision.runId, actionId: input.controllerContainment.actionId,
      actorId: input.controllerContainment.actorId, authorityDigest: decision.controllerAuthorityDigest,
      actionOutcome: decision.actionOutcome, outcomeEvidence: decision.outcomeEvidence,
      telemetryDb,
    });
    if (!operatorContained) throw conflict("The recorded controller authority changed, is still leased, or its cleanup is unsettled. Refresh before recording containment.",
      { code: "native_controller_containment_stale" });
  }
  const [run] = await db
    .select()
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.id, decision.runId),
      ),
    );
  const [task] = await db
    .select()
    .from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  const review =
    task?.status === "in_review"
      ? parseIssueExecutionState(task.executionState)
      : null;
  const isCurrentReviewer =
    review?.status === "pending" &&
    review.currentParticipant?.type === "agent" &&
    review.currentParticipant.agentId === run?.agentId;
  const retainedWorkspace = hasRequiredWorkspaceRecovery(run?.resultJson);
  const repairOnly = input.workspaceRepairOnly === true && retainedWorkspace;
  const terminalRepairSource = ["failed", "interrupted", "timed_out", "cancelled"].includes(run?.status ?? "") ||
    (repairOnly && run?.runtimeMode === "legacy" && run.status === "succeeded");
  if (
    (input.workspaceRepairOnly && !retainedWorkspace) ||
    !run ||
    !task ||
    (!repairOnly && (task.assigneeAgentId !== agentId || (run.agentId !== agentId && !isCurrentReviewer))) ||
    (run.nativeIssueId ?? run.contextSnapshot?.issueId) !== issueId ||
    !terminalRepairSource
  ) {
    throw conflict(
      "The recovery source or task owner changed. Inspect the current execution before continuing.",
    );
  }
  if (hasWorkspaceRestoreFailure(run.resultJson) &&
      (!decision.workspaceRepairEvidence || decision.workspaceRepairEvidence.trim().length < 20)) {
    throw conflict("Verify safe workspace staging or repair and record workspaceRepairEvidence before continuing this run.");
  }
  let checkLocalProcesses = !operatorContained;
  if (retainedWorkspace) {
    const leases = await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, run.id),
    ));
    const recovery = run.resultJson!.workspaceRestoreRecovery as { leaseIds?: unknown };
    const retainedIds = recovery.leaseIds;
    // The terminal transaction records the exact source allocations. A release
    // timestamp is written before stop dispatch, so only matching provider
    // acknowledgements can establish that repair will not race active writes.
    if (!Array.isArray(retainedIds) || !retainedIds.length ||
        !retainedIds.every(id => typeof id === "string" && leases.some(lease =>
          lease.id === id && hasRemoteTerminationReceipt(lease))) ||
        leases.some(lease => lease.provider === "local"
          ? !lease.releasedAt || lease.status === "pending_cleanup" || lease.cleanupStatus === "failed"
          : !hasRemoteTerminationReceipt(lease))) {
      throw conflict("The retained workspace environment has not confirmed that it stopped. Wait for cleanup before recording workspace repair.");
    }
    checkLocalProcesses = !operatorContained && leases.some(lease => lease.provider === "local");
  }
  // A retained remote source's PIDs belong to its sandbox, not this server.
  // Its exact lease receipts above replace host-local process probes.
  for (const pid of checkLocalProcesses ? [
    run.processPid,
    run.processGroupId ? -run.processGroupId : null,
  ] : []) {
    if (!pid) continue;
    try {
      process.kill(pid, 0);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ESRCH") continue;
      throw conflict(
        "The previous provider's process ownership cannot be verified.",
      );
    }
    throw conflict(
      "The previous provider is still running. Stop it before continuing.",
    );
  }
  const [coordinator] = await db
    .select()
    .from(nativeRunFinalizations)
    .where(
      and(
        eq(nativeRunFinalizations.companyId, companyId),
        eq(nativeRunFinalizations.runId, run.id),
      ),
    );
  if (coordinator?.leaseOwner || coordinator?.failureDetail?.successorRunId)
    throw conflict(
      "This execution still has a coordinator or a linked continuation. Inspect that run first.",
    );
  const leases = await db
    .select({ id: environmentLeases.id })
    .from(environmentLeases)
    .where(
      and(
        eq(environmentLeases.companyId, companyId),
        eq(environmentLeases.heartbeatRunId, run.id),
        isNull(environmentLeases.releasedAt),
      ),
    )
    .limit(1);
  if (leases.length)
    throw conflict(
      "The previous execution environment has not finished releasing its authority.",
    );
  if (!repairOnly) await buildExecutionContinuation({
    db,
    companyId,
    issueId,
    agentId: agentId!,
    context: { previousRunId: run.id },
    summary: null,
    exposeLowTrustRaw: false,
  });
  return run;
}

/** Durable delivery marker lives on the existing source-scoped recovery action. */
export async function markExecutionReconciliation(
  db: Db,
  action: Pick<
    typeof issueRecoveryActions.$inferSelect,
    "companyId" | "id" | "evidence" | "sourceIssueId"
  >,
  decision: ExecutionReconciliation,
  actorId: string,
  deliveryOwner?: { kind: "chat_failed_run_retry"; actionId: string },
  options?: { workspaceRepairOnly?: boolean; controllerContainmentOnly?: boolean },
) {
  // Reconciling a turn's effects (even with a free-text file note) cannot
  // certify or set aside the original SSH writer and its conversation.
  if (action.evidence.sshWorkspaceRepair) {
    throw conflict("The stopped SSH workspace still needs repair. Your saved messages remain on hold.");
  }
  if (options?.controllerContainmentOnly && (!decision.controllerStopped || !decision.controllerAuthorityDigest || deliveryOwner))
    throw conflict("Controller containment records no automatic continuation.");
  if (options?.workspaceRepairOnly && (deliveryOwner || !hasRequiredWorkspaceRecovery(action.evidence))) {
    throw conflict("Workspace repair must target the retained source without a continuation owner.");
  }
  if (deliveryOwner) {
    const [retry] = await db
      .select()
      .from(chatActions)
      .where(
        and(
          eq(chatActions.companyId, action.companyId),
          eq(chatActions.id, deliveryOwner.actionId),
        ),
      );
    if (
      deliveryOwner.kind !== "chat_failed_run_retry" ||
      !retry ||
      retry.kind !== "failed_run_retry" ||
      !["issued", "processing", "processed"].includes(retry.status) ||
      retry.payload.version !== 1 ||
      retry.payload.failedRunId !== decision.runId ||
      retry.payload.issueId !== action.sourceIssueId
    ) {
      throw conflict("The authorized chat retry owner is no longer valid.");
    }
  }
  await db.transaction(async tx => {
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionReplacement);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
    await tx
      .update(nativeRunFinalizations)
      .set({
        failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ replacementDenied: "operator_reconciled" })}::jsonb`,
      })
      .where(
        and(
          eq(nativeRunFinalizations.companyId, action.companyId),
          eq(nativeRunFinalizations.runId, decision.runId),
        ),
      );
    const [source] = await tx
      .update(issueRecoveryActions)
      .set({
        evidence: {
          ...action.evidence,
          automaticRecovery: undefined,
          executionReconciliation: {
            ...decision,
            // Only this validated operator decision can authorize its own
            // successor, not a file settlement on the same run.
            ...(!options?.workspaceRepairOnly && !options?.controllerContainmentOnly && !deliveryOwner
              ? { operatorActionId: action.id } : {}),
            actorId,
            recordedAt: new Date().toISOString(),
          },
          continuationDelivery: options?.workspaceRepairOnly || options?.controllerContainmentOnly ? "not_requested" : deliveryOwner ? "delegated" : "pending",
          ...(deliveryOwner ? { continuationDeliveryOwner: deliveryOwner } : {}),
        },
      })
      .where(
        and(
          eq(issueRecoveryActions.companyId, action.companyId),
          eq(issueRecoveryActions.id, action.id),
        ),
      ).returning({
        cause: issueRecoveryActions.cause,
        fingerprint: issueRecoveryActions.fingerprint,
        kind: issueRecoveryActions.kind,
        evidence: issueRecoveryActions.evidence,
      });
    if (options?.controllerContainmentOnly) {
      // A Retry clicked before the operator reviewed the effects must not turn
      // into an automatic replay after containment. Retain only that exact,
      // unadmitted source receipt as skipped; newer/accepted intents are untouched.
      await tx.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date(), updatedAt: new Date(),
        error: "controller_containment_requires_new_retry" }).where(and(
        eq(agentWakeupRequests.companyId, action.companyId), isNull(agentWakeupRequests.runId),
        inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${action.sourceIssueId}`,
        sql`${agentWakeupRequests.payload}->'taskRetry'->>'schema' = 'paperclip.task-retry.v1'`,
        sql`${agentWakeupRequests.payload}->'taskRetry'->>'sourceRunId' = ${decision.runId}`,
      ));
      return;
    }
    if (
      !source || options?.workspaceRepairOnly ||
      source.cause !== "legacy_execution_requires_reconciliation" ||
      source.fingerprint !== `legacy-execution:${decision.runId}` ||
      ["workspaceRestoreFailure", "workspaceRestoreRecovery", "systemRecovery"].some(key => key in source.evidence)
    ) return;
    const now = new Date();
    const siblings = await tx.update(issueRecoveryActions).set({
      status: "resolved", outcome: "cancelled", resolvedAt: now, updatedAt: now,
      wakePolicy: null, monitorPolicy: null,
      resolutionNote: "The same source execution was reconciled through another recovery action.",
      evidence: sql`(${issueRecoveryActions.evidence} - 'automaticRecovery') || ${JSON.stringify({
        executionReconciliation: { ...decision, actorId, recordedAt: now.toISOString() },
        continuationDelivery: "invalidated",
        coalescedIntoRecoveryActionId: action.id,
      })}::jsonb`,
    }).where(and(
      eq(issueRecoveryActions.companyId, action.companyId),
      eq(issueRecoveryActions.sourceIssueId, action.sourceIssueId),
      not(eq(issueRecoveryActions.id, action.id)),
      eq(issueRecoveryActions.kind, source.kind),
      eq(issueRecoveryActions.cause, source.cause),
      eq(issueRecoveryActions.fingerprint, source.fingerprint),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${decision.runId}`,
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
      sql`not (${issueRecoveryActions.evidence} ?| array['executionReconciliation', 'workspaceRestoreFailure', 'workspaceRestoreRecovery', 'systemRecovery'])`,
    )).returning({ id: issueRecoveryActions.id });
    if (siblings.length) await persistActivity(tx as unknown as Db, {
      companyId: action.companyId, actorType: "user", actorId,
      action: "issue.recovery_action_resolved", entityType: "issue", entityId: action.sourceIssueId,
      details: { reason: "same_source_execution_reconciled", recoveryActionId: action.id,
        coalescedRecoveryActionIds: siblings.map(sibling => sibling.id), runId: decision.runId },
    });
  });
}

export async function deliverReconciledExecutions(
  db: Db,
  wake: ReturnType<typeof import("./heartbeat.js").heartbeatService>["wakeup"],
) {
  if (isReattachPhaseActive()) return;
  const recoveryReasons = [...RECOVERY_WAKE_REASONS];
  const sourceRun = alias(heartbeatRuns, "continuation_source_run");
  const seenActionIds = new Set<string>();
  const seenAgentIds: Record<ContinuationClass, Set<string>> = { fresh: new Set(), backlog: new Set() };
  const admittedByCompany = new Map<string, number>();
  let companyLimit = RECOVERY_CONTINUATIONS_PER_COMPANY_PER_PASS;
  const fullCompanies = () => [...admittedByCompany].flatMap(([companyId, count]) =>
    count >= companyLimit ? [companyId] : []);
  const heldSince = sql`coalesce(${issueRecoveryActions.evidence}#>>'{freshContinuation,recordedAt}', ${issueRecoveryActions.resolvedAt}::text, ${issueRecoveryActions.updatedAt}::text)::timestamptz`;
  const attemptedAt = sql`(${issueRecoveryActions.evidence}->>'continuationDeliveryAttemptedAt')::timestamptz`;
  const freshSource = () => sql`coalesce(${sourceRun.finishedAt} > ${new Date(Date.now() - RECOVERY_BACKLOG_AGE_MS).toISOString()}::timestamptz, false)`;
  const readPendingPage = async (kind: ContinuationClass) => {
    const companies = fullCompanies();
    const seenAgents = seenAgentIds[kind];
    const heldBound = new Date(Date.now() - RECOVERY_CONTINUATION_MAX_HOLD_MS).toISOString();
    const pastBound = sql`${heldSince} <= ${heldBound}::timestamptz`;
    const overdueTurn = sql`case when ${pastBound} then greatest(${heldSince}, ${attemptedAt}) end`;
    const priority = kind === "fresh" ? [
      sql`${attemptedAt} asc nulls first`,
      sql`${sourceRun.finishedAt} desc`,
      sql`${issueRecoveryActions.updatedAt} asc`,
    ] : [
      sql`${pastBound} desc`,
      sql`${overdueTurn} asc nulls last`,
      sql`${attemptedAt} asc nulls first`,
      sql`${sourceRun.finishedAt} desc nulls last`,
      sql`${issueRecoveryActions.updatedAt} asc`,
    ];
    const candidates = db
      .select({
        id: issueRecoveryActions.id,
        pastBound: sql<boolean>`${pastBound}`.as("past_bound"),
        heldAt: sql<Date | null>`${overdueTurn}`.as("held_at"),
        sourceFinishedAt: sql<Date | null>`${sourceRun.finishedAt}`.as("source_finished_at"),
        attemptedAt: sql<Date | null>`${attemptedAt}`.as("attempted_at"),
        actionUpdatedAt: sql<Date>`${issueRecoveryActions.updatedAt}`.as("action_updated_at"),
        agentRank: sql<number>`row_number() over (
          partition by coalesce(${issueRecoveryActions.returnOwnerAgentId}::text, ${issueRecoveryActions.id}::text)
          order by ${sql.join(priority, sql`, `)})`
          .as("agent_rank"),
      })
      .from(issueRecoveryActions)
      .leftJoin(sourceRun, and(
        eq(sourceRun.companyId, issueRecoveryActions.companyId),
        sql`${sourceRun.id}::text = ${issueRecoveryActions.evidence}#>>'{executionReconciliation,runId}'`,
      ))
      .where(
        and(
          sql`${issueRecoveryActions.status} = 'resolved'`,
          sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
          continuationDeliveryDue(new Date()),
          seenActionIds.size ? not(inArray(issueRecoveryActions.id, [...seenActionIds])) : undefined,
          seenAgents.size ? sql`coalesce(${issueRecoveryActions.returnOwnerAgentId}::text, '') <> all(${sql.param([...seenAgents])}::text[])` : undefined,
          companies.length ? not(inArray(issueRecoveryActions.companyId, companies)) : undefined,
          kind === "fresh" ? freshSource() : sql`not ${freshSource()}`,
          kind === "fresh" ? undefined : sql`(${pastBound} or not exists (select 1 from ${heartbeatRuns} queued_recovery
            where queued_recovery.company_id = ${issueRecoveryActions.companyId}
              and queued_recovery.agent_id = ${issueRecoveryActions.returnOwnerAgentId}
              and queued_recovery.status = 'queued'
              and queued_recovery.context_snapshot->>'recoveryActionId' is distinct from ${issueRecoveryActions.id}::text
              and queued_recovery.context_snapshot->>'wakeReason' in (${sql.join(recoveryReasons.map(reason => sql`${reason}`), sql`, `)})))`,
        ),
      )
      .as("continuation_candidates");
    const rows = await db
      .select({ action: issueRecoveryActions })
      .from(candidates)
      .innerJoin(issueRecoveryActions, eq(issueRecoveryActions.id, candidates.id))
      .where(eq(candidates.agentRank, 1))
      .orderBy(...(kind === "fresh" ? [
        sql`${candidates.attemptedAt} asc nulls first`,
        sql`${candidates.sourceFinishedAt} desc`,
        sql`${candidates.actionUpdatedAt} asc`,
      ] : [
        sql`${candidates.pastBound} desc`,
        sql`${candidates.heldAt} asc nulls last`,
        sql`${candidates.attemptedAt} asc nulls first`,
        sql`${candidates.sourceFinishedAt} desc nulls last`,
        sql`${candidates.actionUpdatedAt} asc`,
      ]))
      .limit(25);
    return rows.map(row => row.action);
  };
  const deferRefusedContinuation = (action: typeof issueRecoveryActions.$inferSelect) => recordContinuationDeliveryAttempt(db, action);
  const agentHasRoom = async (action: typeof issueRecoveryActions.$inferSelect, agentId: string, kind: ContinuationClass) => {
    if ((admittedByCompany.get(action.companyId) ?? 0) >= companyLimit) return false;
    // A few at a time per agent, fresh or not: the rest waits here, durably,
    // until a queued recovery run starts or is dropped.
    if (await agentRecoveryQueueIsFull(db, action.companyId, agentId)) return false;
    if (kind === "fresh") return true;
    const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, action.companyId), eq(agents.id, agentId)));
    if (!agent) return true;
    const [queued] = await db.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, action.companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued")));
    if (Number(queued?.count ?? 0) < parseHeartbeatPolicy(agent).maxConcurrentRuns) return true;
    return Date.now() - recoveryContinuationHeldSince(action) >= RECOVERY_CONTINUATION_MAX_HOLD_MS;
  };
  const cap = RECOVERY_CONTINUATIONS_PER_COMPANY_PER_PASS;
  const phases: Array<[ContinuationClass, number]> = [
    ["fresh", cap - RECOVERY_CONTINUATION_BACKLOG_SHARE_PER_PASS], ["backlog", cap], ["fresh", cap]];
  for (let page = 0; page < RECOVERY_CONTINUATION_PAGES_PER_PASS * phases.length; page += 1) {
    const phase = Math.floor(page / RECOVERY_CONTINUATION_PAGES_PER_PASS);
    const [kind, limit] = phases[phase]!;
    companyLimit = limit;
    const seenAgents = seenAgentIds[kind];
    const pending = await readPendingPage(kind);
    if (!pending.length) {
      page = (phase + 1) * RECOVERY_CONTINUATION_PAGES_PER_PASS - 1;
      continue;
    }
    for (const action of pending) {
      if ((admittedByCompany.get(action.companyId) ?? 0) >= companyLimit) continue;
      seenActionIds.add(action.id);
      let releasePace: (() => void) | null = null;
      if (action.returnOwnerAgentId && seenAgents.has(action.returnOwnerAgentId)) continue;
      try {
        const decision = action.evidence.executionReconciliation as
          ExecutionReconciliation | undefined;
        if (!decision || !action.returnOwnerAgentId) continue;
        const pendingDecision = and(
          eq(issueRecoveryActions.companyId, action.companyId),
          eq(issueRecoveryActions.id, action.id),
          eq(issueRecoveryActions.status, "resolved"),
          sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`,
          sql`${issueRecoveryActions.evidence}->'executionReconciliation' = ${JSON.stringify(decision)}::jsonb`,
        );
        const [task] = await db
          .select()
          .from(issues)
          .where(
            and(
              eq(issues.companyId, action.companyId),
              eq(issues.id, action.sourceIssueId),
            ),
          );
        if (
          !task ||
          task.assigneeAgentId !== action.returnOwnerAgentId ||
          ["done", "cancelled"].includes(task.status)
        ) {
          await db
            .update(issueRecoveryActions)
            .set({
              evidence: sql`${issueRecoveryActions.evidence} || '{"continuationDelivery":"invalidated"}'::jsonb`,
            })
            .where(pendingDecision);
          await settleCoalescedFreshContinuationHolds(db, { companyId: action.companyId, primaryId: action.id, delivery: "invalidated" });
          continue;
        }
        // A fresh continuation is the task's next run only while nothing else
        // started one: a person's Retry or saved input that ran since it was
        // recorded already continues the task, so it is never a second run.
        // A run stood down before any work (a dispatch refusal or a
        // pre-dispatch resource wait) never continued it.
        const fresh = action.evidence.freshContinuation as { recordedAt?: unknown; refusedBackup?: boolean } | undefined;
        if (fresh && typeof fresh.recordedAt === "string") {
          const [newer] = await db.select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
            eq(heartbeatRuns.companyId, action.companyId), sql`${heartbeatRuns.id}::text <> ${decision.runId}`,
            or(eq(heartbeatRuns.nativeIssueId, task.id), eq(heartbeatRuns.issueId, task.id),
              sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task.id}::text`),
            sql`not ${endedBeforeStartingWorkSql("heartbeat_runs")}`,
            sql`${heartbeatRuns.createdAt} >= ${fresh.recordedAt}::timestamptz`)).limit(1);
          if (newer) {
            await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(
              { continuationDelivery: "delivered", continuationRunId: newer.id, continuationSupersededByRun: true })}::jsonb` })
              .where(pendingDecision);
            await settleCoalescedFreshContinuationHolds(db, { companyId: action.companyId, primaryId: action.id,
              delivery: "delivered", continuationRunId: newer.id });
            if (newer.contextSnapshot?.recoveryActionId === action.id)
              await db.transaction(async tx => {
                await tx.execute(sql`select id from issues where company_id = ${action.companyId} and id = ${task.id} for update`);
                await foldWaitingRetriesIntoContinuation(tx as unknown as Db, { companyId: action.companyId, issueId: task.id, runId: newer.id,
                  sourceRunId: decision.runId });
              });
            continue;
          }
        }
        if (await deferForUnwakeableAssignee(db, action)) { seenAgents.add(action.returnOwnerAgentId); continue; }
        // A pause or capacity wait also counts as an attempt. Only skip a repeat
        // offer if admission already recorded this action's dependency refusal.
        if (action.evidence.continuationDeliveryAttemptedAt) {
          const readiness = await listIssueDependencyReadinessMap(db, action.companyId, [task.id]);
          if (!readiness.get(task.id)?.isDependencyReady) {
            const [refusal] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
              eq(agentWakeupRequests.companyId, action.companyId),
              eq(agentWakeupRequests.agentId, action.returnOwnerAgentId),
              eq(agentWakeupRequests.status, "skipped"),
              eq(agentWakeupRequests.reason, "issue_dependencies_blocked"),
              sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`,
              sql`${agentWakeupRequests.payload}->>'recoveryActionId' = ${action.id}`,
            )).limit(1);
            if (refusal) {
              await deferRefusedContinuation(action);
              continue;
            }
          }
        }
        if (!await agentHasRoom(action, action.returnOwnerAgentId, kind)) {
          seenAgents.add(action.returnOwnerAgentId);
          continue;
        }
        // A retry owns the predecessor's unanswered input, not its sealed receipt.
        const [retried] = await db.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, action.companyId), eq(heartbeatRuns.id, decision.runId),
          eq(heartbeatRuns.agentId, action.returnOwnerAgentId),
          sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
            ${heartbeatRuns.contextSnapshot}->>'issueId') = ${task.id}`,
          task.conversationAgentId ? sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration'
            = ${String(task.conversationSessionGeneration)}` : undefined,
        ));
        // Revalidate a previously recorded automatic continuation as well.
        // A separate operator reconciliation has its own authority.
        if (retried && await refuseCapRetry(db, retried, action.id)) {
          await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
            continuationDelivery: "invalidated", continuationInvalidatedReason: CAP_START_REFUSED })}::jsonb` }).where(pendingDecision);
          await settleCoalescedFreshContinuationHolds(db, { companyId: action.companyId, primaryId: action.id, delivery: "invalidated" });
          continue;
        }
        const result = parseObject(retried?.resultJson);
        const answered = new Set(Object.values(parseObject(result.continuousReplies)).flatMap(reply => {
          const ids = parseObject(reply).questionCommentIds;
          return Array.isArray(ids) ? ids : [];
        }));
        const returned = parseObject(result.personStop).returned;
        const settled = new Set([...answered, ...(Array.isArray(returned) ? returned : [])]);
        const wakeId = retried?.contextSnapshot?.wakeCommentId;
        const inherited = parseObject(result.continuedSessionInput);
        const inheritedIds = inherited.runId === retried?.id && inherited.sessionId === retried?.nativeSessionId && Array.isArray(inherited.commentIds)
          ? inherited.commentIds.filter((id): id is string => typeof id === "string") : [];
        const owedIds = [...new Set([
          ...queuedCommentIdsFromRunContext(retried?.contextSnapshot),
          ...(typeof wakeId === "string" ? [wakeId] : []),
          ...(retried ? readFirstTurnQueuedInputReceipt(retried)?.commentIds ?? [] : []),
          ...Object.entries(parseObject(result.queuedSteeringAcknowledgements))
            .filter(([, receipt]) => parseObject(receipt).status === "acknowledged").map(([id]) => id),
          ...inheritedIds,
        ])].filter(id => !settled.has(id));
        const uuids = owedIds.filter(id => UUID.test(id));
        const cardIds = new Set(uuids.length ? (await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
          eq(issueThreadInteractions.companyId, action.companyId), eq(issueThreadInteractions.issueId, task.id),
          inArray(issueThreadInteractions.id, uuids)))).map(row => row.id) : []);
        const inputIds = owedIds.filter(id => !cardIds.has(id));
        const now = new Date();
        const pluginRpcBackoff = await evaluatePluginRpcRecoveryBackoff(db, {
          companyId: action.companyId,
          issueId: task.id,
          sourceRunId: decision.runId,
          now,
        });
        if (pluginRpcBackoff.kind === "backoff") {
          await deferContinuationDelivery(db, action, pluginRpcBackoff.retryAt, now);
          continue;
        }
        // A previous release recorded a keep without the writer. Bind it once
        // under the task lock, or hand it back instead of silently dropping it.
        const legacyKeep = pluginRpcBackoff.kind !== "stop" && freshContinuationKeepsSession(action.evidence)
          && !requiresCrashResume(action.evidence) && !restartOwnsKeep(action.evidence) && !Object.hasOwn(parseObject(fresh), "preTurnWriter");
        if (pluginRpcBackoff.kind === "stop" || legacyKeep) {
          const stopNote = pluginRpcBackoff.kind !== "stop"
            ? "The saved conversation could not be verified after the update. Check the task and send a new message to continue."
            : pluginRpcBackoff.reason === "non_retryable_plugin_rpc"
              ? "Automatic retry stopped because the plugin Runner operation failed with a non-retryable error. Inspect the plugin environment before retrying."
              : `Automatic retry stopped after ${pluginRpcBackoff.consecutiveFailures} consecutive plugin Runner RPC failures. Inspect the plugin environment before retrying.`;
          const reason = pluginRpcBackoff.kind === "stop" ? pluginRpcBackoff.reason : "saved_session_unverified";
          const upgraded = await db.transaction(async (tx) => {
            const [currentTask] = await tx
              .select()
              .from(issues)
              .where(and(eq(issues.companyId, action.companyId), eq(issues.id, task.id)))
              .for("update");
            const ownsTask =
              currentTask != null &&
              currentTask.assigneeAgentId === action.returnOwnerAgentId &&
              !(legacyKeep && currentTask.status === "in_review") &&
              !["done", "cancelled"].includes(currentTask.status) &&
              (!currentTask.executionRunId || currentTask.executionRunId === decision.runId) &&
              (!currentTask.checkoutRunId || currentTask.checkoutRunId === decision.runId);
            const pending = legacyKeep ? and(pendingDecision,
              sql`${issueRecoveryActions.evidence}->'freshContinuation' = ${JSON.stringify(fresh)}::jsonb`) : pendingDecision;
            if (legacyKeep && ownsTask && retried && parseObject(fresh).schema === FRESH_CONTINUATION_SCHEMA
                && parseObject(fresh).sourceRunId === decision.runId && parseObject(fresh).delivery === "recorded") {
              const writer = await legacyPreTurnWriter(tx, { companyId: action.companyId, issueId: task.id,
                agentId: retried.agentId, runId: decision.runId });
              if (writer) {
                const [bound] = await tx.update(issueRecoveryActions).set({ updatedAt: now,
                  evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{freshContinuation,preTurnWriter}', ${JSON.stringify(writer)}::jsonb)`,
                }).where(pending).returning({ id: issueRecoveryActions.id });
                return Boolean(bound);
              }
            }
            const [updated] = await tx
              .update(issueRecoveryActions)
              .set({
                outcome: ownsTask ? "blocked" : "cancelled",
                updatedAt: now,
                nextAction: stopNote,
                resolutionNote: stopNote,
                evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
                  continuationDelivery: ownsTask ? "exhausted" : "invalidated",
                  ...(pluginRpcBackoff.kind === "stop" ? { pluginRpcRecoveryStopped: {
                    reason,
                    consecutiveFailures: pluginRpcBackoff.consecutiveFailures,
                    maxAttempts: pluginRpcBackoff.maxAttempts,
                    ...(pluginRpcBackoff.pluginTaskError
                      ? { pluginTaskError: pluginRpcBackoff.pluginTaskError }
                      : {}),
                    recordedAt: now.toISOString(),
                  } } : { continuationInvalidatedReason: reason }),
                })}::jsonb`,
              })
              .where(pending)
              .returning({ id: issueRecoveryActions.id });
            if (!updated) return;
            await settleCoalescedFreshContinuationHolds(tx as unknown as Db, {
              companyId: action.companyId,
              primaryId: action.id,
              delivery: "invalidated",
            });
            if (ownsTask && currentTask.status !== "blocked") {
              await notifyNativeStatusReassessment(tx, { companyId: action.companyId, issueId: currentTask.id });
              await notifyChatResponseAvailability(tx, { companyId: action.companyId, issueId: currentTask.id });
              await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
              await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
              await notifyRoutineExecutionStatus(tx, currentTask.id, action.companyId);
              const [projected] = await tx
                .update(issues)
                .set({
                  status: "blocked",
                  executionRunId: null,
                  checkoutRunId: null,
                  updatedAt: now,
                })
                .where(and(eq(issues.companyId, action.companyId), eq(issues.id, currentTask.id)))
                .returning();
              if (projected) await emitSystemTaskBlockedAfterCommit(tx, projected, currentTask.status);
            }
            await notifyExecutionRunWork(tx, { companyId: action.companyId, runId: decision.runId });
            await persistActivity(tx as unknown as Db, {
              companyId: action.companyId,
              actorType: "system",
              actorId: "execution-recovery",
              action: "issue.execution_recovery_settled",
              entityType: "issue",
              entityId: task.id,
              runId: decision.runId,
              details: {
                recoveryActionId: action.id,
                outcome: ownsTask ? "blocked" : "cancelled",
                reason,
                ...(pluginRpcBackoff.kind === "stop" ? { consecutiveFailures: pluginRpcBackoff.consecutiveFailures } : {}),
              },
            });
          });
          if (!upgraded) continue;
        }
        const pace = await followsFailedSameRunRetry(db, action.companyId, decision.runId)
          && !await personInputAwaitsContinuation(db, { companyId: action.companyId, issueId: task.id,
            agentId: action.returnOwnerAgentId, sourceRunId: decision.runId })
          ? automaticFollowUpPacing(db).reserve(new Date()) : null;
        if (pace?.heldUntil) { await deferContinuationDelivery(db, action, pace.heldUntil); continue; }
        releasePace = pace?.release ?? null;
        const slot = await reserveAutomaticRunCreation(db, action.companyId, { issueId: task.id, sourceRunId: decision.runId });
        if (slot.heldUntil) { releasePace?.(); await deferRefusedContinuation(action); continue; }
        const run = await wake(action.returnOwnerAgentId, {
          source: "automation",
          triggerDetail: "system",
          reason: "issue_recovery_action_restored",
          idempotencyKey: `execution-reconciliation:${action.id}`,
          payload: withQueuedCommentIdsInWakePayload({ issueId: task.id, recoveryActionId: action.id }, inputIds),
          requestedByActorType: "system",
          requestedByActorId: "execution-recovery",
          contextSnapshot: withQueuedCommentIdsInRunContext({
            issueId: task.id,
            taskId: task.id,
            recoveryActionId: action.id,
            previousRunId: decision.runId,
            retryOfRunId: decision.runId,
            // A continuation of a run that ran no turn of the task's session resumes it; any other starts fresh.
            ...(freshContinuationKeepsSession(action.evidence) ? {} : freshAfterUnfinishedRun({})), // Fork: nobody asked for it.
            ...(fresh?.refusedBackup ? { refusedBackupSourceRunId: decision.runId } : {}),
            wakeReason: "issue_recovery_action_restored",
            source: "execution.reconciled",
            ...((action.evidence.freshContinuation as { isolation?: unknown } | undefined)?.isolation === "fresh_isolated_workspace"
              ? { freshContinuationIsolation: action.id } : {}),
            // Fork: hand on the count of starts after the tool-call limit, so a crash between them grants no further ones.
            ...(retried && executionRetryAttemptCount(retried, NATIVE_TOOL_CALL_LIMIT_CODE) > 0
              ? { executionRetryAccounting: executionRetryAccounting(retried) } : {}),
          }, inputIds),
        }).catch(async error => { await slot.release(); throw error; });
        seenAgents.add(action.returnOwnerAgentId);
        if (!run) {
          releasePace?.();
          await slot.release();
          await deferRefusedContinuation(action);
          continue;
        }
        releasePace = null;
        admittedByCompany.set(action.companyId, (admittedByCompany.get(action.companyId) ?? 0) + 1);
        await db.transaction(async (tx) => {
          await tx
            .update(heartbeatRuns)
            .set({ retryOfRunId: decision.runId })
            .where(
              and(
                eq(heartbeatRuns.companyId, action.companyId),
                eq(heartbeatRuns.id, run.id),
                eq(heartbeatRuns.agentId, action.returnOwnerAgentId!),
                sql`${heartbeatRuns.contextSnapshot}->>'recoveryActionId' = ${action.id}`,
                sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${decision.runId}`,
              ),
            );
          await tx
            .update(issueRecoveryActions)
            .set({
              evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(
                {
                  continuationDelivery: "delivered",
                  continuationRunId: run.id,
                },
              )}::jsonb`,
            })
            .where(pendingDecision);
          await settleCoalescedFreshContinuationHolds(tx as unknown as Db, { companyId: action.companyId, primaryId: action.id,
            delivery: "delivered", continuationRunId: run.id });
          if (fresh)
            await foldWaitingRetriesIntoContinuation(tx as unknown as Db, { companyId: action.companyId, issueId: task.id, runId: run.id,
              sourceRunId: decision.runId });
        });
      } catch (error) {
        releasePace?.();
        if (action.returnOwnerAgentId) seenAgents.add(action.returnOwnerAgentId);
        await deferRefusedContinuation(action).catch(() => undefined);
        logger.warn(
          { recoveryActionId: action.id, issueId: action.sourceIssueId, ...refusalReason(error) },
          "Reconciled execution continuation remains pending for retry",
        );
      }
    }
  }
}

function refusalReason(error: unknown): { refusalType: string; refusalCode: string | null } {
  const cause = error instanceof Error && error.cause instanceof Error ? error.cause : error;
  const details = error instanceof HttpError ? error.details as { code?: unknown } | undefined : undefined;
  const code = details?.code ?? (cause as { code?: unknown } | null)?.code;
  return { refusalType: cause instanceof Error ? cause.constructor.name : typeof cause, refusalCode: typeof code === "string" ? code : null };
}

type ContinuationClass = "fresh" | "backlog";

const supersedingWorkspaceHold = alias(issueRecoveryActions, "superseding_workspace_hold");

function supersedingNativeWorkspaceHold(db: Db, input: {
  companyId: string | typeof heartbeatRuns.companyId;
  issueId: string | typeof issueRecoveryActions.sourceIssueId;
  runId: string | typeof heartbeatRuns.id;
}) {
  return db.select({ id: supersedingWorkspaceHold.id }).from(supersedingWorkspaceHold).where(and(
    eq(supersedingWorkspaceHold.companyId, input.companyId),
    eq(supersedingWorkspaceHold.sourceIssueId, input.issueId),
    eq(supersedingWorkspaceHold.status, "resolved"),
    eq(supersedingWorkspaceHold.cause, "native_continuation_requires_reconciliation"),
    sql`${supersedingWorkspaceHold.evidence}->>'runId' = ${input.runId}::text`,
    sql`${supersedingWorkspaceHold.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
    sql`${supersedingWorkspaceHold.evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'`,
  ));
}

export function unresolvedExecutionDispositions(db: Db, limit: number, now = new Date()) {
  return db
    .select({ action: issueRecoveryActions })
    .from(issueRecoveryActions)
    .innerJoin(
      heartbeatRuns,
      and(
        eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
        eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)),
        or(
          eq(heartbeatRuns.nativeIssueId, issueRecoveryActions.sourceIssueId),
          and(isNull(heartbeatRuns.nativeIssueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text`),
        ),
      ),
    )
    .leftJoin(
      nativeRunFinalizations,
      and(
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
        eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      ),
    )
    .where(
      and(
        not(conversationRecoveryActionPredicate()!),
        not(boardHeldReviewStopCondition()), // Fork: the board has it until the proof of the stop or the task's end.
        // Saved-work recovery owns its hold until the save is complete. After that this pass decides the hold when
        // that leaves a route (the same rule the pass applies under its locks): the task's owner continues from the
        // saved work. Any other completed save stays with its owner and is not selected, so it never takes a place in
        // the batch or schedules the pass again.
        sql`(not (${issueRecoveryActions.evidence} ? 'systemRecovery')
          or (${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'
            and ${issueRecoveryActions.evidence}->'freshContinuation' is null
            and ((${issueRecoveryActions.returnOwnerAgentId} is not null
                and not (${heartbeatRuns.status} = 'cancelled' and coalesce(${heartbeatRuns.errorCode}, '') = 'github_review_superseded')
                and exists (select 1 from issues held_task
                where held_task.company_id = ${issueRecoveryActions.companyId} and held_task.id = ${issueRecoveryActions.sourceIssueId}
                  and held_task.assignee_agent_id = ${issueRecoveryActions.returnOwnerAgentId}
                  and held_task.status not in ('done', 'cancelled')
                  and (held_task.execution_run_id is null or held_task.execution_run_id = ${heartbeatRuns.id})
                  and (held_task.checkout_run_id is null or held_task.checkout_run_id = ${heartbeatRuns.id}))
                and not ${laterTaskRunFollowsSql()}))))`,
        sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
        eq(issueRecoveryActions.kind, "active_run_watchdog"),
        // Fork: a stalled run's hold waits for a person. Settled here, it would leave a Blocked task that nothing explains or continues.
        notInArray(issueRecoveryActions.cause, [...STALL_HOLD_CAUSES]),
        // A fresh continuation that backed off is checked again when due.
        freshContinuationCheckDue(now),
        or(inArray(issueRecoveryActions.cause, [...EXECUTION_RECONCILIATION_CAUSES]), and(
          eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativePhase, "terminal_failure"),
          eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.nextAttemptAt),
          sql`${issueRecoveryActions.wakePolicy}->>'kind' = 'resume_native_run'`,
          sql`${issueRecoveryActions.wakePolicy}->>'runId' = ${heartbeatRuns.id}::text`,
          exists(supersedingNativeWorkspaceHold(db, { companyId: heartbeatRuns.companyId,
            issueId: issueRecoveryActions.sourceIssueId, runId: heartbeatRuns.id })),
        ), nativeInterruptionHold()),
        inArray(heartbeatRuns.status, [
          "failed",
          "timed_out",
          "interrupted",
          "cancelled",
        ]),
        isNull(nativeRunFinalizations.leaseOwner),
        isNull(nativeRunFinalizations.resultId),
        or(
          isNull(nativeRunFinalizations.runId),
          eq(nativeRunFinalizations.phase, "terminal_failure"),
        ),
        sql`coalesce(${nativeRunFinalizations.failureDetail}->>'successorRunId', '') = ''`,
        sql`(${heartbeatRuns.runtimeMode} <> 'native' or coalesce(${nativeRunFinalizations.failureCode}, '') <> 'native_provider_terminal_failed'
        or coalesce(${nativeRunFinalizations.failureDetail}->>'replacementDenied', '') <> '')`,
      ),
    )
    .limit(limit);
}

function recoveryStillCurrent(task: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  action: typeof issueRecoveryActions.$inferSelect) {
  return !isSupersededConversationRun(task, run) && !isSupersededGitHubReviewRun(run) &&
    action.returnOwnerAgentId !== null && task.assigneeAgentId === action.returnOwnerAgentId &&
    !["done", "cancelled"].includes(task.status) &&
    (!task.executionRunId || task.executionRunId === run.id) && (!task.checkoutRunId || task.checkoutRunId === run.id);
}

/** Fork: what the board reads when the stop of a superseded review was not proven within the bound. */
const REVIEW_STOP_UNCONFIRMED = "The older review's end could not be confirmed. Retry starts the newest one as soon as it is.";

/** The task can change while the system waits. Fork: a check that the hourly back-off set before the bound comes first,
 * because it can still continue the task without a person. No later check postpones the handoff again. */
export async function handOffAgedNativeTerminalHolds(db: Db, now: Date) {
  // Fork: a superseded review's hold too, but this timer never clears that one. Only the proof of its stop does.
  const due = and(timedNativeTerminalHoldCondition(),
    sql`${nativeTerminalHoldBoundFromSql()}
      <= ${new Date(now.getTime() - NATIVE_TERMINAL_HOLD_HANDOFF_MS).toISOString()}::timestamptz`);
  const candidates = await db.select({ id: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId,
    sourceIssueId: issueRecoveryActions.sourceIssueId, runId: canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`) })
    .from(issueRecoveryActions).where(due);
  for (const { id, companyId, sourceIssueId, runId } of candidates) {
    if (!runId) continue;
    await db.transaction(async tx => {
      // Match the disposition pass's lock order. A competing settlement or adoption wins before the last read.
      const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, sourceIssueId))).for("update");
      // The committer locks the coordinator before the issue. Never wait for it here.
      // runId is the primary key. A plain read distinguishes a skipped row (defer)
      // from a run that never had a coordinator (the ordinary handoff still applies).
      const coordinatorKey = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
      const [coordinator] = await tx.select({ phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner,
        runOnly: runOnlyCancellationCondition(tx as unknown as Db) }).from(nativeRunFinalizations)
        .where(coordinatorKey).for("update", { skipLocked: true });
      if (!coordinator && (await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(coordinatorKey)).length) return;
      const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
      const [held] = await tx.select({ action: issueRecoveryActions, handOffAt: nativeTerminalHoldHandOffAtSql() })
        .from(issueRecoveryActions).where(and(due, eq(issueRecoveryActions.id, id),
        eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, sourceIssueId),
        sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`)).for("update");
      const action = held?.action;
      if (!task || !run || !action || (run.nativeIssueId ?? run.contextSnapshot?.issueId) !== task.id) return;
      if (action.evidence[AWAITS_REVIEW_STOP_KEY] === true) {
        // Open again if the recovery pass closed it: the board is only shown open actions.
        await tx.update(issueRecoveryActions).set({ ownerType: "board", status: "active", outcome: null, resolvedAt: null,
          resolutionNote: null, nextAction: REVIEW_STOP_UNCONFIRMED, updatedAt: now })
          .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, id)));
        await notifyIssueGraphRecovery(tx, { companyId, issueId: sourceIssueId });
        await logRecoveryAssignment(tx, { ...action, ownerType: "board" }, action, "recovery_time_bound");
        return;
      }
      if (coordinator?.phase === "committed" && !coordinator.runOnly) {
        if (!coordinator.leaseOwner) await settleLockedCommittedHold(tx as unknown as Db, task, run, action, now);
        return;
      }
      if (!recoveryStillCurrent(task, run, action)) {
        const sourceTerminal = ["done", "cancelled"].includes(task.status);
        const settled = await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId, sourceIssueId, actionId: id,
          status: "resolved", outcome: "cancelled", sourceTerminal,
          resolutionNote: sourceTerminal ? SOURCE_TERMINAL_RESOLUTION : "The stopped run no longer owns this task." });
        if (settled) await persistActivity(tx, {
          companyId, actorType: "system", actorId: "execution-recovery", runId,
          action: "issue.execution_recovery_settled", entityType: "issue", entityId: sourceIssueId,
          details: { recoveryActionId: id, outcome: settled.outcome, reason: "recovery_no_longer_current" },
        });
        return;
      }
      if (Number(held!.handOffAt) > now.getTime()) return; // Fork: the system's own check is still to come.
      if (action.cause === NATIVE_PROVIDER_CRASH_HOLD_CAUSE) {
        // A crash left the task in progress. Block only if the original task decision still stands.
        return handOffProviderCrash(tx as unknown as Db, action, "recovery_time_bound", now);
      }
      await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now,
        ...(systemSignInWait(action) ? { nextAction: SIGN_IN_HANDOFF } : {}) })
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, id)));
      await notifyIssueGraphRecovery(tx, { companyId, issueId: sourceIssueId });
      await logRecoveryAssignment(tx, { ...action, ownerType: "board" }, action, "recovery_time_bound");
    });
  }
}

/** Open native terminal holds whose run's status decision the finalizer has since committed and let go of. */
export function committedResultNativeTerminalHolds(db: Db, limit: number) {
  return db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(
      inArray(issueRecoveryActions.status, ["active", "escalated"]),
      eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_TERMINAL_HOLD_CAUSE),
      // A settled task decision, not just a committed record of the cancellation.
      eq(nativeRunFinalizations.phase, "committed"),
      isNull(nativeRunFinalizations.leaseOwner),
      not(runOnlyCancellationCondition(db)),
    ))
    .limit(limit);
}

/**
 * The finalizer committed the stopped run's status decision after the release held the task: that
 * decision owns the task, and nothing is left to reconcile. Settle the hold; a Blocked status this failure set
 * goes back to todo, so the task continues through its normal path, as when the result commits first.
 */
export async function settleCommittedResultNativeTerminalHolds(db: Db, now: Date) {
  for (const { id } of await committedResultNativeTerminalHolds(db, 25)) {
    await db.transaction(async tx => {
      const [action] = await tx.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id));
      if (!action || !["active", "escalated"].includes(action.status) || typeof action.evidence.runId !== "string") return;
      // Same issue -> coordinator -> run order as the disposition pass.
      const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, action.companyId),
        eq(issues.id, action.sourceIssueId))).for("update");
      const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, action.companyId), eq(nativeRunFinalizations.runId, action.evidence.runId),
        not(runOnlyCancellationCondition(tx as unknown as Db))))
        .for("update");
      const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, action.companyId),
        eq(heartbeatRuns.id, action.evidence.runId))).for("update");
      const [held] = await tx.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)).for("update");
      if (!task || !run || !held || !["active", "escalated"].includes(held.status)
        || coordinator?.phase !== "committed" || coordinator.leaseOwner) return;
      await settleLockedCommittedHold(tx as unknown as Db, task, run, held, now);
    });
  }
}

async function settleLockedCommittedHold(tx: Db, task: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
  held: typeof issueRecoveryActions.$inferSelect, now: Date) {
  const note = "The run's result was committed; its status decision stands.";
  await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "false_positive", resolvedAt: now,
    updatedAt: now, nextAction: note, resolutionNote: note, wakePolicy: null, monitorPolicy: null })
    .where(eq(issueRecoveryActions.id, held.id));
  // A Blocked status a newer decision owns (for example the arbiter's own block) stays.
  if (holdOwnsBlockedStatus(held, task, run)) {
    await tx.update(issues).set({ status: "todo", blockedTransitionAt: null, blockedOwnerNotifiedAt: null, updatedAt: now })
      .where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id)));
    await persistActivity(tx, { companyId: task.companyId, actorType: "system",
      actorId: "execution-recovery", action: "issue.updated", entityType: "issue", entityId: task.id, runId: run.id,
      details: { status: "todo", previousStatus: "blocked", reason: "native_result_committed",
        _previous: { status: "blocked" } } });
  }
  await persistActivity(tx, { companyId: task.companyId, actorType: "system",
    actorId: "execution-recovery", action: "issue.execution_recovery_settled", entityType: "issue",
    entityId: task.id, runId: run.id,
    details: { recoveryActionId: held.id, outcome: "false_positive", reason: "native_result_committed" } });
}

export function obsoleteExecutionConversationHold() {
  return and(
    conversationRecoveryActionPredicate(),
    sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
    or(
      sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
    ),
  );
}

/**
 * Failed execution is a system responsibility, not a user questionnaire. After
 * automatic recovery is ruled out, preserve evidence and stop without replay.
 * This is NOT evidence that an external action succeeded or never happened.
 * The resolved record retains a dispatch hold until actual evidence clears it.
 */
export async function settleUnrecoverableExecutions(
  db: Db,
  now = new Date(),
  options: {
    failpoint?: (phase: "persisted") => void;
  } = {},
) {
  // Fold obsolete conversation holds without waking historical work on upgrade.
  // Keep their evidence and record the policy change in the task's activity log.
  const obsoleteConversationHold = obsoleteExecutionConversationHold();
  await db.transaction(async tx => {
    const foldable = await tx.select().from(issueRecoveryActions).where(obsoleteConversationHold)
      .limit(25).for("update", { skipLocked: true });
    for (const candidate of foldable) {
      if (await getConversationOwnershipBlocker(tx as unknown as Db, candidate.companyId, candidate.sourceIssueId)) continue;
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: candidate.companyId, issueId: candidate.sourceIssueId });
      const [action] = await tx.update(issueRecoveryActions).set({
        status: "resolved",
        outcome: "cancelled",
        resolvedAt: now,
        updatedAt: now,
        nextAction: "Automatic attempts stopped. Send a new message to continue the conversation.",
        resolutionNote: "Conversation continuation does not replay prior tool calls.",
        wakePolicy: null,
        monitorPolicy: null,
        evidence: sql`case when ${issueRecoveryActions.evidence} ? 'automaticRecovery'
          then jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,replay}', '"conversation_continuation"'::jsonb)
          else ${issueRecoveryActions.evidence} end`,
      }).where(and(obsoleteConversationHold, eq(issueRecoveryActions.id, candidate.id))).returning();
      if (!action) continue;
      await persistActivity(tx as unknown as Db, {
        companyId: action.companyId,
        actorType: "system",
        actorId: "execution-recovery",
        action: "issue.execution_recovery_settled",
        entityType: "issue",
        entityId: action.sourceIssueId,
        details: { recoveryActionId: action.id, outcome: "cancelled", continuation: "conversation" },
      });
    }
  });
  await settleCommittedResultNativeTerminalHolds(db, now);
  await handOffAgedNativeTerminalHolds(db, now);
  await settleAnsweredCrashStarts(db, now); // Fork
  // Filter eligibility before applying the batch limit. A queue of sessions
  // awaiting replacement must not starve settled incidents behind it.
  const candidates = await unresolvedExecutionDispositions(db, 25, now);
  for (const { action: candidate } of candidates) {
    const runId = candidate.evidence.runId;
    if (typeof runId !== "string") continue;
    const goneControllerBootId = await provenGoneLegacyControllerBootId(db, candidate.companyId, runId).catch(() => null);
    try {
      await db.transaction(async (tx) => {
        await tx.execute(
          sql`select set_config('statement_timeout', '15000', true), set_config('lock_timeout', '1000', true)`,
        );
        // Same issue -> coordinator -> run ordering as replacement/finalization. FOR UPDATE, not
        // NO KEY UPDATE: the fresh continuation locks this issue and run FOR UPDATE later in this
        // transaction, and a weaker first lock would make that an upgrade, which deadlocks with a
        // reader that holds the issue's KEY SHARE and waits for the run (cost accounting).
        const [task] = await tx
          .select()
          .from(issues)
          .where(
            and(
              eq(issues.companyId, candidate.companyId),
              eq(issues.id, candidate.sourceIssueId),
            ),
          )
          .for("update");
        const [coordinator] = await tx
          .select()
          .from(nativeRunFinalizations)
          .where(
            and(
              eq(nativeRunFinalizations.companyId, candidate.companyId),
              eq(nativeRunFinalizations.runId, runId),
            ),
          )
          .for("update");
        const [run] = await tx
          .select()
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.companyId, candidate.companyId),
              eq(heartbeatRuns.id, runId),
            ),
          )
          .for("update");
        const [action] = await tx
          .select()
          .from(issueRecoveryActions)
          .where(eq(issueRecoveryActions.id, candidate.id))
          .for("update");
        if (
          !task ||
          !run ||
          !action ||
          action.evidence.runId !== runId ||
          !["active", "escalated"].includes(action.status) ||
          (STALL_HOLD_CAUSES as readonly string[]).includes(action.cause) ||
          (run.nativeIssueId ?? run.contextSnapshot?.issueId) !== task.id ||
          !["failed", "timed_out", "interrupted", "cancelled"].includes(
            run.status,
          )
        )
          return;
        if (!EXECUTION_RECONCILIATION_CAUSES.includes(action.cause as (typeof EXECUTION_RECONCILIATION_CAUSES)[number])) {
          const resumeHold = run.runtimeMode === "native" && run.nativePhase === "terminal_failure"
            && coordinator?.phase === "terminal_failure" && !coordinator.leaseOwner && !coordinator.resultId
            && !coordinator.nextAttemptAt && !coordinator.failureDetail?.successorRunId
            && action.wakePolicy?.kind === "resume_native_run" && action.wakePolicy.runId === run.id;
          const [hold] = resumeHold ? await supersedingNativeWorkspaceHold(tx as unknown as Db, {
            companyId: run.companyId, issueId: task.id, runId: run.id,
          }).limit(1).for("update") : [];
          if (!hold) return void await continueNativeInterruption(tx as unknown as Db, {
            action, run, coordinator, now, current: recoveryStillCurrent(task, run, action),
          });
          await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
          const note = "Exact session recovery stopped. The recorded workspace recovery holds this execution without replaying its actions.";
          await tx.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled",
            resolvedAt: now, updatedAt: now, wakePolicy: null, monitorPolicy: null,
            nextAction: note, resolutionNote: note,
            evidence: { ...action.evidence, supersedingRecoveryActionId: hold.id },
          }).where(eq(issueRecoveryActions.id, action.id));
          await persistActivity(tx as unknown as Db, { companyId: run.companyId, actorType: "system",
            actorId: "execution-recovery", action: "issue.execution_recovery_settled", entityType: "issue",
            entityId: task.id, runId: run.id,
            details: { recoveryActionId: action.id, outcome: "cancelled", supersedingRecoveryActionId: hold.id },
          });
          return;
        }
        // A legacy executor still holding its controller lease may be unwinding
        // a Stop and can prove that no adapter started. Let it settle first,
        // unless its recorded process is proven gone (a drained server): then
        // expire that exact lease so every later preparation check sees it.
        if (run.runtimeMode === "legacy" && run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > now) {
          if (goneControllerBootId === null || run.controllerBootId !== goneControllerBootId) return;
          await tx.update(heartbeatRuns).set({ controllerLeaseExpiresAt: now }).where(and(
            eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
            eq(heartbeatRuns.controllerBootId, goneControllerBootId)));
          run.controllerLeaseExpiresAt = now;
        }
        // Adoption transfers maintenance to the retained-workspace owner.
        // This compatibility resolver must not close its hold or relabel it
        // as a user repair merely because old return-owner metadata is absent.
        const save = readSystemRecovery(action.evidence);
        if (save && (save.state !== "complete" || action.evidence.freshContinuation)) return;
        // Give durable native recovery its chance; never preempt a resume,
        // replacement, result finalizer, or still-owned execution.
        if (
          coordinator?.leaseOwner ||
          coordinator?.resultId ||
          coordinator?.failureDetail?.successorRunId ||
          (coordinator && coordinator.phase !== "terminal_failure") ||
          (run.runtimeMode === "native" &&
            coordinator?.failureCode === "native_provider_terminal_failed" &&
            !coordinator.failureDetail?.replacementDenied)
        )
          return;
        // A GitHub review the system stopped as superseded is never continued automatically: a continuation would
        // carry the old review's GitHub delivery to an old head. Its hold is settled under the no-replay policy.
        const current = recoveryStillCurrent(task, run, action);
        // A completed save is decided here only when that leaves a route: the run continues from its saved work.
        // Settling any other completed save would only trade the hold for a Blocked task that nothing continues, so it
        // stays with its owner.
        if (save && !current) return;
        // Exact recovery is ruled out. Unless the cause is the person's, the
        // task continues in a fresh run from its last saved work instead of
        // waiting for a person.
        // A preparation that never started provider work keeps its own replay
        // lane, which takes over the settled hold; the held sweep follows it.
        let freshLimitReached = false;
        if (current && !isInterruptedNativePreparationCandidate(run)) {
          const fresh = await continueFreshInTransaction(tx as unknown as Db, { companyId: task.companyId, runId: run.id,
            trigger: "recovery_refused", now });
          if (["continued", "already_continued", "successor_exists"].includes(fresh.kind)) return;
          // Fork: a hold of the system's that waits for another task stays the system's.
          if (fresh.kind === "backoff" || fresh.kind === "exact_recovery_pending" ||
              (fresh.kind === "dependency_wait" && action.ownerType === "system") ||
              (fresh.kind === "person_owned" && fresh.reason === CAP_START_REFUSED)) {
            await recordFreshContinuationCheck(tx as unknown as Db, { companyId: task.companyId, actionId: action.id }, fresh, now);
            return;
          }
          if (fresh.kind === "person_owned" && fresh.reason === FRESH_CONTINUATION_LIMIT_REACHED_REASON) {
            freshLimitReached = true;
          }
          // Ours (fork). A person's run-only Stop that was never acknowledged and left no
          // provider or Runner evidence has nothing to reconcile: the control deadline,
          // not the release path, ended the run. Leave the task in progress with no hold or card.
          if (fresh.kind === "person_owned" && fresh.reason === "stopped_on_request"
              && action.cause === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED
              && run.errorCode === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED
              && isUnacknowledgedPersonRunOnlyStop(run)
              && await readPendingNativeRunStop(tx as unknown as Db, run)
              && !await hasNativeProviderOrRunnerEvidence(tx as unknown as Db, run)) {
            const note = "The run stopped on a person's request before any provider work; there is nothing to reconcile.";
            await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "false_positive",
              resolvedAt: now, updatedAt: now, nextAction: note, resolutionNote: note,
              wakePolicy: null, monitorPolicy: null })
              .where(eq(issueRecoveryActions.id, action.id));
            await persistActivity(tx as unknown as Db, { companyId: run.companyId, actorType: "system",
              actorId: "execution-recovery", action: "issue.execution_recovery_settled", entityType: "issue",
              entityId: task.id, runId: run.id,
              details: { recoveryActionId: action.id, outcome: "false_positive", reason: "person_stop_before_provider_work" } });
            await notifyExecutionRunWork(tx as unknown as Db, { companyId: run.companyId, runId: run.id });
            return;
          }
        }
        const note = (current && unreadSaveAction(coordinator?.failureDetail))
          || executionRecoverySettlementNote({ current, cause: action.cause,
          workspaceRestoreFailed: hasWorkspaceRestoreFailure(run.resultJson), trigger: action.evidence.trigger });
        await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: task.companyId, issueId: task.id });
        let nativeFailureBlock = action.evidence.nativeFailureBlock;
        let nativeBootstrapFailureBlock = action.evidence.nativeBootstrapFailureBlock;
        let legacyCancellationBlock = action.evidence.legacyCancellationBlock;
        if (current) {
          await notifyNativeStatusReassessment(tx, { companyId: task.companyId, issueId: task.id });
          if (task.status !== "blocked") await notifyChatResponseAvailability(tx, { companyId: task.companyId, issueId: task.id });
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
          await notifyRoutineExecutionStatus(tx, task.id, task.companyId);
          const [projected] = await tx
            .update(issues)
            .set({
              status: "blocked",
              ...(task.status !== "blocked" ? { blockedTransitionAt: now, blockedOwnerNotifiedAt: null } : {}),
              executionRunId: null,
              checkoutRunId: null,
              updatedAt: now,
            })
            .where(eq(issues.id, task.id)).returning();
          await emitSystemTaskBlockedAfterCommit(tx, projected!, task.status);
          // Only a transition owned by this failure grants a recovery receipt.
          // An already-blocked task may have a separate human/dependency hold.
          if (task.status !== "blocked" && run.runtimeMode === "native") {
            nativeFailureBlock = { runId: run.id, statusVersion: projected!.statusVersion };
          }
          if (task.status !== "blocked" && run.runtimeMode === "legacy" && run.status === "cancelled") {
            legacyCancellationBlock = { runId: run.id, statusVersion: projected!.statusVersion, previousStatus: task.status };
          }
          if (task.status !== "blocked" && isInterruptedNativePreparationCandidate(run)) {
            nativeBootstrapFailureBlock = { runId: run.id, statusVersion: projected!.statusVersion, previousStatus: task.status };
          }
        }
        // A legacy preparation that outlived its controller or lease reached
        // this refusal without cleanup proof. Hand it off, never acknowledge it.
        const abandonedStop = run.runtimeMode === "legacy" && isLegacyPreparationWait(action);
        const restartSaved = action.cause !== "native_restart_recovery_blocked" || (await tx
          .select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
          .where(and(eq(issueRecoveryActions.id, action.id), savedWorkspaceForRunCondition())).limit(1)).length > 0;
        const handOff = current && action.ownerType === "system" && (abandonedStop || (restartSaved && NATIVE_HANDOFF_CAUSES.includes(action.cause)));
        await tx
          .update(issueRecoveryActions)
          .set({
            ...(handOff ? { ownerType: "board" as const } : {}),
            status: "resolved",
            outcome: current ? "blocked" : "cancelled",
            resolvedAt: now,
            updatedAt: now,
            nextAction: note,
            resolutionNote: note,
            wakePolicy: null,
            monitorPolicy: null,
            evidence: {
              ...action.evidence,
              ...(nativeFailureBlock ? { nativeFailureBlock } : {}),
              ...(nativeBootstrapFailureBlock ? { nativeBootstrapFailureBlock } : {}),
              ...(legacyCancellationBlock ? { legacyCancellationBlock } : {}),
              ...(freshLimitReached
                ? {
                    [FRESH_CONTINUATION_CHECK_KEY]: {
                      kind: "person_owned",
                      reason: FRESH_CONTINUATION_LIMIT_REACHED_REASON,
                      checks: 1,
                      checkedAt: now.getTime(),
                      nextCheckAt: null,
                    },
                  }
                : {}),
              automaticRecovery: {
                policy: "preserve_without_replay_v1",
                runId: run.id,
                replay: "blocked",
                actionOutcome: "unknown",
                recordedAt: now.toISOString(),
              },
            },
          })
          .where(eq(issueRecoveryActions.id, action.id));
        // A superseded or cancelled task has no work for a person, even though the hold is retired.
        if (handOff) {
          if (abandonedStop) await notifyIssueGraphRecovery(tx, { companyId: task.companyId, issueId: task.id });
          await logRecoveryAssignment(tx, { ...action, ownerType: "board" }, action, "recovery_refused");
        }
        await persistActivity(tx as unknown as Db, {
          companyId: run.companyId,
          actorType: "system",
          actorId: "execution-recovery",
          action: "issue.execution_recovery_settled",
          entityType: "issue",
          entityId: task.id,
          runId: run.id,
          details: {
            recoveryActionId: action.id,
            outcome: current ? "blocked" : "cancelled",
            replay: "not_authorized",
          },
        });
        await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
        await tx
          .update(heartbeatRuns)
          .set({ executionStatusDeliveryId: randomUUID() })
          .where(eq(heartbeatRuns.id, run.id));
        await appendHeartbeatRunEvent(tx as unknown as Db, {
          companyId: run.companyId,
          agentId: run.agentId,
          runId: run.id,
          eventType: "lifecycle",
          stream: "system",
          level: "warn",
          message: note,
          payload: {
            recoveryActionId: action.id,
            cause: action.cause,
            automaticRecovery: "preserve_without_replay_v1",
            replay: "blocked",
          },
        });
        options.failpoint?.("persisted");
      });
    } catch (err) {
      if (options.failpoint) throw err;
      logger.warn(
        { err, recoveryActionId: candidate.id },
        "Automatic recovery disposition remains pending",
      );
    }
  }
  // Tasks already held by settled records (including those older releases
  // saved) continue from their saved work on this worker too.
  await continueHeldExecutions(db, now);
}
