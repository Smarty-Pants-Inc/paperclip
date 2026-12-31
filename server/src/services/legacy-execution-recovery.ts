import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { invalidatePendingPreparationContinuationCache } from "./deferred-execution-notifications.js";
import { notifyNativeStatusReassessment } from "./native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { notifyInstructionCollection } from "./instruction-collection-notifications.js";
import { notifyExecutionRunWork } from "./execution-control-notifications.js";
import { hasRequiredWorkspaceRecovery, preserveWorkspaceRestoreRecoveryMetadata, LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "./workspace-restore-recovery-state.js";
import { hasUnrestoredRemoteWorkspace, preserveLegacyWorkspaceRestoreSources, type LegacyWorkspaceRestoreSource } from "./legacy-workspace-restore-recovery.js";
import { isPreDispatchReviewWaitVerified } from "./pre-dispatch-review-wait.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";
import { REMOTE_WORKSPACE_PREPARATION_TIMEOUT_CODE, REMOTE_WORKSPACE_RESTORE_FAILED_CODE } from "./remote-workspace-transport.js";
import { REUSABLE_SANDBOX_RESUME_FAILED_CODE } from "./reusable-sandbox-resume-error.js";
import { PLUGIN_WORKER_UNAVAILABLE_CODE } from "./plugin-worker-unavailable-error.js";
import { WORKSPACE_RUNTIME_UNAVAILABLE_CODE, WORKSPACE_RUNTIME_UPDATING_CODE, WORKSPACE_STORAGE_INCOMPLETE_CODE, WORKSPACE_STORAGE_PENDING_CODE } from "./workspace-provider-failure.js";
import { ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE } from "./environment-provider-unavailable-error.js";
import { REPOSITORY_CATALOG_UNAVAILABLE_CODE } from "./repository-catalog-unavailable-error.js";
import { REPOSITORY_BUSY_CODE, REPOSITORY_NOT_WRITABLE_CODE } from "./repository-busy-error.js";
import { MANAGED_PROJECT_AUTH_CHECK_UNAVAILABLE_CODE } from "./managed-project-auth-check-unavailable-error.js";
import { RUNNER_REVISION_MISMATCH_CODE } from "./runner-revision-mismatch.js";
import { hasWorkspaceRestoreFailure } from "@paperclipai/shared";
import { isUnclassifiedExitFailure } from "./heartbeat/run-failure-cause.js";
import { normalizeMaxTurnStopReason } from "./heartbeat-stop-metadata.js";
import { preservePersonStopResultSql } from "./person-stop-result.js";
import { claimedAdapterType, CONVERSATION_ADAPTER_TYPES, CONVERSATION_CONTINUATION_POLICY, hasConversationContinuationPolicy } from "./conversation-continuation.js";
import { LEGACY_PREPARATION_WAIT, legacyControllerBootId, proveLegacyController } from "./legacy-controller-lease.js";
import { isClaudeCodeVersionFailure } from "./claude-code-version-failure.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { randomUUID } from "node:crypto";
import { isAssignmentRefusal } from "./project-access-denial.js";
import { and, desc, eq, getTableColumns, inArray, isNull, notInArray, or, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { executionStartedEventPredicate, isPreDispatchResourceWait } from "./pre-dispatch-execution-evidence.js";
import { readRunCancellation } from "./run-cancellation.js";
import { readRunFailureStage } from "./run-failure-stage.js";
import { classifiedRunFailure } from "./recovery/stranded-notice.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { parseIssueExecutionState } from "./issue-execution-policy.js";
import { executionFailureRetryCount } from "./execution-recovery-attempt.js";
import { isReplacedPreparation } from "./server-replacement-interruption.js";
import { PRE_DISPATCH_SUPPRESSED_REPAIR_CODE } from "./task-retry-eligibility.js";
import { logActivity } from "./activity-log.js";
import { isSupersededConversationRun } from "./agent-conversations.js";
import { issueService } from "./issues.js";
import { HttpError } from "../errors.js";
import { isInterruptedNativePreparation, isInterruptedNativePreparationCandidate } from "./cancelled-native-startup.js";
import { hasVerifiedWorkspaceRepair } from "./workspace-recovery-receipt.js";
import { recordLegacyShutdownBeforeDispatch, SERVER_SHUTDOWN_INTERRUPTED_CODE } from "./legacy-shutdown-before-dispatch.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND } from "./native-runtime/native-turn-budget.js";

type Run = typeof heartbeatRuns.$inferSelect;
export const UNRESTORED_FILES_NEXT_ACTION = "The task's saved files could not be put back after the run stopped. "
  + "They are kept where they were and are not applied. Press Retry to continue from the last saved version in a new workspace.";
export const LEGACY_RECOVERY_CAUSE = "legacy_execution_requires_reconciliation";

export function isLegacyPreparationWait(action: Pick<typeof issueRecoveryActions.$inferSelect, "cause" | "evidence">) {
  return action.cause === LEGACY_RECOVERY_CAUSE && action.evidence.adapterRecovery === LEGACY_PREPARATION_WAIT;
}

/** `restore_failed` is also what a conservative retention records while a stopped run's files are still in its
 * sandbox. Every other code is a classified copy-back failure, so the files really were not put back. */
function restoreFailureIsClassified(result: Record<string, unknown> | null | undefined) {
  return hasWorkspaceRestoreFailure(result) && result?.workspaceRestoreFailure !== "restore_failed";
}

/** The files were shown not to be put back: a classified restore failure, a copy-back the adapter settled as
 * failed, or an exhausted copy-back. A run that merely stopped while its files were retained does not qualify. */
function filesNotPutBack(run: Pick<Run, "resultJson">, recorded: boolean | undefined) {
  return recorded === true || run.resultJson?.filesNotPutBack === true || restoreFailureIsClassified(run.resultJson);
}

async function workspaceRecoveryNextAction(db: Pick<Db, "select">,
  run: Pick<Run, "id" | "companyId" | "errorCode" | "status" | "resultJson">, notPutBack: boolean | undefined) {
  if (filesNotPutBack(run, notPutBack)) return UNRESTORED_FILES_NEXT_ACTION;
  // The hold names what stopped. Containing a prepared workspace does not mean its files caused the failure.
  if (run.status === "cancelled") return "The run was stopped before it finished. Press Retry to start it again.";
  const failure = classifiedRunFailure({ errorCode: run.errorCode, resultJson: run.resultJson,
    ...(run.errorCode === "native_session_interrupted" ? await readRunFailureStage(db, run.companyId, run.id) : undefined) });
  const stopped = `${failure.title}. ${failure.detail}`;
  // An unchanged retry cannot make the refused input smaller: that failure never offers Retry.
  return run.errorCode === NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND ? stopped : `${stopped} Press Retry to start it again.`;
}

const unusedReconciliationContextKeys = [
  "executionContinuation", "paperclipWake", "paperclipWakeComment",
  "paperclipTaskMarkdown", "paperclipTaskMarkdownCompact", "paperclipTaskAssignment",
  "paperclipTaskAssignmentCompact", "paperclipWorkspace", "paperclipEnvironment", "paperclipContinuationSummary",
] as const;

export const legacyReconciliationRunFields = {
  ...getTableColumns(heartbeatRuns),
  contextSnapshot: sql<Run["contextSnapshot"]>`case
    when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
      then ${heartbeatRuns.contextSnapshot} - ARRAY[${sql.join(unusedReconciliationContextKeys.map(key => sql`${key}`), sql`, `)}]::text[]
    else ${heartbeatRuns.contextSnapshot} end`,
  runnerProfileJson: sql<Run["runnerProfileJson"]>`case
    when ${heartbeatRuns.runtimeMode} = 'native' and jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object'
      then ${heartbeatRuns.runnerProfileJson} - 'nativeExecutionInput'
    else ${heartbeatRuns.runnerProfileJson} end`,
};

/** Error families describe availability, not whether earlier actions happened. */
export function legacyExecutionNeedsReconciliation(
  run: Pick<Run, "runtimeMode" | "status" | "errorCode" | "resultJson">
    & Partial<Pick<Run, "scheduledRetryAttempt" | "scheduledRetryReason" | "contextSnapshot" | "controllerBootId" | "controllerProcess">>,
): boolean {
  if (
    run.runtimeMode === "native" ||
    !["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)
  )
    return false;
  // A fresh model turn cannot repair or verify unrestored files.
  if (run.resultJson?.workspaceRestoreFailure === "restore_unsafe_archive" || hasRequiredWorkspaceRecovery(run.resultJson)) return true;
  // Older preflight refusals have no bootstrap receipt. They need a different assignee,
  // not reconciliation of provider work. Never override retained execution evidence.
  if (run.status === "failed" && isAssignmentRefusal(run.errorCode) && !run.resultJson?.executionRecovery) return false;
  // Both Claude engines return this from preflight, before any provider actions.
  if (isClaudeCodeVersionFailure(run)) return false;
  // A fresh conversation turn lets the agent decide what remains. The retry
  // scheduler, not an action-outcome hold, owns the automatic attempt limit.
  if (hasConversationContinuationPolicy(run.resultJson)) return false;
  // Productive turn-budget continuation is not a failed provider session.
  if (normalizeMaxTurnStopReason(run.resultJson?.stopReason) ?? normalizeMaxTurnStopReason(run.errorCode)) return false;
  const evidence = run.resultJson?.executionRecovery as
    Record<string, unknown> | undefined;
  if (run.status === "cancelled" && evidence?.kind === "interrupted"
      && evidence.providerStopped === true && evidence.sessionPreserved === true
      && evidence.actionOutcomes === "settled"
      && (run.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state === "acknowledged") return false;
  // Waiting for a subscription or workspace precedes provider execution. It is
  // a resource wait, not a failed provider attempt or permission to replay work.
  if (isPreDispatchResourceWait(run)) return false;
  // Setup owns the bounded retry budget for temporary workspace scans. Its
  // exhaustion needs workspace repair, not reconciliation of provider actions
  // that the bootstrap evidence proves never started. Keep unknown outcomes held.
  if ((run.errorCode === "workspace_git_scan_timeout" || run.errorCode === "workspace_git_scan_saturated"
      || run.errorCode === REMOTE_WORKSPACE_PREPARATION_TIMEOUT_CODE || run.errorCode === REUSABLE_SANDBOX_RESUME_FAILED_CODE
      || run.errorCode === REMOTE_WORKSPACE_RESTORE_FAILED_CODE || run.errorCode === PLUGIN_WORKER_UNAVAILABLE_CODE
      || run.errorCode === WORKSPACE_STORAGE_PENDING_CODE || run.errorCode === WORKSPACE_STORAGE_INCOMPLETE_CODE
      || run.errorCode === WORKSPACE_RUNTIME_UPDATING_CODE || run.errorCode === WORKSPACE_RUNTIME_UNAVAILABLE_CODE
      || run.errorCode === RUNNER_REVISION_MISMATCH_CODE || run.errorCode === ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE
      || run.errorCode === REPOSITORY_CATALOG_UNAVAILABLE_CODE || run.errorCode === MANAGED_PROJECT_AUTH_CHECK_UNAVAILABLE_CODE
      || run.errorCode === REPOSITORY_BUSY_CODE || run.errorCode === REPOSITORY_NOT_WRITABLE_CODE) &&
      evidence?.kind === "bootstrap" && evidence.providerWorkStarted === false) return false;
  // A server restart or replacement stopped this setup before dispatch: no
  // provider action happened, so there is nothing to reconcile. Its
  // continuation is bounded by the server-restart lane, not the failure count.
  if (isReplacedPreparation({ ...run, controllerBootId: run.controllerBootId ?? null })) return false;
  // Fork: the server took its own repair run back before it handed it to the agent, because something else already waits
  // for the task. What waits must start now; nothing of the repair ever ran.
  if (run.status === "cancelled" && run.errorCode === PRE_DISPATCH_SUPPRESSED_REPAIR_CODE) return false;
  // The process ran to its end and exited with an error code: nothing is left
  // in flight to reconcile. The run simply failed; the person's Retry runs it again.
  if (isUnclassifiedExitFailure(run)) return false;
  if (executionFailureRetryCount(run) >= 2) return true;
  return !(
    evidence?.kind === "bootstrap" && evidence.providerWorkStarted === false
  );
}

/** Admission-wait receipts are only exempt after retained execution evidence agrees.
 * The synchronous classifier stays conservative for callers without a DB proof. */
export async function legacyExecutionNeedsReconciliationWithEvidence(db: Db, run: Run): Promise<boolean> {
  if (await isInterruptedNativePreparation(db, run)) return false;
  return await hasUnrestoredRemoteWorkspace(db, run) ||
    (legacyExecutionNeedsReconciliation(run) && !(await isPreDispatchReviewWaitVerified(db, run))
      && !(await isPreDispatchExecutionWaitVerified(db, run)));
}

async function findRecordedLegacyDecision(db: Db, run: Run, taskId: string, resultJson: Run["resultJson"]) {
  const [reconciled] = await db.select({ id: issueRecoveryActions.id })
    .from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, run.companyId),
      eq(issueRecoveryActions.sourceIssueId, taskId),
      eq(issueRecoveryActions.status, "resolved"),
      ...(hasRequiredWorkspaceRecovery(resultJson) ? [
        sql`${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`,
      ] : []),
      or(
        sql`${issueRecoveryActions.evidence}->'executionReconciliation'->>'runId' = ${run.id}`,
        and(
          sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
          sql`exists (
            select 1 from heartbeat_runs successor
            where successor.id = ${canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'runId'`)}
              and successor.company_id = ${run.companyId} and successor.agent_id = ${run.agentId}
              and coalesce(successor.native_issue_id::text, successor.issue_id::text,
                successor.context_snapshot->>'issueId') = ${taskId}
              and successor.context_snapshot->>'previousRunId' = ${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'previousRunId'
              and successor.context_snapshot->'explicitUserContinuation'->>'previousRunId' = ${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'previousRunId'
              and successor.context_snapshot->'explicitUserContinuation'->>'commentId' is not distinct from
                ${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'commentId'
          )`,
        ),
        and(
          sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
          or(sql`${issueRecoveryActions.evidence}->>'workspaceRestoreFailure' = 'restore_unsafe_archive'`,
            sql`${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`),
          sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
        ),
        and(
          eq(issueRecoveryActions.cause, LEGACY_RECOVERY_CAUSE),
          eq(issueRecoveryActions.fingerprint, `legacy-execution:${run.id}`),
          sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
          sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
        ),
      ),
    )).limit(1);
  return reconciled ?? null;
}

function decisionOwner(task: typeof issues.$inferSelect, run: Run, retainedLeaseCount: number) {
  const review = task.status === "in_review" ? parseIssueExecutionState(task.executionState) : null;
  const isCurrentReviewer = review?.status === "pending" &&
    review.currentParticipant?.type === "agent" && review.currentParticipant.agentId === run.agentId;
  const owns = !isSupersededConversationRun(task, run) &&
    (task.assigneeAgentId === run.agentId || isCurrentReviewer) &&
    (!["done", "cancelled"].includes(task.status) || retainedLeaseCount > 0);
  return { owns, isCurrentReviewer };
}

/** Under the reassignment's task lock. Stopping a process can open a watchdog for the old owner
 * between the tool's two checks. The new assignment supersedes that request to retry the old run,
 * not a file hold, an unconfirmed Stop or another run's recovery. */
export async function retireReassignmentWatchdog(tx: Db, input: { companyId: string; issueId: string; agentId: string; runId: string }) {
  const { companyId, issueId, agentId, runId } = input;
  const fingerprint = `legacy-execution:${runId}`;
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.issueId, issueRecoveryActions.sourceIssueId), eq(heartbeatRuns.agentId, issueRecoveryActions.returnOwnerAgentId)))
    .where(and(
      eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runtimeMode, "legacy"),
      eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "issue_reassigned"),
      sql`${heartbeatRuns.resultJson}->'reassignmentStopConfirmed' = 'true'::jsonb`,
      sql`${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'control_plane'`,
      sql`${heartbeatRuns.resultJson}#>>'{executionCancellation,state}' = 'acknowledged'`,
      sql`not (${heartbeatRuns.resultJson} ?| array['personStop', 'pauseTurnStop', 'treeHoldTurnStop', 'workspaceRestoreFailure', 'workspaceRestoreRecovery'])`,
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.ownerType, "board"),
      eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, LEGACY_RECOVERY_CAUSE), eq(issueRecoveryActions.fingerprint, fingerprint),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`,
      sql`${issueRecoveryActions.evidence}->>'originalFailureCode' = 'issue_reassigned'`,
      sql`not (${issueRecoveryActions.evidence} ?| array['workspaceRestoreFailure', 'workspaceRestoreRecovery',
        'workspaceRecovery', 'systemRecovery', 'automaticRecovery', 'executionReconciliation'])`,
    )).for("update");
  if (!hold) return null;
  return issueRecoveryActionService(tx).resolveActiveForIssue({ companyId, sourceIssueId: issueId, actionId: hold.id,
    cause: LEGACY_RECOVERY_CAUSE, fingerprint, status: "cancelled", outcome: "cancelled",
    resolutionNote: "The previous run stopped for reassignment and the task now has a new owner." });
}

/** Persist the failed legacy run, owned lock release and operator decision together. */
export async function terminalizeLegacyExecution(input: {
  db: Db;
  run: Run;
  status: string;
  patch?: Partial<typeof heartbeatRuns.$inferInsert>;
  fromStatuses?: string[];
  reconcileIfNeeded?: boolean;
  writeConditions?: SQL[];
  /** Adapter settlement records a copy-back failure before host finalization. */
  recordRestoreFailureOnly?: boolean;
  /** The caller proved the files were not put back (an adapter's failed copy-back, an exhausted copy-back).
   * Without it, `restore_failed` is a conservative retention, not a statement about the files. */
  filesNotPutBack?: boolean;
  /** The stopped run's files are only retained and the system saves them by itself (the retention at lease
   * release). The hold is then the system's from the moment it is written, never a board hold. */
  ownedBySystem?: boolean;
  workspaceRestoreSource?: LegacyWorkspaceRestoreSource;
}) {
  const { db, run, status } = input;
  let patch = input.patch;
  const issueId =
    run.nativeIssueId ?? run.issueId ??
    (typeof run.contextSnapshot?.issueId === "string"
      ? run.contextSnapshot.issueId
      : null);
  return db.transaction(async (tx) => {
    await tx.execute(
      sql`select set_config('statement_timeout', '15000', true), set_config('lock_timeout', '1000', true)`,
    );
    const [task] = issueId
      ? await tx
          .select()
          .from(issues)
          .where(
            and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)),
          )
          .for("no key update")
      : [];
    const [current] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
      runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status,
      resultJson: heartbeatRuns.resultJson, executionStatusDeliveryId: heartbeatRuns.executionStatusDeliveryId,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
    )).for("no key update");
    if (!current || (current.runtimeMode !== "legacy" && !(input.recordRestoreFailureOnly && current.runtimeMode === "native")) ||
        (!input.recordRestoreFailureOnly && !(input.fromStatuses ?? [run.status]).includes(current.status))) return null;
    if (!input.recordRestoreFailureOnly && current.status === status && Object.keys(patch ?? {}).length === 0
        && !hasWorkspaceRestoreFailure(current.resultJson) && !hasRequiredWorkspaceRecovery(current.resultJson)
        && task?.executionRunId !== run.id && task?.checkoutRunId !== run.id) {
      const [unchanged] = await tx.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
      if (input.reconcileIfNeeded && !(await legacyExecutionNeedsReconciliationWithEvidence(tx as unknown as Db, unchanged)))
        return unchanged;
      if (!task || !decisionOwner(task, unchanged, 0).owns) return unchanged;
      if (await findRecordedLegacyDecision(tx as unknown as Db, run, task.id, unchanged.resultJson)) return unchanged;
    }
    if (patch?.resultJson !== undefined) patch = { ...patch,
      resultJson: preserveWorkspaceRestoreRecoveryMetadata(current.resultJson,
        input.recordRestoreFailureOnly ? { ...current.resultJson, ...patch.resultJson } : patch.resultJson),
    };
    if (issueId) await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: current.companyId, issueId });
    await notifyInstructionCollection(tx, { companyId: current.companyId, runId: current.id });
    await notifyExecutionRunWork(tx, { companyId: current.companyId, runId: current.id });
    const updatedStatus = input.recordRestoreFailureOnly ? current.status : status;
    let [updated] = await tx
      .update(heartbeatRuns)
      .set({
        status: updatedStatus,
        ...patch,
        ...(patch?.resultJson !== undefined ? {
          resultJson: preservePersonStopResultSql(updatedStatus, sql`${JSON.stringify(patch.resultJson)}::jsonb`),
        } : {}),
        executionStatusDeliveryId: input.recordRestoreFailureOnly || current.status !== status || Object.keys(patch ?? {}).length > 0
          ? randomUUID() : current.executionStatusDeliveryId,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(heartbeatRuns.id, run.id),
          eq(heartbeatRuns.companyId, run.companyId),
          eq(heartbeatRuns.status, current.status),
          ...(input.writeConditions ?? []),
        ),
      )
      .returning();
    if (!updated) return null;
    // A graceful shutdown that stopped setup before adapter admission did no
    // provider work: certify it here, under the run lock, so the process-loss
    // retry resumes it instead of parking it for reconciliation.
    if (!input.recordRestoreFailureOnly && current.status === "running" && updated.status === "interrupted"
        && updated.errorCode === SERVER_SHUTDOWN_INTERRUPTED_CODE)
      updated = await recordLegacyShutdownBeforeDispatch(tx as unknown as Db, updated) ?? updated;
    const retainedLeaseIds = await preserveLegacyWorkspaceRestoreSources(tx as unknown as Db,
      input.recordRestoreFailureOnly ? { ...updated, status: "failed" } : updated, input.workspaceRestoreSource);
    if (retainedLeaseIds.length) {
      const retainedResult = {
        ...updated.resultJson,
        workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [...retainedLeaseIds].sort() },
      };
      const [retained] = await tx.update(heartbeatRuns).set({
        resultJson: retainedResult,
        executionStatusDeliveryId: randomUUID(),
      }).where(and(eq(heartbeatRuns.id, updated.id), eq(heartbeatRuns.companyId, updated.companyId),
        sql`${heartbeatRuns.resultJson} is distinct from ${JSON.stringify(retainedResult)}::jsonb`)).returning();
      if (retained) updated = retained;
    }
    const needsRecovery = input.recordRestoreFailureOnly
      ? retainedLeaseIds.length > 0 || hasRequiredWorkspaceRecovery(updated.resultJson)
      : !input.reconcileIfNeeded || await legacyExecutionNeedsReconciliationWithEvidence(tx as unknown as Db, updated);
    if (!needsRecovery) return updated;
    if (!input.recordRestoreFailureOnly && task && (task.executionRunId === run.id || task.checkoutRunId === run.id)) {
      await notifyNativeStatusReassessment(tx, { companyId: task.companyId, issueId: task.id });
    }
    if (!input.recordRestoreFailureOnly && task?.executionRunId === run.id)
      await tx
        .update(issues)
        .set({
          executionRunId: null,
          executionAgentNameKey: null,
          executionLockedAt: null,
        })
        .where(eq(issues.id, task.id));
    if (!input.recordRestoreFailureOnly && task?.checkoutRunId === run.id)
      await tx
        .update(issues)
        .set({ checkoutRunId: null })
        .where(eq(issues.id, task.id));
    if (task && hasRequiredWorkspaceRecovery(updated.resultJson)) {
      // File recovery belongs to this exact source, even if cancellation let a
      // newer owner or conversation generation start before copy-back settled.
      // A resolved no-replay hold can coexist with another active incident; the
      // one-active-action index must never make us supersede either obligation.
      const fingerprint = `${run.runtimeMode === "native" ? "native-workspace" : "legacy-execution"}:${run.id}`;
      const [existing] = await tx.select().from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
        eq(issueRecoveryActions.fingerprint, fingerprint),
      )).orderBy(desc(issueRecoveryActions.createdAt)).limit(1).for("update");
      const decision = existing?.evidence.executionReconciliation as Record<string, unknown> | undefined;
      if (hasRequiredWorkspaceRecovery(existing?.evidence) && decision?.runId === run.id) return updated;
      // The stranded sweep revisits this terminal run every pass. The hold
      // already records this exact no-replay decision, or a fresh continuation
      // already took it over: rewriting it would only churn its timestamps and
      // reset a coalesced continuation's delivery state.
      const recorded = existing?.evidence.automaticRecovery as Record<string, unknown> | undefined;
      const continuation = existing?.evidence.freshContinuation as Record<string, unknown> | undefined;
      if (existing && (continuation?.sourceRunId === run.id || (existing.status === "resolved"
        && recorded?.runId === run.id && recorded.replay === "blocked"
        && existing.evidence.workspaceRestoreFailure === updated.resultJson!.workspaceRestoreFailure
        && JSON.stringify(existing.evidence.workspaceRestoreRecovery) === JSON.stringify(updated.resultJson!.workspaceRestoreRecovery))))
        return updated;
      const now = new Date();
      const notPutBack = filesNotPutBack(updated, input.filesNotPutBack || existing?.evidence.filesNotPutBack === true);
      // A preparation wait does not make the system the owner of a later file failure.
      const preparationWait = existing && isLegacyPreparationWait(existing);
      const evidence = {
        ...existing?.evidence,
        ...(preparationWait ? { adapterRecovery: undefined } : {}),
        runId: run.id,
        ...(notPutBack ? { filesNotPutBack: true } : {}),
        originalFailureCode: updated.errorCode,
        workspaceRestoreFailure: updated.resultJson!.workspaceRestoreFailure,
        workspaceRestoreRecovery: updated.resultJson!.workspaceRestoreRecovery,
        executionReconciliation: undefined,
        continuationDelivery: "invalidated",
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: run.id, replay: "blocked",
          actionOutcome: "unknown", recordedAt: now.toISOString() },
      };
      const values = { status: "resolved", outcome: "blocked", ownerType: existing?.ownerType === "system" && !preparationWait ? "system" : "board",
        ownerAgentId: null, ownerUserId: null, returnOwnerAgentId: null, evidence, resolvedAt: now, updatedAt: now,
        wakePolicy: null, monitorPolicy: null,
        nextAction: await workspaceRecoveryNextAction(tx, updated, notPutBack),
      };
      let holdId = existing?.id;
      if (existing) await tx.update(issueRecoveryActions).set(values).where(eq(issueRecoveryActions.id, existing.id));
      else [{ id: holdId }] = await tx.insert(issueRecoveryActions).values({ ...values, companyId: run.companyId,
        sourceIssueId: task.id, kind: "active_run_watchdog",
        cause: run.runtimeMode === "native" ? "native_continuation_requires_reconciliation" : LEGACY_RECOVERY_CAUSE,
        fingerprint, attemptCount: 1 }).returning({ id: issueRecoveryActions.id });
      // The system saves the retained files and continues by itself. Adopting the hold in the transaction that
      // writes it leaves no window in which the task shows a board hold, an attention item or a failure banner
      // while that recovery is scheduled. Files shown not to be put back stay with the board.
      if (input.ownedBySystem && !notPutBack) await adoptSystemRecovery(tx as unknown as Db, { companyId: run.companyId, issueId: task.id,
        actionId: holdId!, runId: run.id });
      return updated;
    }
    const owner = task ? decisionOwner(task, updated, retainedLeaseIds.length) : null;
    if (task && owner?.owns) {
      const { isCurrentReviewer } = owner;
      // Periodic stranded-work checks may revisit this terminal run before its
      // reconciled or explicitly requested continuation is dispatched. Preserve
      // its recorded decision instead of creating another hold. The explicit
      // receipt must identify an actual successor under the same task/agent;
      // retained user intent remains authoritative after that successor finishes.
      const reconciled = await findRecordedLegacyDecision(tx as unknown as Db, run, task.id, updated.resultJson);
      if (reconciled) return updated;
      // The preparer still owns cleanup. Keep the admission fence for Retry and
      // new messages without asking the board or the parent to intervene.
      // Only the task binding the disposition worker can find can wait for it.
      const settling = updated.contextSnapshot?.issueId === task.id && await operatorStoppedBeforeSelection(tx as unknown as Db, updated);
      const actions = issueRecoveryActionService(tx);
      const fingerprint = `legacy-execution:${run.id}`;
      if (settling) {
        // A revisit is not another attempt. Escalation wakes the parent too.
        const wait = await actions.getActiveForIssue(run.companyId, task.id);
        if (wait?.fingerprint === fingerprint && wait.evidence.runId === run.id && isLegacyPreparationWait(wait)) return updated;
      }
      await actions.upsertSourceScoped({
        companyId: run.companyId,
        sourceIssueId: task.id,
        kind: "active_run_watchdog",
        ownerType: settling ? "system" : "board",
        returnOwnerAgentId: task.assigneeAgentId,
        cause: LEGACY_RECOVERY_CAUSE,
        fingerprint,
        evidence: {
          runId: run.id,
          ...(isCurrentReviewer ? { reviewParticipantAgentId: run.agentId } : {}),
          originalFailureCode: updated.errorCode,
          ...(hasWorkspaceRestoreFailure(updated.resultJson) ? { workspaceRestoreFailure: updated.resultJson!.workspaceRestoreFailure } : {}),
          ...(hasRequiredWorkspaceRecovery(updated.resultJson) ? { workspaceRestoreRecovery: updated.resultJson!.workspaceRestoreRecovery } : {}),
          adapterRecovery: settling ? LEGACY_PREPARATION_WAIT : "unsupported_or_unknown",
          attempt: executionFailureRetryCount(run) + 1,
        },
        nextAction: settling ? "The run was stopped before it started work. Paperclip is finishing cleanup."
          : hasRequiredWorkspaceRecovery(updated.resultJson) || hasWorkspaceRestoreFailure(updated.resultJson)
            ? await workspaceRecoveryNextAction(tx, updated, input.filesNotPutBack)
            : "The run stopped before it finished, and Paperclip cannot tell which of its last actions took effect. "
              + "Press Retry to continue the task in a fresh run; the agent checks those actions before repeating any.",
        maxAttempts: 3,
        wakePolicy: null,
        supersedeOnIdentityChange: true,
      });
    }
    return updated;
  });
}

export async function settleInterruptedNativeBootstrap(
  db: Db, input: { run: Run; providerDispatchStarted: boolean;
    /** Owner proof that authorized this settle, recorded in the activity log. */
    proof?: string;
    /** Called inside the transaction with the number of holds this call resolved. */
    onHoldsResolved?: (count: number) => void },
): Promise<Run | null> {
  if (input.providerDispatchStarted) return null;
  const issueId = input.run.contextSnapshot?.issueId;
  if (typeof issueId !== "string") return null;
  return db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, input.run.companyId))).for("no key update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.run.id), eq(heartbeatRuns.companyId, input.run.companyId))).for("no key update");
    if (!task || !run || !isInterruptedNativePreparationCandidate(run) ||
        run.contextSnapshot?.issueId !== task.id ||
        // A spent failure budget keeps the hold, except for a preparation that
        // a server replacement stopped: it never failed, and its continuation
        // uses the bounded server-restart lane (holds saved by older releases).
        executionFailureRetryCount(run) >= 2 && !isReplacedPreparation(run)) return null;
    if (hasWorkspaceRestoreFailure(run.resultJson) && !await hasVerifiedWorkspaceRepair(tx as unknown as Db, run)) return null;
    const [native] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)).limit(1);
    const [lease] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
      or(isNull(environmentLeases.releasedAt), eq(environmentLeases.status, "pending_cleanup"), eq(environmentLeases.cleanupStatus, "failed")),
    )).limit(1);
    if (native || lease) return null;
    const holds = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.cause, LEGACY_RECOVERY_CAUSE), eq(issueRecoveryActions.fingerprint, `legacy-execution:${run.id}`),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
      sql`not (${issueRecoveryActions.evidence} ? 'executionReconciliation')`,
      sql`coalesce(${issueRecoveryActions.evidence}->>'workspaceRestoreFailure', '') <> 'restore_unsafe_archive'`,
      or(inArray(issueRecoveryActions.status, ["active", "escalated"]), and(
        eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
        sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'policy' = 'preserve_without_replay_v1'`,
        sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
      )),
    )).for("update");
    const ownedBlock = holds.map(hold => hold.evidence.nativeBootstrapFailureBlock as Record<string, unknown> | undefined)
      .find(receipt => receipt?.runId === run.id && receipt.statusVersion === task.statusVersion &&
        ["todo", "in_progress", "in_review"].includes(String(receipt.previousStatus)));
    if (task.status === "blocked" && ownedBlock && task.assigneeAgentId === run.agentId &&
        !isSupersededConversationRun(task, run) && !task.executionRunId && !task.checkoutRunId) {
      // Restore only the unchanged projection made by this exact incident.
      // The issue service still enforces dependency/assignee readiness. Human
      // reblocks, reassignment and conversation resets invalidate this receipt.
      await issueService(tx as unknown as Db).update(task.id, { status: String(ownedBlock.previousStatus) }, tx);
    }
    const now = new Date();
    const [settled] = await tx.update(heartbeatRuns).set({ resultJson: { ...run.resultJson,
      executionRecovery: { kind: "bootstrap", providerWorkStarted: false, preparationSettledAt: now.toISOString() },
    }, updatedAt: now }).where(eq(heartbeatRuns.id, run.id)).returning();
    if (holds.length) {
      invalidatePendingPreparationContinuationCache(task.companyId);
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: task.companyId, issueId: task.id });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    }
    const resolved = holds.length ? await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "false_positive",
      resolutionNote: "The interrupted preparation has no provider execution and its cleanup is complete.",
      resolvedAt: now, updatedAt: now,
      // An automatic disposition may already have resolved the incident but
      // left replay blocked. Preserve its history while correcting that verdict.
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,replay}', '"allowed"'::jsonb, false) ||
        ${JSON.stringify({ bootstrapPreparationSettledAt: now.toISOString(), bootstrapPreparationContinuation: "pending" })}::jsonb`,
    }).where(inArray(issueRecoveryActions.id, holds.map(hold => hold.id))).returning({ id: issueRecoveryActions.id }) : [];
    if (resolved.length) await logActivity(tx as unknown as Db, { companyId: run.companyId, actorType: "system", actorId: "system",
      action: "issue.recovery_action_resolved", entityType: "issue", entityId: task.id, agentId: run.agentId, runId: run.id,
      details: { reason: "native_bootstrap_stopped_before_provider", recoveryActionIds: resolved.map(r => r.id),
        ...(input.proof ? { ownerProof: input.proof } : {}) },
    });
    input.onHoldsResolved?.(resolved.length);
    return settled;
  });
}

/** The source stays discoverable until normal admission records a successor.
 * Known admission gates wait for eligibility events; unresolved writes retain
 * the pending delivery deadline. Concurrent successful delivery never regresses. */
export async function recordInterruptedPreparationContinuation(db: Db, run: Pick<Run, "id" | "companyId">,
  state: "deferred" | "delivered" | "delegated" | "exhausted" | "blocked", successorRunId?: string) {
  return db.transaction(async tx => {
    const actions = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.fingerprint, `legacy-execution:${run.id}`),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
      sql`${issueRecoveryActions.evidence}->>'bootstrapPreparationSettledAt' is not null`,
    )).for("update");
    const pending = actions.filter(action =>
      !["delivered", "delegated", "exhausted", "blocked"].includes(String(action.evidence.bootstrapPreparationContinuation))
      && action.evidence.bootstrapPreparationContinuation !== state);
    if (!pending.length) return;
    invalidatePendingPreparationContinuationCache(run.companyId);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    for (const action of pending) await tx.update(issueRecoveryActions).set({ updatedAt: new Date(), evidence: {
      ...action.evidence, bootstrapPreparationContinuation: state,
      ...(successorRunId ? { bootstrapPreparationContinuationRunId: successorRunId } : {}),
    } }).where(eq(issueRecoveryActions.id, action.id));
  });
}

/**
 * The executor that owned a cancelled legacy run proves that its gated
 * dispatch never entered the adapter. Such a Stop (for example a subtree pause
 * during workspace preparation) left no provider actions to reconcile, so the
 * hold that terminalization conservatively recorded is a false positive. Every
 * retained execution reference must agree; otherwise the hold stays in force.
 */
export async function settleCancelledLegacyPreparation(
  db: Db, input: { run: Run; providerDispatchStarted: boolean; queuePauseResume?: boolean },
): Promise<Run | null> {
  if (input.providerDispatchStarted || input.run.runtimeMode !== "legacy" || input.run.status !== "cancelled") return null;
  const issueId = input.run.issueId ?? input.run.contextSnapshot?.issueId;
  if (typeof issueId !== "string") return null;
  return db.transaction(async tx => {
    const [task] = await tx.select().from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, input.run.companyId))).for("update");
    // The dispatch gate writes this marker under the same run lock before
    // calling the adapter. A prior owner's local flag cannot disprove handoff.
    const [run] = await tx.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.run.id), eq(heartbeatRuns.companyId, input.run.companyId),
        sql`${heartbeatRuns.usageJson}#>'{budgetDispatch,handedOffAt}' is null`)).for("update");
    const recovery = run?.resultJson?.executionRecovery as Record<string, unknown> | undefined;
    // Only a requested Stop qualifies, and only while it is still classified as
    // an unknown outcome: existing wait or bootstrap receipts already decide it.
    if (!task || !run || run.runtimeMode !== "legacy" || run.status !== "cancelled" || !run.finishedAt
        || readRunCancellation(run.resultJson)?.expected !== true || recovery !== undefined
        || !legacyExecutionNeedsReconciliation(run)
        || run.processPid || run.processGroupId || run.processStartedAt || run.sessionIdAfter
        || run.nativeIssueId || run.nativeSessionId
        || hasWorkspaceRestoreFailure(run.resultJson) || hasRequiredWorkspaceRecovery(run.resultJson)
        || run.runnerProfileJson?.nativeExecutionInput != null) return null;
    const [native] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
    const leases = await tx.select().from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
    const [execution] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id), executionStartedEventPredicate(),
    )).limit(1);
    if (native || execution || leases.some(lease => lease.provider === "local"
      ? !lease.releasedAt || lease.status === "pending_cleanup" || lease.cleanupStatus === "failed"
      : !hasRemoteTerminationReceipt(lease) && !(run.resultJson?.preDispatchCancellationSettledAt &&
          lease.leasePolicy === "reuse_by_environment" && lease.status === "released" && lease.cleanupStatus === "success"))) return null;
    const now = new Date();
    const cancellation = readRunCancellation(run.resultJson);
    const operatorStop = cancellation?.source === "operator" && cancellation.initiator.type === "user";
    const [settled] = await tx.update(heartbeatRuns).set({ resultJson: { ...run.resultJson,
      executionRecovery: { kind: "bootstrap", providerWorkStarted: false, preparationSettledAt: now.toISOString() },
      // The preparation owner has unwound and every execution reference agrees.
      // Confirm the user's Stop; system cancellations keep their delivery path.
      ...(operatorStop ? { executionCancellation: {
        ...(run.resultJson?.executionCancellation as Record<string, unknown> | undefined),
        state: "acknowledged", proof: "preparation_settled", acknowledgedAt: now.toISOString(),
      } } : {}),
    }, updatedAt: now }).where(eq(heartbeatRuns.id, run.id)).returning();
    // The automatic disposition may already have closed the incident with
    // replay blocked, and moved the task to blocked. Correct both verdicts.
    const holds = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.cause, LEGACY_RECOVERY_CAUSE), eq(issueRecoveryActions.fingerprint, `legacy-execution:${run.id}`),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
      sql`not (${issueRecoveryActions.evidence} ? 'executionReconciliation')`,
      or(inArray(issueRecoveryActions.status, ["active", "escalated"]), and(
        eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
        sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'policy' = 'preserve_without_replay_v1'`,
        sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
      )),
    )).for("update");
    const ownedBlock = holds.map(hold => hold.evidence.legacyCancellationBlock as Record<string, unknown> | undefined)
      .find(receipt => receipt?.runId === run.id && receipt.statusVersion === task.statusVersion &&
        ["todo", "in_progress", "in_review"].includes(String(receipt.previousStatus)));
    if (task.status === "blocked" && ownedBlock && task.assigneeAgentId === run.agentId &&
        !isSupersededConversationRun(task, run) && !task.executionRunId && !task.checkoutRunId) {
      // A reopened prerequisite still blocks work, not proof that preparation stopped.
      // Isolate the projection so its refusal cannot undo the cancellation receipt.
      try {
        await tx.transaction(async restore => {
          await issueService(restore as unknown as Db).update(task.id, { status: String(ownedBlock.previousStatus) }, restore);
        });
      } catch (error) {
        const blockers = error instanceof HttpError && error.status === 422
          ? (error.details as { unresolvedBlockerIssueIds?: unknown } | undefined)?.unresolvedBlockerIssueIds : null;
        if (ownedBlock.previousStatus !== "in_progress" || !Array.isArray(blockers) || !blockers.length) throw error;
      }
    }
    const resolved = holds.length ? await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "false_positive",
      resolutionNote: "The run was stopped before its adapter started; there are no provider actions to reconcile.",
      resolvedAt: now, updatedAt: now,
      // A verified operator Stop no longer needs a recovery notice. System
      // cancellations still use this metadata to deliver pending saved input.
      evidence: operatorStop ? sql`${issueRecoveryActions.evidence} - 'automaticRecovery'`
        : sql`case when ${issueRecoveryActions.evidence} ? 'automaticRecovery'
          then jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,replay}', '"allowed"'::jsonb, false)
          else ${issueRecoveryActions.evidence} end`,
    }).where(inArray(issueRecoveryActions.id, holds.map(hold => hold.id))).returning({ id: issueRecoveryActions.id }) : [];
    if (resolved.length) {
      await notifyDeferredWakesForIssue(tx, { companyId: run.companyId, issueId: task.id });
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: run.companyId, issueId: task.id });
      await logActivity(tx as unknown as Db, { companyId: run.companyId, actorType: "system", actorId: "system",
        action: "issue.recovery_action_resolved", entityType: "issue", entityId: task.id, agentId: run.agentId, runId: run.id,
        details: { reason: "legacy_cancelled_before_adapter", recoveryActionIds: resolved.map(r => r.id) },
      });
    }
    if (input.queuePauseResume && operatorStop) {
      const { queueSettledPauseResume } = await import("./issue-tree-resume.js");
      await queueSettledPauseResume(tx as unknown as Db, run.companyId, task.id, run.id);
    }
    return settled;
  });
}

/**
 * Every legacy dispatch first renews its controller lease with stage
 * `dispatching`, and the dispatch gate writes `budgetDispatch.handedOffAt`
 * before it calls the adapter. Both writes require `status = 'running'`, so a
 * cancelled run still at `preparing` with no process, session, native or
 * execution record never reached provider work (the same proof as
 * legacy-shutdown-before-dispatch.ts). This does not prove cleanup finished.
 */
function cancelledBeforeDispatchCondition() {
  return and(
    eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.status, "cancelled"),
    sql`${heartbeatRuns.startedAt} is not null`, eq(heartbeatRuns.executionStage, "preparing"),
    isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt),
    isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.nativeSessionId), isNull(heartbeatRuns.sessionIdAfter),
    sql`${heartbeatRuns.usageJson}#>'{budgetDispatch,handedOffAt}' is null`,
    sql`coalesce(${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}', 'false'::jsonb) = 'false'::jsonb`,
    sql`${heartbeatRuns.resultJson}->'workspaceRestoreFailure' is null`,
    sql`${heartbeatRuns.resultJson}->'workspaceRestoreRecovery' is null`,
    notInArray(sql`coalesce(${heartbeatRuns.runnerProfileJson}->'adapterDispatch'->>'adapterType', '')`, [...CONVERSATION_ADAPTER_TYPES]),
    sql`${heartbeatRuns.resultJson}->>'conversationContinuation' is distinct from ${CONVERSATION_CONTINUATION_POLICY}`,
    sql`not (coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) ?| array[
      'nativeExecutionInput', 'nativeWorkspaceSync', 'remoteWorkspace', 'nativeWorkspaceFinalizationOwner', 'sessionCheckpoint'])`,
    sql`not exists (select 1 from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} and ${nativeRunFinalizations.runId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${heartbeatRunEvents}
      where ${and(eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId),
        eq(heartbeatRunEvents.runId, heartbeatRuns.id), executionStartedEventPredicate())})`,
  )!;
}

/** Called with the terminal run locked. A marker alone cannot overrule a dispatch. */
async function operatorStoppedBeforeSelection(tx: Db, run: Run) {
  const startup = run.resultJson?.startupCancellation as Record<string, unknown> | undefined;
  if (startup?.beforeNativeSelection !== true || run.status !== "cancelled" || run.errorCode !== "cancelled"
    || !run.finishedAt || run.runtimeModeResolvedAt || claimedAdapterType(run) !== "paperclip_runner"
    || run.resultJson?.executionRecovery !== undefined || run.resultJson?.firstTurnDispatchCommitted) return false;
  const stop = readRunCancellation(run.resultJson);
  if (stop?.source !== "operator" || !stop.expected || stop.initiator.type !== "user") return false;
  const [proof] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), cancelledBeforeDispatchCondition(),
  ));
  return Boolean(proof);
}

/** Settlement also needs an executor that cannot unwind: an unstarted claim
 * on this boot or an expired lease whose owner is proved gone after the first read.
 * Conversation adapters need `preparing`, not `settled`, for their own Stop check. */
function unstartedCancelledLegacyCondition(owner: { bootId: string } | "lease_expired", ownerBootId?: string) {
  return and(
    cancelledBeforeDispatchCondition(),
    owner === "lease_expired"
      ? and(sql`${heartbeatRuns.controllerLeaseExpiresAt} <= clock_timestamp()`,
        sql`${heartbeatRuns.resultJson}->'cancellation'->'expected' = 'true'::jsonb`,
        ownerBootId === undefined ? undefined : eq(heartbeatRuns.controllerBootId, ownerBootId))
      : eq(heartbeatRuns.controllerBootId, owner.bootId),
  )!;
}

/**
 * Record, for a cancelled legacy run that never reached provider work, the
 * proof its executor's teardown records: the preparation settlement (which
 * confirms a person's Stop), the startup settlement, and stage `settled`.
 * Returns the run settleCancelledLegacyPreparation settled, if any.
 */
export async function settleUnstartedCancelledLegacyRun(
  db: Db, run: Run, owner: { bootId: string } | "lease_expired",
): Promise<{ stamped: boolean; settled: Run | null }> {
  const scope = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
  // The owner is judged after this read; the lock below pins the judged owner.
  const [candidate] = await db.select().from(heartbeatRuns).where(and(scope, unstartedCancelledLegacyCondition(owner)));
  const none = { stamped: false, settled: null };
  if (!candidate?.controllerBootId) return none;
  // Proof only for this boot's own claim (the caller checked nothing runs it
  // here) or an owner the shared prover proves gone, which includes a stopped
  // or fenced controller instance. Alive and every "cannot judge" verdict keep
  // the run held: an unprovable owner may be a live preparer.
  if (owner === "lease_expired" && candidate.controllerBootId !== legacyControllerBootId
    && (await proveLegacyController(candidate))?.verdict !== "gone") return none;
  const ownerBootId = owner === "lease_expired" ? candidate.controllerBootId : undefined;
  const issueId = candidate.issueId ?? candidate.contextSnapshot?.issueId;
  // Every guard is checked again under the run lock, in the transaction that
  // confirms the Stop and writes the stage (task before run, as that settle locks).
  return db.transaction(async tx => {
    if (typeof issueId === "string") await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId))).for("update");
    const condition = and(scope, unstartedCancelledLegacyCondition(owner, ownerBootId));
    const [eligible] = await tx.select().from(heartbeatRuns).where(condition).for("update");
    if (!eligible) return none;
    const leases = await tx.select().from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
    if (leases.some(lease => lease.metadata?.pendingCleanupInFlight === true || (lease.provider === "local"
      ? !lease.releasedAt || lease.status === "pending_cleanup" || lease.cleanupStatus === "failed"
      : !hasRemoteTerminationReceipt(lease)))) return none;
    const settled = await settleCancelledLegacyPreparation(tx as unknown as Db, { run: eligible, providerDispatchStarted: false });
    const beforeSelection = (eligible.resultJson?.startupCancellation as Record<string, unknown> | undefined)?.beforeNativeSelection === true;
    const stamped = await tx.update(heartbeatRuns).set({
      executionStage: "settled", controllerLeaseExpiresAt: null,
      ...(beforeSelection ? { resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        ${JSON.stringify({ startupPreparationSettledAt: new Date().toISOString() })}::jsonb` } : {}),
    }).where(condition).returning({ id: heartbeatRuns.id });
    // The row is locked and was eligible above, so this is not expected; if it
    // happens, roll back the Stop acknowledgement written just above with it.
    if (stamped.length === 0) throw new Error(`Run ${run.id} lost its stop-proof eligibility before its stage was written`);
    return { stamped: true, settled };
  });
}

/** Capture the required-file obligation before unrelated host writes. Keeps
 * execution ownership while the adapter's host finalization is still running. */
/** Evidence the adapter reported for a copy-back that failed. The mark travels in the run's result, so the files
 * sentence survives when the receipt write fails and the run fails through the ordinary terminal write. */
export function markAdapterCopyBackFailure(evidence: Record<string, unknown>): Record<string, unknown> {
  return { ...evidence, filesNotPutBack: true };
}

export async function recordLegacyWorkspaceRestoreFailure(db: Db, run: Run, evidence: Record<string, unknown>, source?: LegacyWorkspaceRestoreSource) {
  if (run.runtimeMode !== "legacy" || !hasWorkspaceRestoreFailure(evidence)) return;
  // The adapter's own copy-back failed.
  return recordRequiredWorkspaceRestoreFailure(db, run, evidence, source, { filesNotPutBack: true });
}

export async function recordRequiredWorkspaceRestoreFailure(db: Db, run: Run, evidence: Record<string, unknown>, source?: LegacyWorkspaceRestoreSource,
  options: { filesNotPutBack?: boolean; ownedBySystem?: boolean } = {}) {
  if (!hasWorkspaceRestoreFailure(evidence)) return;
  return terminalizeLegacyExecution({ db, run, status: run.status,
    recordRestoreFailureOnly: true, patch: { resultJson: evidence }, workspaceRestoreSource: source,
    filesNotPutBack: options.filesNotPutBack, ownedBySystem: options.ownedBySystem,
  });
}
