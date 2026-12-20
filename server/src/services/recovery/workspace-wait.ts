import { agentWakeupRequests, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { hasPendingLinkedApproval } from "../issue-approvals.js";
import { pendingParkedInputCondition } from "../native-runtime/native-predispatch-input.js";
import { isCancelledNativeStartup } from "../cancelled-native-startup.js";
import { isPreDispatchReviewWaitVerified } from "../pre-dispatch-review-wait.js";
import { nativeRunHasNoProviderWork } from "../native-runtime/native-session-resume.js";
import { lockSourceCoordinator } from "../source-coordinator-lock.js";
import { hasRequiredWorkspaceRecovery } from "../workspace-restore-recovery-state.js";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, gt, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { recordedUserStop, userStopBoundaryAt } from "../run-cancellation.js";
import { hasUnansweredInputSinceStart } from "../native-runtime/native-response-wake-wait.js";
import { personStopOutcome } from "../person-stop-result.js";
import { recoveryRunContextColumn, recoveryRunVersionColumn } from "./run-context-read.js";
import { recoveryRunResultColumn } from "./run-result-read.js";

export const issueRunColumns = {
  id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
  error: heartbeatRuns.error, errorCode: heartbeatRuns.errorCode, contextSnapshot: recoveryRunContextColumn,
  rowVersion: recoveryRunVersionColumn, livenessState: heartbeatRuns.livenessState, resultJson: recoveryRunResultColumn,
  startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt, finishedAt: heartbeatRuns.finishedAt,
  retryOfRunId: heartbeatRuns.retryOfRunId, scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
  runnerProfileJson: heartbeatRuns.runnerProfileJson, runtimeMode: heartbeatRuns.runtimeMode, controllerBootId: heartbeatRuns.controllerBootId,
};

export function staleWorkspaceHolderId(gap: unknown) {
  const failure = gap as { reason?: unknown; holderStale?: unknown; holderRunId?: unknown } | null;
  return failure?.reason === "shared_realization_unsupported" && failure.holderStale === true && typeof failure.holderRunId === "string"
    ? failure.holderRunId.trim() : null;
}

export async function originalWorkspaceWaiter(db: Db, companyId: string, issueId: string, agentId: string, id: unknown) {
  if (typeof id !== "string" || !isUuidLike(id)) return null;
  const { runnerProfileJson: _unused, ...columns } = issueRunColumns;
  const [waiter] = await db.select(columns).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id), eq(heartbeatRuns.issueId, issueId),
    eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, "configuration_incomplete"),
  ));
  return waiter ?? null;
}

// A fresh wake has no backoff. Even before its first handoff a warm retry
// can carry the prior session's process, which startup cleanup cannot retire.
export const scheduledWorkspaceRetry = sql`${heartbeatRuns.scheduledRetryReason} = 'transient_failure'
  and ${heartbeatRuns.scheduledRetryAt} is not null and ${heartbeatRuns.usageJson} #> '{budgetDispatch,handedOffAt}' is null
  and ${heartbeatRuns.processPid} is null and ${heartbeatRuns.processGroupId} is null and ${heartbeatRuns.processStartedAt} is null
  and ${heartbeatRuns.runnerProfileJson}->>'inheritedProcessIdentityRunId' is null`;

// Only an untouched selection can be settled after a monitor refusal. A
// same-run resume may already hold a lease even at provider attempt zero.
export const unclaimedWorkspaceStartup = and(eq(nativeRunFinalizations.phase, "observed"), eq(nativeRunFinalizations.attempt, 0),
  eq(nativeRunFinalizations.controllerGeneration, 0), isNull(nativeRunFinalizations.controllerBootId),
  isNull(nativeRunFinalizations.controllerPid), isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.leaseExpiresAt),
  isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.recoveryState), isNull(nativeRunFinalizations.nextAttemptAt),
  isNull(nativeRunFinalizations.failureCode));

// The scheduler's admission can predate a new board check. Reuse the same
// input receipts at promotion, queue claim and handoff, under the task lock.
export async function workspaceDispatchWait(db: Db, companyId: string, issueId: string, agentId: string,
  runId: string, context: Record<string, unknown>, now: Date): Promise<"approval" | "monitor" | null> {
  if (context.workspaceWaitIssueId !== issueId) return null;
  if (await hasPendingLinkedApproval(db, companyId, issueId)) return "approval";
  // A monitor can withhold the first handoff, never an existing native claim.
  // Read the durable attempt, not a retry reason inherited in wake context.
  const [issue] = await db.select({ id: issues.id, companyId: issues.companyId, conversationAgentId: issues.conversationAgentId,
    conversationSessionGeneration: issues.conversationSessionGeneration }).from(issues)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, issues.companyId),
      eq(heartbeatRuns.issueId, issues.id), eq(heartbeatRuns.agentId, agentId)))
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.issueId, issues.id))).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issueId), gt(issues.monitorNextCheckAt, now),
      scheduledWorkspaceRetry, inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"]),
      or(and(eq(heartbeatRuns.runtimeMode, "legacy"), isNull(nativeRunFinalizations.runId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativeIssueId, issueId), unclaimedWorkspaceStartup)),
    ));
  if (!issue) return null;
  const waiter = await originalWorkspaceWaiter(db, companyId, issueId, agentId, context.workspaceWaiterId);
  const holderId = staleWorkspaceHolderId(waiter?.resultJson?.configurationIncomplete);
  const wait = waiter && holderId ? await readWorkspaceWait(db, issue, waiter, holderId) : null;
  if (!wait || wait.stopped) return "monitor";
  if (wait.owed) return null;
  // A deliberate Retry joined to this exact run has no deferred delivery.
  // It is owed here, not on a later successor bearing the same workspace tag.
  const [joined] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, runId),
    eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "coalesced"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.finishedAt} is not null`,
    sql`${agentWakeupRequests.idempotencyKey} like 'task-retry:%'`, sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,schema}' = 'paperclip.task-retry.v1'`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${runId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,actorId}' = ${agentWakeupRequests.requestedByActorId}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,generationId}' = ${agentWakeupRequests.id}::text`,
    sql`${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is null`,
  )).limit(1);
  return joined ? null : "monitor";
}

// A scheduled row is legacy until runtime selection. Recheck the cancellation
// and retained execution evidence while admission owns the task and run.
export async function verifiedLegacyWorkspaceWait(tx: Db, scope: {
  companyId: string; issueId: string; agentId: string; runId: string; version: string;
}) {
  const [run] = await tx.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.agentId, scope.agentId), eq(heartbeatRuns.id, scope.runId),
    eq(heartbeatRuns.issueId, scope.issueId), eq(recoveryRunVersionColumn, scope.version),
  )).for("update");
  return Boolean(run && !recordedUserStop(run) && !personStopOutcome(run.resultJson) && !hasRequiredWorkspaceRecovery(run.resultJson)
    && await isPreDispatchReviewWaitVerified(tx, run));
}

/** Called with the issue locked. Selection persisted native state, not a
 * provider turn. Require both the dispatch refusal and settled preparation;
 * the coordinator and run locks keep the negative-work proof current. */
export async function verifiedNativeWorkspaceWait(tx: Db, scope: {
  companyId: string; issueId: string; agentId: string; runId: string; version: string;
}) {
  const { busy, coordinator } = await lockSourceCoordinator(tx, scope.companyId, scope.runId);
  return !busy && !!coordinator && coordinator.issueId === scope.issueId &&
    unstartedWorkspaceWait(tx, scope, coordinator, eq(recoveryRunVersionColumn, scope.version));
}

async function unstartedWorkspaceWait(tx: Db, scope: {
  companyId: string; issueId: string; agentId: string; runId: string;
}, coordinator: typeof nativeRunFinalizations.$inferSelect, fence: SQL) {
  const { companyId, issueId, agentId, runId } = scope;
  const [run] = await tx.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
    eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "cancelled"),
    eq(heartbeatRuns.errorCode, "issue_waiting_for_response"), fence,
  )).for("update");
  const result = run?.resultJson;
  const receipt = result?.preDispatchResponseWait as { version?: unknown; providerWorkStarted?: unknown } | undefined;
  if (!run || run.contextSnapshot?.workspaceWaitIssueId !== issueId || result?.stopReason !== run.errorCode || result?.timeoutSource !== "stale_queued_run_gate" ||
    receipt?.version !== 1 || receipt.providerWorkStarted !== false || typeof result.startupPreparationSettledAt !== "string" ||
    recordedUserStop(run) || personStopOutcome(result) || result.workspaceRestoreFailure || hasRequiredWorkspaceRecovery(result) ||
    run.runnerProfileJson?.nativeWorkspaceFinalizationOwner) return false;
  return await isCancelledNativeStartup(tx, run, coordinator) && await nativeRunHasNoProviderWork(tx, scope, runId);
}

/** A selected but never claimed startup otherwise blocks even Check now.
 * Close the coordinator, not the task or its check. The worker takes the
 * normal issue → coordinator → run locks, independent of retry admission. */
export async function settleNativeWorkspaceWait(db: Db, scope: {
  companyId: string; issueId: string; agentId: string; runId: string;
}) {
  const { companyId, issueId, runId } = scope;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    if (!task) return;
    const binding = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
      eq(nativeRunFinalizations.issueId, issueId), unclaimedWorkspaceStartup);
    const [coordinator] = await tx.select().from(nativeRunFinalizations).where(binding).for("update");
    if (!coordinator || !await unstartedWorkspaceWait(tx, scope, coordinator, scheduledWorkspaceRetry)) return;
    await notifyExecutionRunWork(tx, scope);
    await notifyNativeFinalizationWork(tx, scope);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, companyId);
    const now = new Date();
    await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_startup_cancelled",
      controlDeadlineAt: null, updatedAt: now }).where(binding);
    await tx.update(heartbeatRuns).set({ nativePhase: "terminal_failure", nativePhaseUpdatedAt: now, executionControlDeadlineAt: null })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  });
}

export async function readWorkspaceWait(db: Db,
  issue: Pick<typeof issues.$inferSelect, "companyId" | "id" | "conversationAgentId" | "conversationSessionGeneration">,
  waiter: { id: string; agentId: string; status: string; resultJson?: unknown }, holderId: string) {
  if (!isUuidLike(holderId) || holderId === waiter.id) return null;
  // The failure's issueId identifies the waiter, not the holder. A child
  // sharing its parent's workspace still needs the normal configuration step.
  const [holder] = await db.select({ ...issueRunColumns,
    acknowledgements: sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'`,
    parked: sql<boolean>`exists (select 1 from ${agentWakeupRequests} where
      ${pendingParkedInputCondition(issue, { companyId: issue.companyId, agentId: waiter.agentId })})`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, holderId),
    sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.nativeIssueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId') = ${issue.id}`));
  if (!holder) return null;
  // A stopped runner may fail closed instead of reaching cancelled. A later
  // user wake bound to this waiter is new direction; an automatic retry or
  // a comment without an admitted wake cannot overrule the recorded Stop.
  const waiterStop = recordedUserStop({ status: waiter.status, resultJson: waiter.resultJson as typeof holder.resultJson });
  const holderStop = recordedUserStop(holder);
  let stopped = Boolean(personStopOutcome(waiter.resultJson) || personStopOutcome(holder.resultJson) || waiterStop);
  if (!stopped && holderStop) {
    const boundary = userStopBoundaryAt(holder);
    const [newRequest] = boundary ? await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.wakeupRequestId, agentWakeupRequests.id))
      .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, waiter.id),
        eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, waiter.agentId),
        eq(agentWakeupRequests.runId, waiter.id), eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`, gt(agentWakeupRequests.requestedAt, boundary))).limit(1) : [];
    stopped = !newRequest;
  } else if (holder.status === "cancelled" && (holder.errorCode === "operator_interrupted"
    || ["user", "board"].includes(String(holder.resultJson?.cancelledByActorType)))) stopped = true;
  const owed = !stopped && (holder.parked || Boolean(holder.startedAt && await hasUnansweredInputSinceStart(db,
    { companyId: issue.companyId, issueId: issue.id, agentId: holder.agentId }, holder.startedAt,
    { ...holder.resultJson, queuedSteeringAcknowledgements: holder.acknowledgements })));
  return { holder, stopped, owed };
}
