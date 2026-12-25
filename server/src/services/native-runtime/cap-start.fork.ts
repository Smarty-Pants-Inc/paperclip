import { and, eq, exists, sql } from "drizzle-orm";
import { agentWakeupRequests, companyMemberships, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations,
  nativeRunResults, statusDecisions, workAssessments, type Db } from "@paperclipai/db";
import { redactNativeResultText } from "../../redaction.js";
import type { ActivityPublication } from "../activity-log.js";
import { NATIVE_AGENT_BLOCKER_HANDOFF_CODE } from "./native-agent-blocker.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { notifyScheduledRetryCancellation } from "../scheduled-retry-cancellation-notifications.js";
import { hasNewerIssueRun } from "./native-run-ownership.js";
import { readPredecessorRetirementFallback } from "./predecessor-retirement.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE } from "./native-tool-call-limit.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

type Run = typeof heartbeatRuns.$inferSelect;
/** On a retry of a start that never reached its turn: the attempt it retries. The cap's rules go on with it. */
export const CAP_START_RETRY_KEY = "capStartRetryOfRunId";

/** The run whose cap this attempt continues, until its first turn is reserved. Both links name the direct
 * predecessor, so a copy of this context in a later run binds nothing. */
function capSource(run: Run): string | null {
  const context = run.contextSnapshot, source = context?.livenessContinuationSourceRunId;
  if (!run.retryOfRunId || typeof source !== "string" || run.resultJson?.firstTurnDispatchCommitted === true) return null;
  const link = run.scheduledRetryReason === NATIVE_TOOL_CALL_LIMIT_CODE ? source : context?.[CAP_START_RETRY_KEY];
  return link === run.retryOfRunId ? source : null;
}
export function beforeCapTurn(run: Run) { return capSource(run) !== null; }

/** Called with the task and attempt locked, before the first turn reservation.
 * A cap is an opportunity to continue, never permission to wait ahead of input
 * or reverse a later task decision. Only the original owner can restore its wait. "crash" checks the same, but for messages that
 * wait: the start after a crash has its own rule for them. Only the system's report of the limit itself is not a separate block. */
export async function capStart(tx: Db, run: Run, cause: "check" | "crash" | "input" | "contention" | "refusal",
  publications?: ActivityPublication[]) {
  const source = capSource(run), issueId = run.issueId;
  if (!source || !issueId) return "ordinary";
  if (run.resultJson?.startupCancellation || run.resultJson?.personStop || run.resultJson?.personStopHeld ||
      nativeRunHasStopRequest(run.resultJson)) return "stopping";
  const [prior] = await tx.select({ status: heartbeatRuns.status, executionState: issues.executionState,
    executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId,
    decisionId: statusDecisions.id, assessmentId: workAssessments.id, appliedAt: statusDecisions.appliedAt,
    externalBlock: sql<boolean>`${workAssessments.assessmentJson}->'blocker' @> '{"ownerKind":"external","scope":"task_wide"}'::jsonb`,
    // The assessment names the owner, but only the result that produced it carries the reason.
    capBlock: cause === "crash" ? sql<boolean>`${workAssessments.assessmentJson}#>>'{blocker,ownerKind}' = 'system'
      and exists (select 1 from ${nativeRunResults} where ${nativeRunResults.id} = ${nativeRunFinalizations.resultId}
        and ${nativeRunResults.companyId} = ${run.companyId} and ${nativeRunResults.runId} = ${source} and ${nativeRunResults.issueId} = ${issueId}
        and ${nativeRunResults.resultJson}#>>'{result,blocker,reasonCode}' = 'run_tool_call_limit_reached')` : sql<boolean>`false`,
    action: sql<string | null>`${workAssessments.assessmentJson}#>>'{blocker,unblockAction}'` })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(statusDecisions, eq(statusDecisions.id, nativeRunFinalizations.decisionId))
    .innerJoin(workAssessments, eq(workAssessments.id, nativeRunFinalizations.assessmentId))
    .innerJoin(issues, eq(issues.id, nativeRunFinalizations.issueId)).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, source), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.phase, "committed"), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.reasonCode, NATIVE_TOOL_CALL_LIMIT_CODE), eq(workAssessments.priorStatusVersion, issues.statusVersion),
      sql`${workAssessments.priorDecisionId} is not distinct from ${issues.lastStatusDecisionId}`,
      eq(issues.status, "in_progress"), eq(issues.assigneeAgentId, run.agentId), eq(issues.companyId, run.companyId)));
  const ownsTask = prior && [prior.executionRunId, prior.checkoutRunId].every(id => !id || [run.id, run.retryOfRunId, source].includes(id));

  // Both services depend on heartbeat. Resolve them only on the cap path.
  const [{ issueService, listIssueDependencyReadinessMap, TERMINAL_HEARTBEAT_RUN_STATUSES }, { hasPendingRunCleanup, getExecutionBlocker }] = await Promise.all([
    import("../issues.js"), import("../execution-blocker.js"),
  ]);
  const sourceSettled = ownsTask && TERMINAL_HEARTBEAT_RUN_STATUSES.has(prior.status) &&
    !await hasPendingRunCleanup(tx, run.companyId, source, { ignoreHeldReusableLease: prior.status === "succeeded" });
  if (sourceSettled && (cause === "check" || cause === "crash" && !prior.externalBlock && (!prior.action?.trim() || prior.capBlock))) {
    // Use the same authorities as a new turn. Governance includes linked
    // approvals (also revision requests); child reports can be held by a
    // dispatcher claim or a queued run, not only by the deferred queue.
    const [{ pendingNativeGovernance }, { hasUnstartedChildReport }, { issueTreeControlService }] = await Promise.all([
      import("./native-governance.js"), import("./native-child-completion-delivery.js"), import("../issue-tree-control.js"),
    ]);
    const scope = { companyId: run.companyId, issueId, agentId: run.agentId };
    const waiting = await pendingNativeGovernance({ db: tx, ...scope, runId: run.id, executionState: prior.executionState })
      || await hasUnstartedChildReport(tx, scope)
      || await issueTreeControlService(tx).getActivePauseHoldGate(run.companyId, issueId)
      || !(await listIssueDependencyReadinessMap(tx, run.companyId, [issueId])).get(issueId)?.isDependencyReady
      || await getExecutionBlocker(tx, run.companyId, issueId, { recoveryHoldOnly: true, resumingNativeRunId: run.id });
    const [input] = waiting ? [] : await tx.execute(sql`select 1 where (${cause === "check"}::boolean and exists (select 1 from ${agentWakeupRequests}
      where company_id = ${run.companyId} and agent_id = ${run.agentId} and run_id is null
        and status in ('queued', 'claimed', 'deferred_issue_execution') and payload->>'issueId' = ${issueId}))
      or exists (select 1 from ${issueThreadInteractions}
      where company_id = ${run.companyId} and issue_id = ${issueId} and kind = 'ask_user_questions'
        and status = 'pending' and (dismissed_at is null or source_run_id = ${source}))`);
    if (!waiting && !input) return "quiet";
  }
  // Claim may have started sandbox setup. Fence reservation under these
  // locks, then let normal Stop settlement prove termination and drain input.
  if (run.status === "running") {
    const { runCancellationFenceSql } = await import("../heartbeat/run-control.js");
    await tx.update(heartbeatRuns).set({ resultJson: runCancellationFenceSql({
      cancellation: requestedRunCancellation({}, CAP_START_MESSAGE), errorCode: CAP_START_REFUSED, preserveCancellation: true,
    }) }).where(eq(heartbeatRuns.id, run.id));
  }
  if (!ownsTask) return "superseded";
  const action = typeof prior.action === "string" && prior.action.trim() ? redactNativeResultText(prior.action) : CAP_START_MESSAGE;
  // Restore the reporting run's block, not a new wait by the cancelled attempt.
  // Dependency recovery needs both the author and the original boundary: only a
  // prerequisite completed after that decision should wake this task again.
  const restored = await issueService(tx).updateForCompany(issueId, run.companyId, {
    status: "blocked", lastStatusDecisionId: prior.decisionId, unblockDescriptor: { owner: "board", action },
    beforeLockedUpdate: async (_tx, _issue, patch) => {
      if (prior.appliedAt) patch.blockedTransitionAt = prior.appliedAt;
    },
    expectedExecutionLock: { executionRunId: prior.executionRunId, checkoutRunId: prior.checkoutRunId,
      keepUntilSettlement: run.status === "running" || !sourceSettled } }, tx, publications);
  if (!restored) return "superseded";
  const { logActivityAfterCommit } = await import("../activity-log.js");
  await logActivityAfterCommit(tx, {
    companyId: run.companyId, actorType: "system", actorId: "native-status-committer", action: "issue.updated",
    entityType: "issue", entityId: issueId, issueId, runId: source,
    details: { source: "native_status_decision", assessmentId: prior.assessmentId, decisionId: prior.decisionId,
      fromStatus: "in_progress", toStatus: "blocked",
      reasonCode: prior.externalBlock ? NATIVE_AGENT_BLOCKER_HANDOFF_CODE : CAP_START_REFUSED,
      effectCount: 2 }, // status projection and board blocker binding
  });
  return "restored";
}

/** The caller holds the task lock and saves the person's own receipt in
 * this transaction. A claimed writer is fenced, never declared stopped. */
export async function withdrawCapForRetry(tx: Db, candidate: Run) {
  const [run] = await tx.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, candidate.companyId), eq(heartbeatRuns.id, candidate.id),
  )).for("update");
  if (!run || !beforeCapTurn(run) || !["scheduled_retry", "queued", "running"].includes(run.status)) return null;
  const result = await capStart(tx, run, "input");
  if (result === "stopping") return null;
  if (run.status === "running") return run;
  const now = new Date();
  await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
  await notifyScheduledRetryCancellation(tx, { companyId: run.companyId, runId: run.id });
  const [withdrawn] = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now,
    error: CAP_START_MESSAGE, errorCode: CAP_START_REFUSED }).where(eq(heartbeatRuns.id, run.id)).returning();
  if (run.wakeupRequestId) await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now,
    updatedAt: now, error: CAP_START_MESSAGE }).where(and(eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id)));
  return withdrawn;
}

/** An operator can independently authorize delivery. Only the operator
 * writer stamps this exact action. On older decisions the coordinator's
 * receipt is run-wide, so also require a board identity on this action. */
async function operatorAuthorized(tx: Db, run: Run, actionId: string) {
  const decision = sql`${issueRecoveryActions.evidence}->'executionReconciliation'`;
  const [action] = await tx.select({ stamp: sql<string | null>`${decision}->>'operatorActionId'`,
    actor: sql<string | null>`${decision}->>'actorId'` }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, run.issueId!),
    eq(issueRecoveryActions.id, actionId), eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'pending'`, sql`${decision}->>'runId' = ${run.id}`));
  if (!action?.actor) return false;
  if (action.stamp !== null) return action.stamp === actionId;
  const [legacy] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
    sql`${nativeRunFinalizations.failureDetail}->>'replacementDenied' = 'operator_reconciled'`,
    action.actor === "local-board" ? undefined : exists(tx.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
      eq(companyMemberships.companyId, run.companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, action.actor))))));
  return Boolean(legacy);
}

/** A terminal attempt that never reserved the turn cannot lend its cap
 * authority to a replacement, regardless of the scheduler's retry reason. */
export async function refuseCapRetry(db: Db, candidate: Pick<Run, "id" | "companyId" | "issueId" | "scheduledRetryReason">
  & Partial<Pick<Run, "contextSnapshot">>, reconciliationActionId?: string | null) {
  if (!candidate.scheduledRetryReason || !candidate.issueId) return false;
  const issueId = candidate.issueId;
  if (candidate.scheduledRetryReason !== NATIVE_TOOL_CALL_LIMIT_CODE) {
    // The second try has its own retry reason. Only its key says that it still carries a cap.
    // Every other retry passes here too, so read the key from the row. Ask the database only for a row without its context.
    const keyed = candidate.contextSnapshot !== undefined ? Boolean(candidate.contextSnapshot?.[CAP_START_RETRY_KEY]) :
      (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, candidate.companyId),
        eq(heartbeatRuns.id, candidate.id), sql`${heartbeatRuns.contextSnapshot} ? ${CAP_START_RETRY_KEY}`))).length > 0;
    if (!keyed) return false;
  }
  return db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, candidate.companyId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, candidate.companyId),
      eq(heartbeatRuns.id, candidate.id))).for("update");
    if (!run || run.issueId !== issueId || !beforeCapTurn(run)) return false;
    if (reconciliationActionId && await operatorAuthorized(tx as unknown as Db, run, reconciliationActionId)) return false;
    // A late disposition may still name this attempt after another run
    // took over. It may not enqueue, but no longer owns a status change.
    if (!["cancelled", "failed", "interrupted", "timed_out"].includes(run.status) ||
      await hasNewerIssueRun(tx as unknown as Db, { companyId: run.companyId, issueId, runId: run.id })) return true;
    // The server recorded that this start did no provider work and that the next attempt takes a fresh box.
    // While nothing else waits on the task, the continuation keeps that second try, as any other run does.
    // It has no third one: recovery's own next run knows nothing of the cap and would start over a later decision.
    const freshBoxNext = run.scheduledRetryReason === NATIVE_TOOL_CALL_LIMIT_CODE && run.status === "failed" &&
      readPredecessorRetirementFallback(run.resultJson) !== null;
    // The provider fell while it opened the saved conversation. The system starts again in it, as after any other run's crash. That
    // start checks the task's last decision itself, and the conversation is whole.
    const crashed = run.scheduledRetryReason === NATIVE_TOOL_CALL_LIMIT_CODE && run.status === "failed" && run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE;
    const result = await capStart(tx as unknown as Db, run, freshBoxNext ? "check" : crashed ? "crash" : "contention");
    if (result === "quiet") return false;
    if (result === "restored" && run.status === "cancelled") await tx.update(heartbeatRuns).set({ errorCode: CAP_START_REFUSED, error: CAP_START_MESSAGE })
      .where(eq(heartbeatRuns.id, run.id));
    return true;
  });
}
