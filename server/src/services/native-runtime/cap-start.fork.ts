import { and, desc, eq, exists, gt, inArray, ne, or, sql, isNull } from "drizzle-orm";
import { agentWakeupRequests, companyMemberships, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations,
  statusDecisions, workAssessments, type Db } from "@paperclipai/db";
import { notStopHeldAnswer } from "../../lib/person-stop-answer-hold.js";
import { redactNativeResultText } from "../../redaction.js";
import { logActivityAfterCommit, type ActivityPublication } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { NATIVE_AGENT_BLOCKER_HANDOFF_CODE } from "./native-agent-blocker.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { notifyScheduledRetryCancellation } from "../scheduled-retry-cancellation-notifications.js";
import { hasNewerIssueRun } from "./native-run-ownership.js";
import { INTERRUPTED_PREPARATION_RETRY_REASON } from "../execution-recovery-attempt.js";
import { readFailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, readPredecessorRetirementFallback, readReplaceBeforeReuseMarker } from "./predecessor-retirement.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { personStopOnLimitedRun } from "./native-person-stop-delivery.js";
import { CAP_START_MESSAGE, CAP_START_REFUSED, isRunLimitContinuationCode, NATIVE_TOOL_CALL_LIMIT_CODE, NATIVE_TOOL_CALL_LIMIT_HINT, NATIVE_TOOL_CALL_LIMIT_NOTICE } from "./native-tool-call-limit.js";
import { NATIVE_BLOCKER_SUPERSEDED_BY_QUEUED_REQUEST_CODE } from "./status-arbiter.js";

type Run = typeof heartbeatRuns.$inferSelect;
/** On a retry of a start that never reached its turn: the attempt it retries. The cap's rules go on with it. */
export const CAP_START_RETRY_KEY = "capStartRetryOfRunId";
/** On a continuation before its turn: a person's Stop on the finished run that it continues. That run's own result stays as it was. */
const STOPPED_BEFORE_START_KEY = "sourceRunStop";

/** The run whose per-run limit (tool calls, or writes to other tasks) this attempt continues, until its first turn is
 * reserved. Both links name the direct predecessor, so a copy of this context in a later run binds nothing. */
function capSource(run: Run): string | null {
  const context = run.contextSnapshot, source = context?.livenessContinuationSourceRunId;
  if (!run.retryOfRunId || typeof source !== "string" || run.resultJson?.firstTurnDispatchCommitted === true) return null;
  const link = isRunLimitContinuationCode(run.scheduledRetryReason) ? source : context?.[CAP_START_RETRY_KEY];
  return link === run.retryOfRunId ? source : null;
}
export function beforeCapTurn(run: Run) { return capSource(run) !== null; }

/** A person's Stop on the run, also one that came after its turn had ended: {requestedAt, userId}. */
const personStopSql = sql<{ userId?: string | null } | null>`coalesce(${heartbeatRuns.resultJson}->'personStop', ${heartbeatRuns.resultJson}->'personStopHeld',
  case when ${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user' then jsonb_build_object('userId', ${heartbeatRuns.resultJson}->>'cancelledByUserId') end)`;

/** A continuation fenced for waiting input before its turn. Its receipt is written only once its executor has left, so the
 * executor itself lets go of the run: whoever owns a finalization holds back the next run of the task. */
export function withdrawnBeforeTurn(run: Pick<Run, "resultJson">) {
  const fence = run.resultJson?.startupCancellation as { errorCode?: unknown } | null | undefined;
  return run.resultJson?.firstTurnDispatchCommitted !== true && fence?.errorCode === CAP_START_REFUSED;
}

/** Such a start is over here: its executor has given up exactly this claim, and under the fence no turn could begin. Nobody is left who
 * could confirm its Stop, so nobody is waited for; with several servers its own server's name still stands on the claim. */
export async function withdrawnStartLetGo(db: Pick<Db, "select">, run: Pick<Run, "id" | "companyId">, claim: { attempt: number }) {
  const [row] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, "native_retry_cancelled"), eq(nativeRunFinalizations.attempt, claim.attempt),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId)));
  return row !== undefined && withdrawnBeforeTurn(row);
}

/** How long the start waits for the stopped run's own clean-up, from the decision to continue. */
const CLEANUP_WAIT_MS = 30 * 60_000;
const CLEANUP_LATE_MESSAGE = "The run before stopped at a limit, and its clean-up did not finish within 30 minutes. Retry the task to go on.";

/** What waits for the task beside the continuation. A hold is a person's or another task's to lift and wins over input. */
async function waitsForTask(tx: Db, run: Run, issueId: string, source: string, executionState: typeof issues.$inferSelect["executionState"]) {
  // Use the same authorities as a new turn. Governance includes linked
  // approvals (also revision requests); child reports can be held by a
  // dispatcher claim or a queued run, not only by the deferred queue.
  const [{ pendingNativeGovernance }, { hasUnstartedChildReport }, { issueTreeControlService }, { listIssueDependencyReadinessMap }, { getExecutionBlocker }] = await Promise.all([
    import("./native-governance.js"), import("./native-child-completion-delivery.js"), import("../issue-tree-control.js"),
    import("../issues.js"), import("../execution-blocker.js"),
  ]);
  const scope = { companyId: run.companyId, issueId, agentId: run.agentId };
  if (await pendingNativeGovernance({ db: tx, ...scope, runId: run.id, executionState })
    || await issueTreeControlService(tx).getActivePauseHoldGate(run.companyId, issueId)
    || !(await listIssueDependencyReadinessMap(tx, run.companyId, [issueId])).get(issueId)?.isDependencyReady
    || await getExecutionBlocker(tx, run.companyId, issueId, { recoveryHoldOnly: true, resumingNativeRunId: run.id })) return "hold";
  const [question] = await tx.execute(sql`select 1 from ${issueThreadInteractions}
    where company_id = ${run.companyId} and issue_id = ${issueId} and kind = 'ask_user_questions'
      and status = 'pending' and (dismissed_at is null or source_run_id = ${source}) limit 1`);
  if (question) return "hold";
  if (await hasUnstartedChildReport(tx, scope)) return "input";
  // Input that only a run started otherwise may take along starts nothing itself: the continuation takes it.
  // An answer that its author's Stop holds starts nothing either, until that person's next message.
  const [wake] = await tx.execute(sql`select 1 from ${agentWakeupRequests}
    where company_id = ${run.companyId} and agent_id = ${run.agentId} and run_id is null
      and status in ('queued', 'claimed', 'deferred_issue_execution') and payload->>'issueId' = ${issueId}
      and coalesce(payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb and ${notStopHeldAnswer} limit 1`);
  return wake ? "input" : null;
}

/**
 * Input that waits at the limit is the continuation: its own run goes on where the stopped turn stood, and this note tells it so.
 * The words are those of the withdrawn continuation, whatever stopped the turn: a fixed sentence, because this run can act for another
 * person than the stopped one. Said to the next turn of the task only, in the same conversation, and never after a person's Stop.
 */
export async function stoppedTurnNote(db: Db, input: { companyId: string; issueId: string | null; agentId: string | null | undefined; runId: string | null | undefined;
  /** The run was asked for as a new conversation. */ freshSession?: boolean }) {
  if (!input.issueId || !input.agentId || !input.runId || input.freshSession) return null;
  const runsOfTask = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.issueId, input.issueId),
    eq(heartbeatRuns.agentId, input.agentId), ne(heartbeatRuns.id, input.runId));
  const [turn] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, sessionId: heartbeatRuns.nativeSessionId,
    stop: personStopSql, savedSessionId: sql<string | null>`(select saved.session_params_json->>'sessionId' from agent_task_sessions saved
      where saved.company_id = ${input.companyId} and saved.agent_id = ${input.agentId} and saved.task_key = ${input.issueId}
      order by saved.updated_at desc limit 1)` }).from(heartbeatRuns)
    .where(and(runsOfTask, sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  // After /new or a reset the next turn knows nothing of the stopped one.
  if (!turn || turn.stop || !turn.sessionId || turn.savedSessionId !== turn.sessionId) return null;
  const [withdrawn] = await db.select({ reason: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'livenessContinuationReason'`,
    instruction: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'livenessContinuationInstruction'` }).from(heartbeatRuns)
    // The task's page withdraws the continuation itself when a comment is sent (scheduled_retry_superseded).
    .where(and(runsOfTask, gt(heartbeatRuns.createdAt, turn.createdAt), eq(heartbeatRuns.status, "cancelled"),
      inArray(heartbeatRuns.errorCode, [CAP_START_REFUSED, "scheduled_retry_superseded"]), sql`${personStopSql} is null`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  // Another person or task may have held it meanwhile: say nothing of what blocks the task.
  if (withdrawn?.instruction) return { ...withdrawn, instruction: withoutBlockClaim(withdrawn.instruction) };
  // Input that waited already when the limit was judged: no continuation was made at all (status-arbiter.ts).
  const [yielded] = await db.select({ id: statusDecisions.id }).from(statusDecisions).where(and(eq(statusDecisions.companyId, input.companyId),
    eq(statusDecisions.runId, turn.id), inArray(statusDecisions.reasonCode, [NATIVE_BLOCKER_SUPERSEDED_BY_QUEUED_REQUEST_CODE, "native_child_completion_pending"]),
    exists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, turn.id), eq(heartbeatRunEvents.eventType, NATIVE_TOOL_CALL_LIMIT_NOTICE.eventType),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'category' = ${NATIVE_TOOL_CALL_LIMIT_NOTICE.value}`))))).limit(1);
  return yielded ? { reason: NATIVE_TOOL_CALL_LIMIT_CODE, instruction: withoutBlockClaim(NATIVE_TOOL_CALL_LIMIT_HINT) } : null;
}
const withoutBlockClaim = (instruction: string) => instruction.replace(/(?:;| and) nothing is blocked\./, ".");

/** Called with the task and attempt locked, before the first turn reservation.
 * A cap is an opportunity to continue, never permission to wait ahead of input
 * or reverse a later task decision. Only the original owner can restore its wait. */
export async function capStart(tx: Db, run: Run, cause: "check" | "input" | "contention" | "refusal",
  publications?: ActivityPublication[]) {
  const source = capSource(run), issueId = run.issueId;
  // A second try has its own retry reason; its context still names the limit that the source reached.
  const limitCode = isRunLimitContinuationCode(run.scheduledRetryReason) ? run.scheduledRetryReason : run.contextSnapshot?.livenessContinuationReason;
  if (!source || !issueId || !isRunLimitContinuationCode(limitCode)) return "ordinary";
  if (run.resultJson?.startupCancellation || run.resultJson?.personStop || run.resultJson?.personStopHeld ||
      nativeRunHasStopRequest(run.resultJson)) return "stopping";
  const [prior] = await tx.select({ status: heartbeatRuns.status, executionState: issues.executionState,
    executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId,
    decisionId: statusDecisions.id, assessmentId: workAssessments.id, appliedAt: statusDecisions.appliedAt,
    externalBlock: sql<boolean>`${workAssessments.assessmentJson}->'blocker' @> '{"ownerKind":"external","scope":"task_wide"}'::jsonb`,
    action: sql<string | null>`${workAssessments.assessmentJson}#>>'{blocker,unblockAction}'` })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(statusDecisions, eq(statusDecisions.id, nativeRunFinalizations.decisionId))
    .innerJoin(workAssessments, eq(workAssessments.id, nativeRunFinalizations.assessmentId))
    .innerJoin(issues, eq(issues.id, nativeRunFinalizations.issueId)).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, source), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.phase, "committed"), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.reasonCode, limitCode), eq(workAssessments.priorStatusVersion, issues.statusVersion),
      sql`${workAssessments.priorDecisionId} is not distinct from ${issues.lastStatusDecisionId}`,
      eq(issues.status, "in_progress"), eq(issues.assigneeAgentId, run.agentId), eq(issues.companyId, run.companyId)));
  // A person can press Stop on the run they still see, after the continuation was decided. It is meant for what follows too:
  // written on that run while it was still ending, or on this attempt once the run was over (stopContinuationOf).
  // A second try also follows the attempt whose start failed. The attempt then ends as one that a person stopped, so nothing else
  // starts the task either. These rows are read after the status above: a Stop on a live run is on it before the run is over.
  const earlier = await tx.select({ id: heartbeatRuns.id, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), inArray(heartbeatRuns.id, [source, run.retryOfRunId!])));
  // Only a second try inherits the Stop on its failed start, never a later link of the chain.
  const failedStart = earlier.find(before => before.id !== source);
  let stop = (failedStart?.resultJson?.[STOPPED_BEFORE_START_KEY] ?? run.resultJson?.[STOPPED_BEFORE_START_KEY]) as
    { userId?: string | null } | null | undefined;
  for (const before of earlier) stop ??= await personStopOnLimitedRun(tx, { id: before.id, companyId: run.companyId }, before.resultJson);
  if (stop) {
    const mark = { cancelledByActorType: "user", cancelledByUserId: stop.userId ?? null };
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
    run.resultJson = { ...run.resultJson, ...mark }; // The caller writes this row next, from what it holds.
  }
  const ownsTask = !stop && prior && [prior.executionRunId, prior.checkoutRunId].every(id => !id || [run.id, run.retryOfRunId, source].includes(id));

  // Both services depend on heartbeat. Resolve them only on the cap path.
  const [{ issueService, TERMINAL_HEARTBEAT_RUN_STATUSES }, { hasPendingRunCleanup }] = await Promise.all([
    import("../issues.js"), import("../execution-blocker.js"),
  ]);
  const sourceSettled = ownsTask && TERMINAL_HEARTBEAT_RUN_STATUSES.has(prior.status) &&
    [prior.executionRunId, prior.checkoutRunId].every(id => !id || id === run.id) &&
    !await hasPendingRunCleanup(tx, run.companyId, source, { ignoreHeldReusableLease: prior.status === "succeeded" });
  const waiting = ownsTask ? await waitsForTask(tx, run, issueId, source, prior.executionState) : null;
  if (cause === "check" && ownsTask && waiting === null) {
    if (sourceSettled) return "quiet";
    // The stopped run is still putting its things away. That is no reason to give up: the same attempt is tried again.
    if (["scheduled_retry", "queued"].includes(run.status) && prior.appliedAt && Date.now() - prior.appliedAt.getTime() < CLEANUP_WAIT_MS) return "cleanup";
  }
  // Claim may have started sandbox setup. Fence reservation under these
  // locks, then let normal Stop settlement prove termination and drain input.
  if (run.status === "running") {
    const { runCancellationFenceSql } = await import("../heartbeat/run-control.js");
    await tx.update(heartbeatRuns).set({ resultJson: runCancellationFenceSql({
      cancellation: requestedRunCancellation({}, CAP_START_MESSAGE), errorCode: CAP_START_REFUSED, preserveCancellation: true,
    }) }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  }
  if (stop) return "stopped";
  if (!ownsTask) return "superseded";
  // The waiting or arriving input's own run is the continuation (stoppedTurnNote). The task stays in progress for it.
  if (waiting === "input" || (waiting === null && cause === "input")) return "handed_over";
  const reported = typeof prior.action === "string" && prior.action.trim() ? redactNativeResultText(prior.action) : CAP_START_MESSAGE;
  // Say why it ends here. What the run itself had asked of somebody outside still stands beside it.
  const action = cause !== "check" || waiting !== null || run.status === "running" ? reported
    : prior.externalBlock ? `${CLEANUP_LATE_MESSAGE} ${reported}` : CLEANUP_LATE_MESSAGE;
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
    error: CAP_START_MESSAGE, errorCode: CAP_START_REFUSED }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).returning();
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
  & Partial<Pick<Run, "contextSnapshot">>, reconciliationActionId?: string | null, retryReason?: string) {
  if (!candidate.scheduledRetryReason || !candidate.issueId) return false;
  const issueId = candidate.issueId;
  if (!isRunLimitContinuationCode(candidate.scheduledRetryReason)) {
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
    const freshBoxNext = isRunLimitContinuationCode(run.scheduledRetryReason) && run.status === "failed" &&
      readPredecessorRetirementFallback(run.resultJson) !== null;
    const result = await capStart(tx as unknown as Db, run, freshBoxNext ? "check" : "contention");
    if (result === "quiet") return false;
    // Only the bounded scheduler can save this second try. Its start records the cancellation just as
    // it does when Stop arrives after scheduling. No other recovery path may replace a stopped run.
    if (result === "stopped" && freshBoxNext && retryReason === INTERRUPTED_PREPARATION_RETRY_REASON &&
        run.resultJson?.[STOPPED_BEFORE_START_KEY]) return false;
    if ((result === "restored" || result === "handed_over") && run.status === "cancelled") await tx.update(heartbeatRuns).set({ errorCode: CAP_START_REFUSED, error: CAP_START_MESSAGE })
      .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
    return true;
  });
}

/** A person's Stop on a run that is over already is meant for its continuation. It is written on the continuation, which its start asks
 * (capStart) under the same locks, the task's first; the caller withdraws one that still waits. Null when there is none, or its turn is reserved.
 * The first Stop stands: pressed again, it writes nothing ("standing"). */
export async function stopContinuationOf(db: Db, stopped: Pick<Run, "id" | "companyId" | "nativeIssueId">, press: { pressedAt: string; userId: string | null }): Promise<"written" | "standing" | null> {
  const issueId = stopped.nativeIssueId;
  if (!issueId) return null;
  return db.transaction(async tx => {
    const [task] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, stopped.companyId))).for("no key update");
    if (!task) return null;
    const onTask = and(eq(heartbeatRuns.companyId, stopped.companyId), eq(heartbeatRuns.issueId, issueId));
    // Its continuation, or the second try of one whose start failed.
    let next = (await tx.select().from(heartbeatRuns).where(and(onTask,
      inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"]), or(eq(heartbeatRuns.retryOfRunId, stopped.id),
        sql`${heartbeatRuns.contextSnapshot}->>'livenessContinuationSourceRunId' = ${stopped.id}`))).for("no key update")).find(beforeCapTurn);
    if (!next) {
      // Failure precedes the fallback receipt. Until the scheduler transfers the task claim, a Stop on
      // the first attempt or its source belongs on that attempt. Never follow a copied context here.
      const first = (await tx.select().from(heartbeatRuns).where(and(onTask, eq(heartbeatRuns.status, "failed"),
        task.executionRunId ? eq(heartbeatRuns.id, task.executionRunId) : undefined,
        or(eq(heartbeatRuns.id, stopped.id), eq(heartbeatRuns.retryOfRunId, stopped.id)))).for("no key update"))
        .find(run => isRunLimitContinuationCode(run.scheduledRetryReason) && beforeCapTurn(run));
      // The terminal claim can be cleared before scheduling. Then use the scheduler's own supersession check.
      if (!first || (!task.executionRunId && await hasNewerIssueRun(tx as unknown as Db,
        { companyId: stopped.companyId, issueId, runId: first.id }))) return null;
      if (first.errorCode !== NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE && !readFailedBeforeProviderTurnRecord(first.runnerProfileJson) &&
          !readPredecessorRetirementFallback(first.resultJson)) {
        // A workspace refusal can mask the retirement error. Before writing the failure, the heartbeat
        // already marked this attempt's lease for replacement. A provider failure alone is not enough.
        const leases = await tx.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(
          eq(environmentLeases.companyId, stopped.companyId), eq(environmentLeases.heartbeatRunId, first.id)));
        if (!leases.some(lease => readReplaceBeforeReuseMarker(lease.metadata)?.runId === first.id)) return null;
      }
      next = first;
    }
    if (next.resultJson?.[STOPPED_BEFORE_START_KEY]) return "standing";
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      ${JSON.stringify({ [STOPPED_BEFORE_START_KEY]: { requestedAt: press.pressedAt, userId: press.userId } })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, next.companyId), eq(heartbeatRuns.id, next.id)));
    return "written";
  });
}

/** The Stop came between the decision to continue and the run's end: take the waiting continuation back at once, so that the page
 * announces nothing that will not happen. */
export async function withdrawContinuationOfStoppedRun(db: Db, source: Pick<Run, "id" | "companyId">, issueId: string) {
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, source.companyId))).for("update");
    const [stopped] = await tx.select({ stop: personStopSql }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, source.id)));
    if (!stopped?.stop) return;
    const [next] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, source.companyId),
      eq(heartbeatRuns.retryOfRunId, source.id), eq(heartbeatRuns.status, "scheduled_retry"))).limit(1).for("update");
    if (!next || !beforeCapTurn(next)) return;
    const now = new Date(), message = "Cancelled by a user";
    await notifyExecutionRunWork(tx as unknown as Db, { companyId: next.companyId, runId: next.id });
    await notifyScheduledRetryCancellation(tx as unknown as Db, { companyId: next.companyId, runId: next.id });
    await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: message, errorCode: "cancelled",
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ cancelledByActorType: "user", cancelledByUserId: stopped.stop.userId ?? null })}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, next.companyId), eq(heartbeatRuns.id, next.id)));
    if (next.wakeupRequestId) await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: message })
      .where(and(eq(agentWakeupRequests.companyId, next.companyId), eq(agentWakeupRequests.id, next.wakeupRequestId), eq(agentWakeupRequests.runId, next.id)));
    // The same two lines as for a waiting continuation that the Stop route itself takes back.
    await appendHeartbeatRunEvent(tx as unknown as Db, { companyId: next.companyId, runId: next.id, agentId: next.agentId, eventType: "lifecycle",
      stream: "system", level: "info", message: "run cancelled", payload: { stoppedRunId: source.id } });
    await logActivityAfterCommit(tx, { companyId: next.companyId, actorType: "user", actorId: stopped.stop.userId ?? "board", action: "heartbeat.cancelled",
      entityType: "heartbeat_run", entityId: next.id, details: { agentId: next.agentId } });
  });
}
