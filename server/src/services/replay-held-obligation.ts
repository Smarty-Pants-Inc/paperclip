import { and, desc, eq, gte, inArray, isNull, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, personStopReceipts, type Db, type issues } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import type { SavedDecision } from "./saved-receipt-authority.js";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId">;

/** There is no queued primary yet. A Stop on the source or an intervening
 * attempt (even a resource wait) wins before we record or admit a turn. */
export async function replayStopped(tx: Db, task: Task, agentId: string, sourceRunId: string | null, since: Date) {
  const attempts = await tx.select({ run: heartbeatRuns, receipt: personStopReceipts.runId }).from(heartbeatRuns)
    .leftJoin(personStopReceipts, eq(personStopReceipts.runId, heartbeatRuns.id)).where(and(
      eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id), eq(heartbeatRuns.agentId, agentId),
      or(sourceRunId ? eq(heartbeatRuns.id, sourceRunId) : undefined, gte(heartbeatRuns.finishedAt, since), isNull(heartbeatRuns.finishedAt))));
  const { hasRequestedStopMark } = await import("./explicit-native-continuation.js");
  return attempts.some(({ run, receipt }) => receipt || hasRequestedStopMark(run));
}

export function replayTurn(task: Task) {
  // The same transaction restores a failure-owned block to todo. The
  // status trigger advances the version on that transition only.
  const restoring = task.status === "blocked";
  return { status: restoring ? "todo" : task.status,
    statusVersion: task.statusVersion + (restoring ? 1 : 0), lastStatusDecisionId: task.lastStatusDecisionId };
}

/** Under the task lock, retain the original decision until the fresh wake has
 * its own id. A board restoration is a new grant, never a replay of a Stop. */
export async function replayAdmission(tx: Db, task: Task, agentId: string, sourceRunId: string, evidence: Record<string, unknown>) {
  const prior = parseObject(evidence.replayTurn);
  const operator = Boolean(evidence.replayDisposition);
  if (!operator && !evidence.replayTurn) return null;
  const recordedAt = parseObject(evidence.executionReconciliation).recordedAt;
  if (typeof recordedAt !== "string" || !["todo", "in_progress"].includes(task.status)
    || (!operator && (prior.status !== task.status || prior.statusVersion !== task.statusVersion
      || prior.lastStatusDecisionId !== task.lastStatusDecisionId))
    || await replayStopped(tx, task, agentId, operator ? null : sourceRunId, new Date(recordedAt))) return false;
  // Use the saved-comment checkout policy: this is neither the answer to a
  // question nor authority to reopen a dependency block. The system receipt
  // is not a user's message and must never be rearmed as one on cancellation.
  return { ...replayTurn(task), sourceRunId, kind: "comment", wait: { reason: "replay_continuation" } } satisfies Omit<SavedDecision, "wakeId">;
}

/** File evidence is not a request to work. This wait belongs to the resolved
 * decision, not the age (or even the existence) of a deferred input. */
export function waitingAfterRepair() {
  const evidence = issueRecoveryActions.evidence;
  return sql`(${evidence} ? 'replayDisposition' and ${evidence}->>'continuationDelivery' = 'not_requested'
    and ${evidence}#>>'{executionReconciliation,workspaceRepairEvidence}' is not null
    and not (${evidence} ? 'replayReleasedByRunId'))`;
}

/** Called after locking the task. Find the hold even if its original system
 * delivery went stale: the saved input still needs its own authority. */
export async function replayWait(tx: Db, task: Task, agentId: string) {
  const a = issueRecoveryActions, w = agentWakeupRequests;
  // A blocking edit can also wake an already-satisfied prerequisite. The
  // carrier still owns the input until its stale cancellation hands it back.
  const inFlight = task.status === "blocked" ? sql`(${w.status} = 'coalesced' and exists (
    select 1 from heartbeat_runs r where r.company_id = ${task.companyId} and r.id = ${w.runId}
      and r.agent_id = ${agentId} and r.status in ('queued', 'running', 'scheduled_retry')
      and r.context_snapshot#>>'{savedPersonDecision,wait,reason}' = 'replay_continuation'))` : sql`false`;
  const [action] = await tx.select({ id: a.id, evidence: a.evidence, repair: sql<boolean>`${waitingAfterRepair()}` })
    .from(a).where(and(eq(a.companyId, task.companyId), eq(a.sourceIssueId, task.id), eq(a.returnOwnerAgentId, agentId),
      eq(a.status, "resolved"), sql`${a.evidence} ?| array['replayDisposition', 'replayTurn']`,
      or(waitingAfterRepair(), sql`${a.evidence}->>'continuationDelivery' = 'pending'`,
        sql`exists (select 1 from ${w} where ${w.companyId} = ${task.companyId} and ${w.agentId} = ${agentId}
          and ((${w.status} = 'deferred_issue_execution' and ${w.runId} is null) or ${inFlight}) and ${w.payload}->>'issueId' = ${task.id}
          and ${w.payload} ? 'replayInputOnlyAt' and ${w.payload}#>>'{executionWait,recoveryActionId}' = ${a.id}::text)`)))
    .orderBy(desc(a.updatedAt), desc(a.id)).limit(1).for("update");
  return action;
}

/** The queue has already checked the Retry receipt. A message or a move to
 * todo must come from the committed author, not just a user-labelled wake. */
export async function personReplayGrant(tx: Db, task: Task, evidence: Record<string, unknown>, input: {
  actorId: string; requestedAt: Date; reason: string | null; retry: boolean; commentId?: string | null;
}) {
  const recorded = parseObject(evidence.executionReconciliation).recordedAt;
  if (typeof recorded !== "string" || !["todo", "in_progress"].includes(task.status)) return false;
  const since = new Date(recorded);
  if (!(input.requestedAt >= since)) return false;
  if (input.retry) return true;
  if (input.reason === "issue_status_changed" && task.status === "todo") {
    const [move] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
      eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
      eq(activityLog.action, "issue.updated"), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.actorId),
      gte(activityLog.createdAt, since), sql`${activityLog.details}->>'status' = 'todo'`)).limit(1);
    return !!move;
  }
  if (!input.commentId || !["issue_commented", "issue_reopened_via_comment"].includes(input.reason ?? "")) return false;
  const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, task.companyId), eq(issueComments.issueId, task.id), eq(issueComments.id, input.commentId),
    eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, input.actorId), isNull(issueComments.deletedAt),
    gte(issueComments.createdAt, since)));
  return !!message;
}

export function beforeReplayHandoff(run: Pick<typeof heartbeatRuns.$inferSelect, "resultJson" | "usageJson">) {
  return !run.resultJson?.firstTurnDispatchCommitted && !parseObject(run.usageJson?.budgetDispatch).handedOffAt;
}

/** A newer decision can win after admission but before the provider handoff.
 * Return only the passive inputs of the cancelled turn, never its authority. */
export async function returnReplayInputs(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, now: Date) {
  const actionId = parseObject(parseObject(run.contextSnapshot?.savedPersonDecision).wait).recoveryActionId ?? run.contextSnapshot?.recoveryActionId;
  if (typeof actionId !== "string" || !beforeReplayHandoff(run)) return null;
  const w = agentWakeupRequests;
  const scope = and(eq(w.companyId, run.companyId), eq(w.agentId, run.agentId), sql`${w.payload}->>'issueId' = ${issueId}`);
  const passive = { preDispatchInputOnly: true, replayInputOnlyAt: now.getTime(),
    executionWait: { reason: "execution_recovery", recoveryActionId: actionId } };
  const returned = { status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, updatedAt: now };
  // The primary's envelope also lists its riders. Give back just the
  // person's own committed instruction on that receipt, never a Retry,
  // status change or the system wake that originally authorized the turn.
  if (run.wakeupRequestId) {
    const primary = and(scope, eq(w.id, run.wakeupRequestId), eq(w.runId, run.id), inArray(w.status, ["queued", "claimed"]),
      eq(w.requestedByActorType, "user"), inArray(w.reason, ["issue_commented", "issue_reopened_via_comment"]));
    const [message] = await tx.select({ id: issueComments.id, payload: w.payload }).from(w).innerJoin(issueComments, and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "user"),
      eq(issueComments.authorUserId, w.requestedByActorId), isNull(issueComments.deletedAt),
      sql`${issueComments.id}::text = ${w.payload}->>'commentId'`)).where(primary);
    if (message) await tx.update(w).set({ ...returned,
      payload: withQueuedCommentIdsInWakePayload({ ...message.payload, ...passive }, [message.id]) }).where(primary);
  }
  // Already parked inputs retain their original wait details. Later messages
  // belonged to the ordinary busy queue until this exact run stood down.
  await tx.update(w).set({ ...returned, payload: sql`case when ${w.runId} is null
    then (${w.payload} - 'replayCarrierRunId') || ${JSON.stringify(passive)}::jsonb
    else jsonb_set(${w.payload}, '{replayInputOnlyAt}', to_jsonb(${now.getTime()}::bigint)) end` })
    .where(and(scope, or(
      and(eq(w.runId, run.id), eq(w.status, "coalesced"), sql`${w.payload}#>>'{executionWait,recoveryActionId}' = ${actionId}`,
        sql`${w.payload}->'preDispatchInputOnly' = 'true'::jsonb and ${w.payload} ? 'replayInputOnlyAt'`),
      and(isNull(w.runId), eq(w.status, "deferred_issue_execution"), eq(w.reason, "issue_execution_deferred"),
        sql`${w.payload}#>>'{_paperclipWakeContext,wakeReason}' = 'issue_commented' and ${w.payload}->>'replayCarrierRunId' = ${run.id}`))));
  return null;
}

/** The exact hold's inputs may ride an admitted turn but never start one.
 * Fence at the decision, before a repair or a later invalidation can open
 * either the ordinary release drain or the settled-hold resumer. */
export async function parkReplayInputs(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; actionId: string;
}, now: Date) {
  await tx.update(agentWakeupRequests).set({ updatedAt: now,
    payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ preDispatchInputOnly: true, replayInputOnlyAt: now.getTime() })}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${input.actionId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`,
      sql`not (${agentWakeupRequests.payload} ? 'preDispatchInputOnly')`,
      or(and(eq(agentWakeupRequests.reason, "issue_commented"), eq(agentWakeupRequests.requestedByActorType, "agent")),
        and(eq(agentWakeupRequests.reason, "issue_blockers_resolved"), eq(agentWakeupRequests.requestedByActorType, "system"),
          sql`${agentWakeupRequests.requestedByActorId} = 'native-status-wake-dispatch:' || (${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusWakeIntentId}')`))));
}
