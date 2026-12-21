import { and, desc, eq, gte, inArray, isNull, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, personStopReceipts, type Db } from "@paperclipai/db";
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
    || prior.status !== task.status || prior.statusVersion !== task.statusVersion
    || prior.lastStatusDecisionId !== task.lastStatusDecisionId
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

/** An invalidated decision or a cancelled opening loses its authority even
 * if the last input ages out or is discarded. A newer grant supersedes it. */
export function waitingAfterWithdrawal() {
  const e = issueRecoveryActions.evidence;
  return sql`(${e} ?| array['replayDisposition','replayTurn'] and (
    (${e}->>'continuationDelivery' = 'invalidated' and ${e}->>'continuationInvalidatedReason' = 'task_changed'
      and not (${e} ? 'replayReleasedByRunId'))
    or ${e}->>'replayWithdrawnRunId' = coalesce(${e}->>'replayReleasedByRunId', ${e}->>'continuationRunId')))`;
}

export function needsReplayGrant() {
  return or(waitingAfterRepair(), waitingAfterWithdrawal())!;
}

/** Fresh and promoted board directions both name their actual new run. */
export async function recordReplayGrant(tx: Db, companyId: string, issueId: string, agentId: string, actionId: string, runId: string) {
  const a = issueRecoveryActions;
  await tx.update(a).set({ evidence: sql`${a.evidence} || ${JSON.stringify({ replayReleasedByRunId: runId })}::jsonb` })
    .where(and(eq(a.companyId, companyId), eq(a.id, actionId), eq(a.sourceIssueId, issueId), eq(a.returnOwnerAgentId, agentId),
      eq(a.status, "resolved"), sql`${a.evidence} ?| array['replayDisposition','replayTurn']`));
}

/** Called after locking the task. Find the hold even if its original system
 * delivery went stale: the saved input still needs its own authority. */
export async function replayWait(tx: Db, task: Task, agentId: string, reportHoldId?: string | null) {
  const a = issueRecoveryActions, w = agentWakeupRequests;
  // A skipped diagnostic can authorize a turn without giving it any inputs.
  // Match the run's bound decision directly, even after the edit cleared the
  // execution lock. A copied decision from another wake grants nothing.
  const inFlight = task.status === "blocked" || task.status === "todo" ? sql`exists (
    select 1 from heartbeat_runs r where r.company_id = ${task.companyId} and r.agent_id = ${agentId}
      and r.context_snapshot->>'issueId' = ${task.id} and r.status in ('queued', 'running', 'scheduled_retry')
      and r.context_snapshot#>>'{savedPersonDecision,wakeId}' = r.wakeup_request_id::text
      and r.context_snapshot#>>'{savedPersonDecision,wait,reason}' = 'replay_continuation'
      and coalesce(r.context_snapshot#>>'{savedPersonDecision,wait,recoveryActionId}',
        r.context_snapshot->>'recoveryActionId') = ${a.id}::text)` : sql`false::boolean`;
  const [action] = await tx.select({ id: a.id, evidence: a.evidence, needsGrant: sql<boolean>`${needsReplayGrant()}` })
    .from(a).where(and(eq(a.companyId, task.companyId), eq(a.sourceIssueId, task.id), eq(a.returnOwnerAgentId, agentId),
      // Before repair the exact open veto owns a report too. A report is
      // always input, so this branch cannot grant a turn on an open action.
      reportHoldId ? and(eq(a.id, reportHoldId), sql`${a.evidence} ? 'replayDisposition'`) : and(
        eq(a.status, "resolved"), sql`${a.evidence} ?| array['replayDisposition', 'replayTurn']`,
        or(inFlight, needsReplayGrant(), sql`${a.evidence}->>'continuationDelivery' = 'pending'`,
          sql`exists (select 1 from ${w} where ${w.companyId} = ${task.companyId} and ${w.agentId} = ${agentId}
            and ${w.status} = 'deferred_issue_execution' and ${w.runId} is null and ${w.payload}->>'issueId' = ${task.id}
            and ${w.payload} ? 'replayInputOnlyAt' and ${w.payload}#>>'{executionWait,recoveryActionId}' = ${a.id}::text)`))))
    .orderBy(desc(inFlight), desc(a.updatedAt), desc(a.id)).limit(1).for("update");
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
    isNull(issueComments.createdByRunId), gte(issueComments.createdAt, since)));
  return !!message;
}

/** A refused grant does not discard the input. Bind only the committed
 * message or the parent's own child report, never a wake's claim to resume. */
export async function replayInput(tx: Db, task: Task, input: {
  reason: string | null; actorType?: string | null; actorId?: string | null; commentId?: string | null; childId?: string | null;
}) {
  if (input.reason === "issue_children_completed" && input.childId) {
    const [child] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, task.companyId),
      eq(issues.parentId, task.id), eq(issues.id, input.childId)));
    return !!child;
  }
  if (!input.commentId || !input.actorId || !["issue_commented", "issue_reopened_via_comment"].includes(input.reason ?? "")
    || (input.actorType !== "user" && input.actorType !== "agent")) return false;
  const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, task.companyId), eq(issueComments.issueId, task.id), eq(issueComments.id, input.commentId),
    eq(issueComments.authorType, input.actorType), isNull(issueComments.deletedAt),
    eq(input.actorType === "user" ? issueComments.authorUserId : issueComments.authorAgentId, input.actorId)));
  return !!message;
}

export function beforeReplayHandoff(run: Pick<typeof heartbeatRuns.$inferSelect, "resultJson" | "usageJson">) {
  return !run.resultJson?.firstTurnDispatchCommitted && !parseObject(run.usageJson?.budgetDispatch).handedOffAt;
}

/** A reopening comment is both a move and an instruction. If the move
 * expires, keep only the author's own message, not the inputs it adopted. */
export async function parkGrantMessage(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; actionId: string; wakeId: string;
  binding: { runId: string; commentId: string } | { carrierId: string };
}, now: Date) {
  const w = agentWakeupRequests;
  const primary = and(eq(w.companyId, input.companyId), eq(w.agentId, input.agentId), eq(w.id, input.wakeId),
    sql`${w.payload}->>'issueId' = ${input.issueId}`, inArray(w.requestedByActorType, ["user", "agent"]),
    "runId" in input.binding
      ? and(eq(w.runId, input.binding.runId), inArray(w.status, ["queued", "claimed"]),
        or(inArray(w.reason, ["issue_commented", "issue_reopened_via_comment"]),
          and(eq(w.reason, "issue_execution_promoted"), sql`${w.payload} ? 'replayStatus'`)))
      : and(isNull(w.runId), eq(w.status, "deferred_issue_execution"), eq(w.reason, "issue_execution_deferred"),
        sql`${w.payload}->>'replayCarrierRunId' = ${input.binding.carrierId}`));
  // A peer or run-bound author can supply the opening of an already
  // authorized turn. Returning that text does not return the grant.
  const [message] = await tx.select({ id: issueComments.id, payload: w.payload }).from(w).innerJoin(issueComments, and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), isNull(issueComments.deletedAt),
    eq(issueComments.authorType, w.requestedByActorType),
    or(and(eq(w.requestedByActorType, "user"), eq(issueComments.authorUserId, w.requestedByActorId)),
      and(eq(w.requestedByActorType, "agent"), sql`${issueComments.authorAgentId}::text = ${w.requestedByActorId}`)),
    "runId" in input.binding ? sql`${issueComments.id}::text = ${input.binding.commentId}`
      : sql`${issueComments.id}::text = ${w.payload}->>'commentId'`)).where(primary);
  if (!message) return false;
  const { replayStatus: _move, replayCarrierRunId: _carrier, ...payload } = message.payload ?? {};
  const [saved] = await tx.update(w).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, updatedAt: now,
    payload: withQueuedCommentIdsInWakePayload({ ...payload, preDispatchInputOnly: true, replayInputOnlyAt: now.getTime(),
      executionWait: { reason: "execution_recovery", recoveryActionId: input.actionId } }, [message.id]) }).where(primary).returning({ id: w.id });
  return Boolean(saved);
}

/** A newer decision can win after admission but before the provider handoff.
 * Return only the passive inputs of the cancelled turn, never its authority. */
export async function returnReplayInputs(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId" | "resultJson" | "usageJson">, issueId: string, now: Date) {
  const wait = parseObject(parseObject(run.contextSnapshot?.savedPersonDecision).wait);
  const actionId = wait.recoveryActionId ?? run.contextSnapshot?.recoveryActionId;
  // Queue order changes payload.commentId, not the opening author's receipt.
  const opening = typeof wait.openingCommentId === "string" ? wait.openingCommentId : null;
  if (typeof actionId !== "string" || !beforeReplayHandoff(run)) return null;
  const w = agentWakeupRequests;
  const scope = and(eq(w.companyId, run.companyId), eq(w.agentId, run.agentId), sql`${w.payload}->>'issueId' = ${issueId}`);
  const passive = { preDispatchInputOnly: true, replayInputOnlyAt: now.getTime(),
    executionWait: { reason: "execution_recovery", recoveryActionId: actionId } };
  const returned = { status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, updatedAt: now };
  // Stop already returned these instructions to their author's composer.
  // Each passive message has its own receipt. Leave other authors and reports alone.
  const withdrawn = parseObject(run.resultJson?.personStop).returned;
  if (Array.isArray(withdrawn) && withdrawn.length) {
    await tx.update(w).set({ status: "cancelled", finishedAt: now, updatedAt: now }).where(and(scope,
      eq(w.runId, run.id), inArray(w.status, ["coalesced", "queued", "claimed"]), eq(w.requestedByActorType, "user"),
      or(run.wakeupRequestId && opening && withdrawn.includes(opening) ? eq(w.id, run.wakeupRequestId) : undefined,
        and(inArray(sql`${w.payload}->>'commentId'`, withdrawn),
          sql`${w.payload}#>>'{executionWait,recoveryActionId}' = ${actionId} and ${w.payload} ? 'replayInputOnlyAt'`))));
  }
  if (run.wakeupRequestId && opening) await parkGrantMessage(tx, { companyId: run.companyId, agentId: run.agentId,
    issueId, actionId, wakeId: run.wakeupRequestId, binding: { runId: run.id, commentId: opening } }, now);
  // Already parked inputs retain their original wait details. Later messages
  // belonged to the ordinary busy queue until this exact run stood down.
  const parked = await tx.update(w).set({ ...returned, payload: sql`case when ${w.runId} is null
    then (${w.payload} - 'replayCarrierRunId') || ${JSON.stringify(passive)}::jsonb
    else jsonb_set(${w.payload}, '{replayInputOnlyAt}', to_jsonb(${now.getTime()}::bigint)) end` })
    .where(and(scope, or(
      and(eq(w.runId, run.id), eq(w.status, "coalesced"), sql`${w.payload}#>>'{executionWait,recoveryActionId}' = ${actionId}`,
        sql`${w.payload}->'preDispatchInputOnly' = 'true'::jsonb and ${w.payload} ? 'replayInputOnlyAt'`),
      and(isNull(w.runId), eq(w.status, "deferred_issue_execution"), eq(w.reason, "issue_execution_deferred"),
        sql`${w.payload}->>'replayCarrierRunId' = ${run.id} and not (${w.payload} ? 'replayStatus')`))))
    .returning({ reason: sql<string>`${w.payload}#>>'{_paperclipWakeContext,wakeReason}'` });
  // Do not let an old cancellation revoke a newer Continue, including one
  // promoted from behind the cancelled run in this same release transaction.
  const a = issueRecoveryActions;
  const [withdrawnGrant] = await tx.update(a).set({ evidence: sql`${a.evidence} || ${JSON.stringify({ replayWithdrawnRunId: run.id })}::jsonb` })
    .where(and(eq(a.id, actionId), eq(a.companyId, run.companyId), eq(a.sourceIssueId, issueId),
      eq(a.returnOwnerAgentId, run.agentId), eq(a.status, "resolved"),
      sql`coalesce(${a.evidence}->>'replayReleasedByRunId', ${a.evidence}->>'continuationRunId') = ${run.id}`))
    .returning({ id: a.id });
  if (withdrawnGrant || parked.some(row => row.reason === "issue_children_completed")) {
    const { upsertParkedAgentMessageNotice } = await import("./deferred-execution-wait.js");
    await upsertParkedAgentMessageNotice(tx, { companyId: run.companyId, issueId });
  }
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
        and(inArray(agentWakeupRequests.reason, ["issue_blockers_resolved", "issue_children_completed"]), eq(agentWakeupRequests.requestedByActorType, "system"),
          sql`${agentWakeupRequests.requestedByActorId} = 'native-status-wake-dispatch:' || (${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusWakeIntentId}')`))));
}
