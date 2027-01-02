// Fork: a person's message in a chat is answered once. After failed starts HQ's own alarm tells an agent of it
// (person-message-alarm.ts), and he answers from the alarm's task, while HQ may still start a turn of the chat for the same
// message. Both take the chat's row first: his answer when it's saved, the turn when its first dispatch is reserved. Whichever
// comes second sees the other and gives way.
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { isUuidLike, PERSON_MESSAGE_ALARM_ORIGIN_KIND } from "@paperclipai/shared";
import { conflict } from "../../errors.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { logActivityAfterCommit } from "../activity-log.js";
import { answeredFromAlarmSql, conversationOwedInputs, knewOfAlarmSql, unansweredHandedInputs } from "../conversation-owed-input.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { notifyStatusCardIssueChange } from "../status-card-notifications.js";
import { notifyScheduledRetryCancellation } from "../scheduled-retry-cancellation-notifications.js";
import { firstTurnClaimedCommentIds } from "./first-turn-queued-input.js";

type Run = typeof heartbeatRuns.$inferSelect;
export const ANSWERED_FROM_ALARM = "answered_from_alarm";
export const ANSWERED_FROM_ALARM_MESSAGE = "The message was answered before this start had begun.";

const idsOf = (ids: unknown[]) => [...new Set(ids.filter((id): id is string => typeof id === "string" && isUuidLike(id)))];
/** The messages a start was made for. A report or a card's answer has a reason of its own to start. */
function messagesOf(context: Record<string, unknown>) {
  if (context.wakeReason === "chat_task_completed" || context.interactionId) return [];
  const claimed = context.firstTurnQueuedInput as { commentIds?: unknown[] } | undefined, carried = context.carriedQuestionCommentIds;
  return idsOf([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, ...(Array.isArray(claimed?.commentIds) ? claimed.commentIds : []), ...(Array.isArray(carried) ? carried : [])]);
}
/** Which of these messages have been answered that way. */
export async function answeredFromAlarm(tx: Pick<Db, "select">, companyId: string, issueId: string, ids: string[]) {
  if (!ids.length) return new Set<string>();
  const rows = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
    answeredFromAlarmSql({ companyId: sql`issue_comments.company_id`, issueId: sql`issue_comments.issue_id`, id: sql`issue_comments.id` })));
  return new Set(rows.map(row => row.id));
}

/** Once its message is answered a chat waits for the person, as after any other answer. Otherwise HQ would go on with it by itself. Not while
 * something else waits or works there. The caller holds the chat's row; `ending` is a start of its own that gives way now. */
export async function restAnsweredChat(tx: Db, chat: { companyId: string; issueId: string }, ending?: string) {
  const { companyId, issueId } = chat, ofChat = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
  const [row] = await tx.select({ state: issues.conversationState, status: issues.status,
    busy: sql<boolean>`exists (select 1 from heartbeat_runs r where r.company_id = issues.company_id and (r.issue_id = issues.id or r.context_snapshot->>'issueId' = issues.id::text)
        and r.status in ('queued', 'running', 'scheduled_retry') and r.id::text is distinct from ${ending ?? null}::text)
      or exists (select 1 from agent_wakeup_requests w where w.company_id = issues.company_id and w.payload->>'issueId' = issues.id::text and w.run_id is null
        and w.status in ('queued', 'claimed', 'deferred_issue_execution') and coalesce(w.payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb)` }).from(issues).where(ofChat);
  if (!row || row.state !== "active" || row.status !== "in_progress" || row.busy || (await conversationOwedInputs(tx, companyId, [issueId])).size) return;
  // That question is about her newest message. So also every message that the alarm has written down for this chat, and what a start that
  // HQ still goes on with by itself (its recovery list) was made for.
  const listed = await tx.execute<{ id: string | null; context: Record<string, unknown> | null }>(sql`select l.details->>'messageId' as id, null::jsonb as context from activity_log l
      where l.company_id = ${companyId} and l.entity_type = 'issue' and l.entity_id = ${issueId} and l.action = 'issue.person_message_waiting'
    union all select null, r.context_snapshot from issue_recovery_actions a join heartbeat_runs r on r.company_id = a.company_id and r.id::text = a.evidence->>'runId'
      where a.company_id = ${companyId} and a.source_issue_id = ${issueId}::uuid and (a.status in ('active', 'escalated') or (a.status = 'resolved' and a.evidence->>'continuationDelivery' = 'pending'))`);
  const named = idsOf([...listed].flatMap(item => item.id ? [item.id] : messagesOf(item.context ?? {})));
  if ((await unansweredHandedInputs(tx, companyId, issueId, named)).length) return;
  await notifyStatusCardIssueChange(tx, companyId);
  await tx.update(issues).set({ status: "in_review", conversationState: "waiting", statusVersion: sql`${issues.statusVersion} + 1`, updatedAt: new Date() }).where(ofChat);
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "conversation", action: "issue.updated", entityType: "issue", entityId: issueId, issueId, details: { status: "in_review", conversationState: "waiting" } });
}

/** Whether every message that this chat's start was made for has been answered that way, before it began its turn. With one of them
 * still open the start stays as it is: HQ knows how to bring it through. The caller holds the task and the run. */
export async function answeredStart(tx: Pick<Db, "select">, run: Pick<Run, "companyId" | "contextSnapshot" | "resultJson">) {
  const context = run.contextSnapshot ?? {}, issueId = context.issueId, ids = messagesOf(context);
  if (!ids.length || typeof issueId !== "string" || context.conversationSessionGeneration == null || run.resultJson?.firstTurnDispatchCommitted) return false;
  return (await answeredFromAlarm(tx, run.companyId, issueId, ids)).size === ids.length;
}

/** The same right before its first turn is reserved: fenced like a start that a limit withdraws, so nothing reaches the model. */
export async function withdrawAnsweredStart(tx: Db, run: Run) {
  if (run.status !== "running" || !await answeredStart(tx, run)) return false;
  const { runCancellationFenceSql } = await import("../heartbeat/run-control.js");
  await tx.update(heartbeatRuns).set({ resultJson: runCancellationFenceSql({ cancellation: requestedRunCancellation({}, ANSWERED_FROM_ALARM_MESSAGE),
    errorCode: ANSWERED_FROM_ALARM, preserveCancellation: true }) }).where(eq(heartbeatRuns.id, run.id));
  await restAnsweredChat(tx, { companyId: run.companyId, issueId: String(run.contextSnapshot?.issueId) }, run.id);
  return true;
}

/** Whether the executor of such a start has let go of it: no first turn was reserved and nobody holds its finalization. Then no one else can
 * confirm the withdrawal, and HQ would wait for that in vain and take the start for a failed one. */
export async function answeredStartLetGo(db: Pick<Db, "select">, runId: string) {
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(eq(heartbeatRuns.id, runId),
    sql`${heartbeatRuns.resultJson}#>>'{startupCancellation,errorCode}' = ${ANSWERED_FROM_ALARM} and ${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' is null`,
    eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId)));
  return Boolean(row);
}

/** An agent's message for a chat from the run of another task. Null unless that is the alarm's, about messages in this chat. It's refused
 * when the chat has all of them by itself. What it returns is called once the message is saved, in the same transaction. */
export async function alarmAnswer(tx: Db, input: { companyId: string; issueId: string; agentId: string; run: Pick<Run, "id" | "nativeIssueId" | "issueId" | "contextSnapshot"> }) {
  const { companyId, issueId, agentId, run } = input, taskId = run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId;
  if (typeof taskId !== "string" || taskId === issueId) return null;
  const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, taskId), eq(issues.originKind, PERSON_MESSAGE_ALARM_ORIGIN_KIND)));
  if (!task) return null;
  // Only what this run knows of: a message that was added to its task meanwhile opens no way for a second answer to the one before.
  const told = idsOf([...await tx.execute<{ id: string }>(sql`select told.details->>'messageId' as id from activity_log told join heartbeat_runs answer_run on answer_run.company_id = told.company_id and answer_run.id = ${run.id}::uuid
    where told.company_id = ${companyId} and told.entity_type = 'issue' and told.entity_id = ${issueId} and told.action = 'issue.person_message_waiting'
      and told.details->>'toldIssueId' = ${taskId} and told.details->>'toldAgentId' = ${agentId} and ${knewOfAlarmSql(sql`clock_timestamp()`)}`)].map(row => row.id));
  if (!told.length) return null;
  // Held until the message is saved: a turn that reserves its first dispatch takes this row, too.
  await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const [before] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, run.id), isNull(issueComments.deletedAt))).limit(1);
  if (!before) {
    const open = new Set(await unansweredHandedInputs(tx, companyId, issueId, told));
    const working = open.size ? await tx.select({ context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId),
      eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb`)) : [];
    for (const { context, result } of working) for (const id of [...messagesOf(context ?? {}), ...Object.keys((result?.queuedSteeringAcknowledgements as object | undefined) ?? {})]) open.delete(id);
    if (!open.size) throw conflict("This message has been taken up in the chat itself by now, so the person gets the answer there. Don't write a second one. Close this task.", { code: ANSWERED_FROM_ALARM });
  }
  return () => withdrawOtherStarts(tx, { companyId, issueId, told });
}

/** The answer is saved: a start that hasn't begun is taken out if everything it was made for has been answered. One that is just being prepared stops
 * at its first dispatch, and what HQ still starts later stops there or before. */
async function withdrawOtherStarts(tx: Db, input: { companyId: string; issueId: string; told: string[] }) {
  const { companyId, issueId } = input, done = await answeredFromAlarm(tx, companyId, issueId, input.told), now = new Date();
  if (!done.size) return;
  const over = { status: "cancelled" as const, finishedAt: now, updatedAt: now, error: ANSWERED_FROM_ALARM_MESSAGE };
  const wakes = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.payload}->>'interactionId' is null`)).orderBy(agentWakeupRequests.id).for("update");
  // What a failed start gave back belongs to the start that has taken it along, until that one's first turn is sealed: it would fall without it.
  const taken = new Set((await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`, eq(heartbeatRuns.status, "running")))).filter(run => messagesOf(run.contextSnapshot ?? {}).some(id => !done.has(id))).flatMap(run => [...firstTurnClaimedCommentIds(run)]));
  for (const wake of wakes) {
    const ids = queuedCommentIdsFromWakePayload(wake.payload);
    if (!ids.length || !ids.every(id => done.has(id)) || (wake.payload?.preDispatchInputOnly === true && ids.some(id => taken.has(id)))) continue;
    await notifyDeferredExecutionWork(tx, { companyId, requestId: wake.id });
    await tx.update(agentWakeupRequests).set(over).where(eq(agentWakeupRequests.id, wake.id));
  }
  const runs = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId})`,
    inArray(heartbeatRuns.status, ["queued", "scheduled_retry"]))).orderBy(heartbeatRuns.id).for("update");
  for (const run of runs) {
    const ids = messagesOf(run.contextSnapshot ?? {});
    if (!ids.length || !ids.every(id => done.has(id))) continue;
    await notifyExecutionRunWork(tx, { companyId, runId: run.id });
    await notifyScheduledRetryCancellation(tx, { companyId, runId: run.id });
    await tx.update(heartbeatRuns).set({ ...over, errorCode: ANSWERED_FROM_ALARM, resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ stopReason: ANSWERED_FROM_ALARM,
      cancellation: requestedRunCancellation({}, ANSWERED_FROM_ALARM_MESSAGE) })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
    if (run.wakeupRequestId) await tx.update(agentWakeupRequests).set(over).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id)));
  }
  await restAnsweredChat(tx, { companyId, issueId });
}
