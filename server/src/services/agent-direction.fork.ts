import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";
import { undeliveredLegacyUserCommentIds } from "./queued-comment-delivery.js";

/** Fork: a comment by which the agent that hired this one broke its running turn off, and gave it a new direction. The three records of that one
 * request name each other: the broken-off run names the agent, the comment is that agent's and later than the stop, and the comment's wake
 * names that run. A plain stop (the task is reassigned or cancelled) leaves no such wake. For a row of issue_comments. */
export function agentDirectionSql(input: { companyId: string; issueId: string; agentId: string }) {
  return sql`(${issueComments.authorType} = 'agent' and ${issueComments.deletedAt} is null and exists (select 1 from agent_wakeup_requests direction
    join heartbeat_runs broken_off on broken_off.company_id = direction.company_id and broken_off.id::text = direction.payload->>'interruptedRunId'
    where direction.company_id = ${input.companyId}::uuid and direction.agent_id = ${input.agentId}::uuid
      and direction.requested_by_actor_type = 'agent' and direction.requested_by_actor_id = ${issueComments.authorAgentId}::text
      and direction.payload->>'issueId' = ${input.issueId} and direction.payload->>'commentId' = ${issueComments.id}::text
      and broken_off.agent_id = direction.agent_id and broken_off.status in ('cancelled', 'failed')
      and broken_off.result_json->>'interruptionSource' = 'issue_comment_interrupt' and broken_off.result_json->>'interruptedIssueId' = ${input.issueId}
      and broken_off.result_json->>'interruptedByActorType' = 'agent' and broken_off.result_json->>'interruptedByActorId' = ${issueComments.authorAgentId}::text
      and ${issueComments.createdAt} > (broken_off.result_json#>>'{cancellation,recordedAt}')::timestamptz))`;
}

/** Which of these comments are such directions. Almost always none: then one look at the task's wakes says so. */
export async function agentDirectionCommentIds(db: Db, input: { companyId: string; issueId: string; agentId: string; commentIds: string[] }): Promise<string[]> {
  const [named] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.requestedByActorType, "agent"), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload} ? 'interruptedRunId'`, inArray(sql<string>`${agentWakeupRequests.payload}->>'commentId'`, input.commentIds))).limit(1);
  if (!named) return [];
  return (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    inArray(issueComments.id, input.commentIds), sql`nullif(trim(${issueComments.body}), '') is not null`, agentDirectionSql(input)))).map(row => row.id);
}

/** That comment, when `actorId` wrote it, with the run it broke off. */
export async function readAgentDirection(db: Db, input: { companyId: string; issueId: string; agentId: string; actorId: string; commentId: string }) {
  const [found] = await db.select({ comment: issueComments, run: { id: heartbeatRuns.id, resultJson: heartbeatRuns.resultJson } }).from(issueComments)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, issueComments.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.requestedByActorType, "agent"), eq(agentWakeupRequests.requestedByActorId, input.actorId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${issueComments.id}::text`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueComments.companyId),
      sql`${heartbeatRuns.id}::text = ${agentWakeupRequests.payload}->>'interruptedRunId'`))
    .where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      sql`${issueComments.id}::text = ${input.commentId}`, sql`${issueComments.authorAgentId}::text = ${input.actorId}`, agentDirectionSql(input))).limit(1);
  if (!found?.comment.body.trim()) return null;
  return { comment: found.comment, runId: found.run.id, stoppedAt: new Date(String(parseObject(found.run.resultJson?.cancellation).recordedAt)) };
}

/** A person has stopped a run of this task since the direction was written: that is the newer word, and the direction starts nothing by itself. */
export async function personStoppedAfterDirection(db: Db, input: { companyId: string; issueId: string; agentId: string; comment: Pick<typeof issueComments.$inferSelect, "id"> }) {
  const result = heartbeatRuns.resultJson;
  const [stopped] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
    sql`coalesce(${result}#>>'{personStop,requestedAt}', ${result}#>>'{personStopHeld,pressedAt}',
      case when ${result}->>'cancelledByActorType' = 'user' then ${result}#>>'{cancellation,recordedAt}' end)::timestamptz
      > (select written.created_at from issue_comments written where written.id = ${input.comment.id})`)).limit(1);
  return Boolean(stopped);
}

/** A saved wake that carries nothing newer than such an overruled direction: it stays saved, and goes along with what a person writes next. */
export async function overruledAgentDirectionWake(db: Db, input: { companyId: string; issueId: string; agentId: string; payload: unknown }) {
  const payload = parseObject(input.payload);
  if (typeof payload.interruptedRunId !== "string" || typeof payload.commentId !== "string") return false;
  const ids = [...new Set([payload.commentId, ...queuedCommentIdsFromWakePayload(payload)])];
  const [fromPerson] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), inArray(issueComments.id, ids), eq(issueComments.authorType, "user"))).limit(1);
  return !fromPerson && personStoppedAfterDirection(db, { ...input, comment: { id: payload.commentId } });
}

/** The gate took back the run of such a comment, because the broken-off turn has to settle first. As a person's message it waits for that, and is
 * then given on once, if the task is still that agent's. A person's message that the run had taken along waits with it. Returns the waiting wake. */
export async function saveRefusedAgentDirection(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, now: Date): Promise<string | null> {
  if (!run.wakeupRequestId || !await isPreDispatchExecutionWaitVerified(tx, run)) return null;
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.requestedByActorType, "agent"))).for("update");
  const payload = parseObject(wake?.payload), commentId = payload.commentId;
  if (!wake?.requestedByActorId || typeof commentId !== "string") return null;
  const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId),
    eq(issues.assigneeAgentId, run.agentId), isNull(issues.conversationAgentId)));
  if (!task || !await readAgentDirection(tx, { companyId: run.companyId, issueId, agentId: run.agentId, actorId: wake.requestedByActorId, commentId })) return null;
  const along = await undeliveredLegacyUserCommentIds(tx, run.companyId, issueId, run.agentId, queuedCommentIdsFromRunContext(run.contextSnapshot).filter(id => id !== commentId));
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: wake.id });
  const { explicitUserContinuation: _spent, ...context } = parseObject(run.contextSnapshot);
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null, updatedAt: now,
    payload: withQueuedCommentIdsInWakePayload({ ...payload, _paperclipWakeContext: context,
      executionWait: { ...parseObject(run.resultJson?.executionWait), reason: "execution_recovery", message: "The message is saved and waiting. It has no answer yet." } }, [...along, commentId]),
  }).where(eq(agentWakeupRequests.id, wake.id));
  return wake.id;
}
