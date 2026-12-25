// Fork: a person writes to a task's agent, and gives the task to another agent before the first one has read it. The message
// is about the task, so it goes along with the next thing that the person asks of the task's agent.
import { and, asc, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { undeliveredLegacyUserCommentIds } from "../queued-comment-delivery.js";

/** The run context's list of the messages that only came along. A later Blocked of the person stops them as it stops the hand-over itself. */
export const CAME_ALONG_KEY = "handedOverCommentIds";
/** What a person does on the task's page that wakes its agent. */
const PERSON_TASK_WAKES = ["issue_assigned", "issue_status_changed", "issue_commented", "issue_reopened_via_comment"];
/** A card's answer and a question on a document wake the agent under the reason of a message. They take no messages along: a deleted message
 * would end their run before it begins, and what the person said there would be lost. The messages wait for the next thing that does. */
const BRINGS_ONLY_ITSELF = ["interaction", "annotation_reaction"];
export const takesMessagesAlong = (reason: string | null, payload: Record<string, unknown> | null): boolean =>
  PERSON_TASK_WAKES.includes(reason ?? "") && !BRINGS_ONLY_ITSELF.includes(String(payload?.mutation));

const HANDED_OVER = "The task was given to somebody else before this request was taken up";
/** What the queue writes when the next agent's wake ends the waiting run of the one before (`releaseReassignedHolder`). The same hand-over. */
const RUN_RELEASED = "Execution lock released after issue reassigned to a different agent";
/** What the task's page writes when it ends the agent's waiting run just before it gives the task away (routes/issues.ts). A note sent with the
 * hand-over before waits in such a run. A run that had started has received its messages, so they are not handed on. */
const ENDED_FOR_HAND_OVER = "Cancelled before issue reassignment";

/** Every change of the task's owner cancels what people asked of the old one. Only a request that still waited is named so: by itself, or as one
 * that joined a run which waited, or which the page has just ended for the hand-over. What joined a run that a person stopped was withdrawn. */
export function handedOverRequestError(): SQL<string | null> {
  return sql<string | null>`case when ${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution') or (${agentWakeupRequests.status} = 'coalesced'
    and exists (select 1 from ${heartbeatRuns} joined where joined.id = ${agentWakeupRequests.runId} and joined.started_at is null
      and (joined.status in ('queued', 'scheduled_retry') or joined.error_code = 'issue_reassigned'))) then ${HANDED_OVER} else ${agentWakeupRequests.error} end`;
}

/**
 * The messages that the agent who gets the task now should hear: this person's own, which waited when the task changed hands
 * and which no agent has received. Another person's message stays with its author: it must not work with this one's rights.
 */
export async function handedOverMessageIds(db: Db, input: { issueId: string; agentId: string; personId: string }): Promise<string[]> {
  const requests = await db.select({ companyId: agentWakeupRequests.companyId, payload: agentWakeupRequests.payload }).from(issues)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, issues.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`)).where(and(
    eq(issues.id, input.issueId), eq(issues.assigneeAgentId, input.agentId), eq(agentWakeupRequests.status, "cancelled"),
    inArray(agentWakeupRequests.error, [HANDED_OVER, RUN_RELEASED, ENDED_FOR_HAND_OVER]), eq(agentWakeupRequests.requestedByActorType, "user"),
    eq(agentWakeupRequests.requestedByActorId, input.personId),
    // The person's next request after the hand-over takes them along. If an agent has begun on that one without them, they were left
    // behind before this existed. The work went on since then: an old instruction must not come as a new one. The day they were written
    // decides, because every further change of hands sets the end of all these requests anew.
    sql`not exists (select 1 from ${agentWakeupRequests} later join ${heartbeatRuns} begun on begun.id = later.run_id
      where later.company_id = ${agentWakeupRequests.companyId} and later.payload->>'issueId' = ${input.issueId}
        and later.requested_by_actor_type = 'user' and later.requested_by_actor_id = ${input.personId}
        and later.reason in (${sql.join(PERSON_TASK_WAKES.map(reason => sql`${reason}`), sql`, `)})
        and coalesce(later.payload->>'mutation', '') not in (${sql.join(BRINGS_ONLY_ITSELF.map(mutation => sql`${mutation}`), sql`, `)})
        and (later.reason = 'issue_assigned' or later.agent_id <> ${agentWakeupRequests.agentId})
        and later.created_at > ${agentWakeupRequests.createdAt} and begun.started_at > later.created_at
        and not coalesce(later.payload#>'{_paperclipWakeContext,wakeCommentIds}' ?| array(select jsonb_array_elements_text(
          case jsonb_typeof(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}') when 'array'
            then ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' end)), false))`))
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  const waited = [...new Set(requests.flatMap(request => queuedCommentIdsFromWakePayload(request.payload)))];
  if (!waited.length) return [];
  const companyId = requests[0]!.companyId;
  const own = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, input.issueId), inArray(issueComments.id, waited), eq(issueComments.authorUserId, input.personId),
    isNull(issueComments.deletedAt),
    // A Stop withdraws these messages from earlier owners' requests, unless their author asked for them again.
    // Compare with the press, not the end of the run: stopping it can take a while.
    sql`not exists (select 1 from ${heartbeatRuns} stopped
      where stopped.company_id = ${issueComments.companyId} and stopped.created_at >= ${issueComments.createdAt}
        and coalesce(stopped.native_issue_id::text, stopped.issue_id::text, stopped.context_snapshot->>'issueId') = ${input.issueId}
        and (stopped.result_json->>'cancelledByActorType' = 'user' or stopped.result_json ? 'personStop'
          or (stopped.result_json ? 'startupCancellation' and stopped.result_json#>'{startupCancellation,budgetEnforcement}' is null
            and coalesce(stopped.result_json#>>'{cancellation,initiator,type}', 'user') = 'user'))
        and (stopped.context_snapshot->'wakeCommentIds' ? ${issueComments.id}::text
          or stopped.context_snapshot->'handedOverCommentIds' ? ${issueComments.id}::text)
        and not exists (select 1 from ${agentWakeupRequests} again
          where again.company_id = stopped.company_id and again.payload->>'issueId' = ${input.issueId}
            and again.requested_by_actor_type = 'user' and again.requested_by_actor_id = ${input.personId}
            and again.requested_at > coalesce((stopped.result_json#>>'{personStop,requestedAt}')::timestamptz,
              (stopped.result_json#>>'{startupCancellation,requestedAt}')::timestamptz,
              (stopped.result_json#>>'{cancellation,recordedAt}')::timestamptz, stopped.finished_at, stopped.created_at)
            and again.payload#>'{_paperclipWakeContext,wakeCommentIds}' ? ${issueComments.id}::text))`));
  const agents = await db.selectDistinct({ id: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    or(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`, eq(heartbeatRuns.nativeIssueId, input.issueId))));
  // The waiting list can be reordered by hand. The comment lookup filters it, never sorts it.
  const kept = new Set(own.map(comment => comment.id));
  let left = waited.filter(id => kept.has(id));
  for (const agentId of new Set([input.agentId, ...agents.map(agent => agent.id)]))
    left = await undeliveredLegacyUserCommentIds(db, companyId, input.issueId, agentId, left);
  return left;
}
