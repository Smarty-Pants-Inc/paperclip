import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, type Db } from "@paperclipai/db";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { personMessageWakeRequestSql } from "./person-own-wake.js";
import { taskTextWakeSql } from "./task-text-turn.fork.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";

/**
 * A Pause that cannot prove its stop at once stays `pausing`, and the lifecycle worker repeats the
 * pause's stop on every retry (agent-lifecycle-driver.ts). A message that reached the agent after
 * the Pause began (`agents.paused_at`, set on entering pausing) is not work that Pause stopped: it
 * waits for the pause to lift, like a message a paused agent refuses at admission. An archived company
 * never resumes, so its stop cancels as before.
 */
const arrivedWhilePausingSql = sql`exists (select 1 from ${agents}
  where ${agents.id} = ${agentWakeupRequests.agentId} and ${agents.companyId} = ${agentWakeupRequests.companyId}
    and ${agents.lifecycleState} in ('pausing', 'paused') and ${agents.pausedAt} is not null
    and ${agentWakeupRequests.createdAt} >= ${agents.pausedAt}
    and not (coalesce(${agents.lifecycleOperation}->'pauseCause'->'holds', '[]'::jsonb) ? 'company_archived')
    and not (coalesce(${agents.lifecycleHolds}, '[]'::jsonb) ? 'company_archived'))`;

/**
 * A person's message (person-own-wake.ts, the rule the pause's other saves share, which excludes a run's
 * saved input) naming the comment (or chat receipt) it carries.
 */
const carriesPersonMessageSql = sql`(${personMessageWakeRequestSql} and (
  coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%' or ${taskTextWakeSql}
  or coalesce(jsonb_array_length(case when jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'
    then ${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' end), 0) > 0
  or coalesce(${agentWakeupRequests.payload} #>> '{_paperclipWakeContext,wakeCommentId}', ${agentWakeupRequests.payload}->>'wakeCommentId',
    ${agentWakeupRequests.payload}->>'commentId') is not null))`;

/**
 * The lifted pause sends only the task assignee's saved messages (heartbeat/queue.ts), the same condition
 * savePauseMessages (pause-turn-before-cancel.ts) applies. A wake on a task not assigned to the agent, or
 * naming no task, would wait forever: the stop cancels it, as one made before the Pause.
 */
const taskAssignedToAgentSql = sql`exists (select 1 from issues saved_issue where saved_issue.company_id = ${agentWakeupRequests.companyId}
  and saved_issue.id::text = ${agentWakeupRequests.payload}->>'issueId'
  and saved_issue.assignee_agent_id = ${agentWakeupRequests.agentId})`;

/** A pause may save a person's message only for the task's current assignee. */
export const assignedPersonMessageSql = sql`(${taskAssignedToAgentSql} and ${carriesPersonMessageSql})`;

/** Kept by a pause's own stop: a person's message on a task assigned to the agent, that arrived after the Pause began. */
export const keptWhilePausingSql = sql`(${arrivedWhilePausingSql} and ${assignedPersonMessageSql})`;

/**
 * In the pause's stop transaction, a kept person's message becomes the saved message a paused agent's
 * admission writes (heartbeat/queue.ts): a `queued` one (no run) is saved, and a saved one with no wait
 * gets the pause's wait. The release drain never promotes work behind the run this pause stopped, so the
 * pause-lifted pass admits it once, through normal admission (work-intent-outbox.ts). A chat receipt gets
 * no wait: its inbound owner re-admits it through its own live authorization; an Interrupt's queue
 * resumes through its own path.
 */
export async function saveMessagesArrivedWhilePausing(tx: Db, agentIds: string[]) {
  if (agentIds.length === 0) return 0;
  const chat = sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`;
  const unsaved = and(inArray(agentWakeupRequests.agentId, agentIds), isNull(agentWakeupRequests.runId), keptWhilePausingSql,
    sql`(${agentWakeupRequests.status} = 'queued' or (${agentWakeupRequests.status} = 'deferred_issue_execution'
      and ${agentWakeupRequests.payload}->'executionWait' is null and not ${chat}
      and ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null))`);
  const rows = await tx.select({ id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId })
    .from(agentWakeupRequests).where(unsaved).orderBy(agentWakeupRequests.id).for("update");
  if (rows.length === 0) return 0;
  for (const companyId of new Set(rows.map(row => row.companyId))) await notifyDeferredExecutionWork(tx, { companyId });
  const wait = deferredWorkIntentWait("agent.not_invokable",
    "Agent is not invokable in its current state. Your message is saved.", { status: "paused", reason: "paused" });
  const keepsOwnPath = sql`(${chat} or ${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null
    or ${agentWakeupRequests.payload}->'executionWait' is not null)`;
  const saved = await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution",
    payload: sql`case when ${keepsOwnPath} then ${agentWakeupRequests.payload}
      else coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || jsonb_build_object('executionWait', ${JSON.stringify(wait)}::jsonb) end`,
    updatedAt: new Date(),
  }).where(and(inArray(agentWakeupRequests.id, rows.map(row => row.id)), unsaved)).returning({ id: agentWakeupRequests.id });
  return saved.length;
}
