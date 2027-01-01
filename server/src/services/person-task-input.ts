import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { directHumanCommentCondition } from "./issue-participation.js";

/** The requests saved behind a waiting run (an answered card, above all) that start when it has ended: the task is open, no
 * other run holds it, the agent they are for may work, and they wait for nothing else. The server drops a comment for an
 * agent that no longer has the task; an answer, or a comment that names another agent, does start. */
export function savedBehindRunSql(runId: SQL) {
  return sql`select saved.* from heartbeat_runs waits
    join issues task on task.company_id = waits.company_id and task.status not in ('done', 'cancelled')
      and task.id = coalesce(waits.issue_id, waits.native_issue_id, ${canonicalExecutionUuid(sql`waits.context_snapshot->>'issueId'`)})
    join agent_wakeup_requests saved on saved.company_id = task.company_id and saved.payload->>'issueId' = task.id::text
      and saved.status = 'deferred_issue_execution' and saved.run_id is null
    join agents reader on reader.id = saved.agent_id and reader.company_id = saved.company_id
      and reader.lifecycle_state = 'ready' and reader.status not in ('paused', 'terminated', 'pending_approval')
    where waits.id = ${runId}
      -- Not a wait for anything else: only for the run before to be settled, which names no recovery action, budget or pause.
      and (saved.payload->>'executionWait' is null or (saved.payload#>>'{executionWait,reason}' = 'execution_recovery'
        and saved.payload#>>'{executionWait,recoveryActionId}' is null))
      and saved.payload->>'preDispatchInputOnly' is distinct from 'true'
      and (saved.agent_id = task.assignee_agent_id or saved.payload->>'mutation' = 'interaction' or coalesce(
        saved.payload#>>'{_paperclipWakeContext,wakeReason}', saved.reason, '') not in ('issue_commented', 'issue_reopened_via_comment'))
      and not exists (select 1 from heartbeat_runs held where held.id = task.execution_run_id and held.id <> waits.id
        and held.status in ('queued', 'running', 'scheduled_retry'))`;
}

// Priority includes other kinds of requests. For a place beyond a limit, verify the
// actual author of the comment or answer, not its presentation or the wake reason.
function personInput(company: SQL, issue: SQL, user: SQL, comment: SQL, card: SQL) {
  const c = issueComments;
  return sql<boolean>`(exists (select 1 from companies org where org.id = ${company}
      and exists (select 1 from issues target where target.id = ${issue} and target.company_id = org.id
        and target.conversation_agent_id is null)
      and ${user} is not null and not (${user} = any(org.service_account_user_ids)))
    and (exists (select 1 from ${c} where ${c.id} = ${comment}
      and ${c.companyId} = ${company} and ${c.issueId} = ${issue}
      and ${c.authorUserId} = ${user} and ${c.deletedAt} is null
      and ${c.metadata}->>'mcpAuthor' is null and ${directHumanCommentCondition()})
    or exists (select 1 from issue_thread_interactions answer where answer.id = ${card}
      and answer.company_id = ${company} and answer.issue_id = ${issue}
      and answer.resolved_by_user_id = ${user} and answer.resolved_by_run_id is null
      and answer.resolved_by_agent_id is null and answer.resolved_at is not null and answer.result->>'mcpAuthor' is null
      and answer.status in ('answered', 'accepted', 'rejected', 'cancelled'))))`;
}

export async function isPersonTaskInput(db: Pick<Db, "execute">, companyId: string, issueId: string,
  userId: string | null | undefined, commentId: unknown, interactionId: unknown) {
  if (!userId || (!commentId && !interactionId)) return false;
  const id = (value: unknown) => canonicalExecutionUuid(sql`${typeof value === "string" ? value : null}::text`);
  const [row] = await db.execute<{ direct: boolean }>(sql`select ${personInput(sql`${companyId}::uuid`, sql`${issueId}::uuid`,
    sql`${userId}::text`, id(commentId), id(interactionId))} as direct`);
  return row?.direct === true;
}

// Restore and assignment are separate requests from saving a note. Carry
// only the acting person's still-unserved note, never a client-provided id.
export async function pendingTaskNote(db: Pick<Db, "select">, companyId: string, issueId: string,
  userId: string, cancelledAt: Date | null) {
  const c = issueComments;
  const [note] = await db.select({ id: c.id }).from(c).where(and(
    eq(c.companyId, companyId), eq(c.issueId, issueId), eq(c.authorUserId, userId),
    isNull(c.deletedAt), sql`${c.metadata}->>'mcpAuthor' is null`, directHumanCommentCondition(),
    cancelledAt ? sql`${c.createdAt} >= ${cancelledAt.toISOString()}::timestamptz` : undefined,
    sql`not exists (select 1 from heartbeat_runs prior where prior.company_id = ${c.companyId}
      and prior.issue_id = ${c.issueId} and prior.started_at >= ${c.createdAt})`,
    sql`not exists (select 1 from agent_wakeup_requests w where w.company_id = ${c.companyId}
      and w.payload->>'issueId' = ${c.issueId}::text and w.payload->>'commentId' = ${c.id}::text)`,
  )).orderBy(desc(c.createdAt), desc(c.id)).limit(1);
  return note?.id;
}

// A repeat of the same turn keeps its request. Follow only server-owned retry
// links on this task, not a previous task turn named by the caller. UNION also
// terminates for a broken cycle. Joined comments have their own receipts.
export function personTaskRunSql() {
  const r = heartbeatRuns;
  return sql<boolean>`exists (with recursive attempts(id, wake, previous, scheduled) as (
    select ${r.id}, ${r.wakeupRequestId}, ${r.retryOfRunId}, ${r.scheduledRetryReason} is not null
    union
    select parent.id, parent.wakeup_request_id, parent.retry_of_run_id, parent.scheduled_retry_reason is not null
    from attempts a join heartbeat_runs parent on parent.id = a.previous and parent.company_id = ${r.companyId}
      and parent.agent_id = ${r.agentId} and parent.issue_id = ${r.issueId}
    where a.scheduled or exists (
      select 1 from agent_wakeup_requests recovery where recovery.id = a.wake and recovery.run_id = a.id
        and recovery.company_id = parent.company_id and recovery.agent_id = parent.agent_id
        and recovery.requested_by_actor_type = 'system' and recovery.requested_by_actor_id = 'execution-recovery'
        and recovery.reason = 'issue_recovery_action_restored' and recovery.payload->>'issueId' = parent.issue_id::text
        and recovery.payload->>'recoveredBeforeTurn' = parent.id::text))
    select 1 from attempts a cross join lateral (
      select * from agent_wakeup_requests own where own.id = a.wake
      union all select * from agent_wakeup_requests joined where joined.company_id = ${r.companyId} and joined.run_id = a.id
      -- Deferred merges retain the first actor but change the comment id.
      -- The immutable per-message receipts are bound to that wake, not the run.
      union all select * from agent_wakeup_requests receipt
        where receipt.company_id = ${r.companyId} and receipt.agent_id = ${r.agentId}
          and receipt.status = 'coalesced' and receipt.payload->>'issueId' = ${r.issueId}::text
          and receipt.payload->>'coalescedIntoWakeupRequestId' = a.wake::text
      -- A card can wait behind an already queued turn instead of joining it.
      union all select * from (${savedBehindRunSql(sql`a.id`)}) behind
        where a.id = ${r.id} and ${r.status} = 'queued'
    ) w where w.company_id = ${r.companyId} and w.agent_id = ${r.agentId}
      and w.requested_by_actor_type = 'user' and w.payload->>'issueId' = ${r.issueId}::text
      and ${personInput(sql`${r.companyId}`, sql`${r.issueId}`, sql`w.requested_by_actor_id`,
        canonicalExecutionUuid(sql`w.payload->>'commentId'`), canonicalExecutionUuid(sql`w.payload->>'interactionId'`))})`;
}

export async function personTaskRunIds(db: Pick<Db, "select">, ids: string[]) {
  const r = heartbeatRuns;
  if (!ids.length) return new Set<string>();
  const rows = await db.select({ id: r.id }).from(r).where(and(inArray(r.id, ids), personTaskRunSql()));
  return new Set(rows.map(row => row.id));
}
