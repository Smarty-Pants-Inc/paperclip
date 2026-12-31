// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { runOfTaskSql } from "../recovery/task-runs.fork.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { isUuidLike } from "@paperclipai/shared";
import { CRASH_START_WAIT, HANDED_ON_FOR, NOT_ON_THEIR_ACCESS, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

export const CRASH_START_OWED_TEXT = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";

export type HistoryExclusions = ReadonlySet<string> & { waiting?: ReadonlySet<string>; refused?: ReadonlySet<string> };

/** SQL: words that came along with the task, and their writer's own access didn't carry a turn with them. They stay on the task for the next
 * holder. A turn that works for somebody else isn't given them: the latest message counts as a turn's order. */
export const refusedForThisTurn = (runId: string | undefined) => and(eq(agentWakeupRequests.status, "cancelled"), eq(agentWakeupRequests.error, NOT_ON_THEIR_ACCESS),
  sql`${agentWakeupRequests.payload}->>${HANDED_ON_FOR}::text is not null`,
  runId ? sql`not exists (select 1 from heartbeat_runs current_run where current_run.company_id = ${agentWakeupRequests.companyId}
    and current_run.id = ${runId} and current_run.responsible_user_id = ${agentWakeupRequests.requestedByActorId})` : undefined);

/** A Stop returns a comment to its author. Until the browser removes it, it still appears on the task.
 * A later turn need not name that Stop: read the task's returns, by ID (a new send has a new ID),
 * and compare the author with the person this run acts for. Several people can stop the same run.
 * Transferred messages always wait for their own turn; crash recovery also leaves out other waiting messages. Transferred ones that were
 * `refused` for want of their writer's access are left out of everybody else's turns. What an earlier start left
 * and this run took into its own input (`taken`) waits no longer, although its request stays open until the turn begins. */
export async function historyExclusions(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; runId: string; leavesWaitingMessages: boolean; taken?: unknown;
}): Promise<HistoryExclusions> {
  const { companyId, issueId, agentId, runId } = input;
  const returned = sql`${heartbeatRuns.resultJson}#>'{personStop,returned}'`;
  const ids = db.select({ id: sql<string>`jsonb_array_elements_text(case when jsonb_typeof(${returned}) = 'array' then ${returned} end)` })
    .from(heartbeatRuns).where(runOfTaskSql(companyId, issueId));
  const omitted = db.select({ id: sql<string | null>`${issueComments.id}::text`, payload: sql<unknown>`null::jsonb`, status: sql<string | null>`null::text` }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt),
    sql`${issueComments.id} = any(array(select ${canonicalExecutionUuid(sql`stopped.comment_id`)} from (${ids.getSQL()}) as stopped(comment_id)))`,
    sql`not exists (select 1 from heartbeat_runs current_run where current_run.company_id = ${companyId}
      and current_run.agent_id = ${agentId} and current_run.id = ${runId}
      and current_run.responsible_user_id = ${issueComments.authorUserId})`));
  const rows = await omitted.unionAll(db.select({ id: sql<string | null>`null::text`, payload: sql<unknown>`${agentWakeupRequests.payload}`, status: sql<string | null>`${agentWakeupRequests.status}` })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      or(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
        input.leavesWaitingMessages ? undefined : sql`${agentWakeupRequests.payload}->>${HANDED_ON_FOR}::text is not null`), refusedForThisTurn(runId)))));
  const own = input.taken as { runId?: unknown; commentIds?: unknown } | null | undefined;
  const taken: unknown[] = own?.runId === runId && Array.isArray(own.commentIds) ? own.commentIds : [];
  const back = rows.flatMap(row => row.id ? [row.id] : []);
  const named = (status: string) => rows.flatMap(row => row.status === status ? queuedCommentIdsFromWakePayload(row.payload) : [])
    .filter(id => isUuidLike(id) && !taken.includes(id) && !back.includes(id));
  const waiting = new Set(named("deferred_issue_execution")), refused = new Set(named("cancelled").filter(id => !waiting.has(id)));
  return Object.assign(new Set([...back, ...waiting, ...refused]), { waiting, refused });
}

/** What the page says over the task while somebody waits for that start: the same as beside the message. The hold's own words ask the person to
 * press Retry or write again, which they have just done. */
export async function withCrashStartWait<Blocker extends { nextAction?: string | null }>(db: Pick<Db, "select">, issue: { id: string; companyId: string },
  presentation: { state: string } | null, blocker: Blocker | null): Promise<Blocker | null> {
  if (!blocker || presentation?.state !== "working") return blocker;
  const waiting = await db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, issue.companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${CRASH_START_WAIT}`));
  if (!waiting.length) return blocker;
  return { ...blocker, nextAction: waiting.every(wake => wake.reason === "task_retry") ? CRASH_START_OWED_TEXT.replace("Your message", "Your retry") : CRASH_START_OWED_TEXT };
}
