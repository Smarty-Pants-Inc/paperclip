// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { runOfTaskSql } from "../recovery/task-runs.fork.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { isUuidLike } from "@paperclipai/shared";
import { CRASH_START_WAIT, holdsSavedInput, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

export const CRASH_START_OWED_TEXT = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";

export type HistoryExclusions = Set<string> & { waiting?: Set<string>; /** The requests of those that wait. */ requests?: unknown[] };

/** A Stop returns a comment to its author. Until the browser removes it, it still appears on the task.
 * A later turn need not name that Stop: read the task's returns, by ID (a new send has a new ID),
 * and compare the author with the person this run acts for. Several people can stop the same run.
 *
 * It also leaves out what still waits for its own turn (`waiting`): a history that held it would give it to the model a first time, and its own
 * turn a second. That is every person's waiting message for a start after a crash (`leavesWaitingMessages`), and on any task (`ownTurns`) while a
 * failed or crashed start has left something saved, or this run brings it: each person is answered in a turn of his own then.
 * What this run took into its own input (`taken`) waits no longer, although its request stays open until the turn begins. What its opening had no
 * room for (`leftOut`) does, also when the run brought it itself and no request names it any more. What counts as delivered is given to no turn any
 * more, whatever its request says, so it stays in the history. */
export async function historyExclusions(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; runId: string; leavesWaitingMessages: boolean; ownTurns?: boolean; taken?: unknown; leftOut?: readonly string[];
}): Promise<HistoryExclusions> {
  const { companyId, issueId, agentId, runId } = input;
  const returned = sql`${heartbeatRuns.resultJson}#>'{personStop,returned}'`;
  const ids = db.select({ id: sql<string>`jsonb_array_elements_text(case when jsonb_typeof(${returned}) = 'array' then ${returned} end)` })
    .from(heartbeatRuns).where(runOfTaskSql(companyId, issueId));
  const omitted = db.select({ id: sql<string | null>`${issueComments.id}::text`, payload: sql<unknown>`null::jsonb`, person: sql<string | null>`null::text`,
    idempotencyKey: sql<string | null>`null::text`, waits: sql<boolean>`false` }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt),
    sql`${issueComments.id} = any(array(select ${canonicalExecutionUuid(sql`stopped.comment_id`)} from (${ids.getSQL()}) as stopped(comment_id)))`,
    sql`not exists (select 1 from heartbeat_runs current_run where current_run.company_id = ${companyId}
      and current_run.agent_id = ${agentId} and current_run.id = ${runId}
      and current_run.responsible_user_id = ${issueComments.authorUserId})`));
  const requests = (state: SQL | undefined) => db.select({ id: sql<string | null>`null::text`, payload: sql<unknown>`${agentWakeupRequests.payload}`,
    person: sql<string | null>`case when ${agentWakeupRequests.requestedByActorType} = 'user' then ${agentWakeupRequests.requestedByActorId} end`,
    idempotencyKey: agentWakeupRequests.idempotencyKey, waits: sql<boolean>`${agentWakeupRequests.runId} is null` })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), state,
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  // Beside the waiting ones, what this very run was started with: its opening is the saved message then, and the person's newer ones join it.
  const rows = input.leavesWaitingMessages || input.ownTurns ? await omitted.unionAll(requests(and(eq(agentWakeupRequests.status, "deferred_issue_execution"),
    isNull(agentWakeupRequests.runId)))).unionAll(requests(eq(agentWakeupRequests.runId, runId))) : await omitted;
  const back = rows.flatMap(row => row.id ? [row.id] : []), wakes = rows.filter(row => !row.id);
  const inOrder = wakes.some(wake => wake.person && holdsSavedInput(wake));
  const own = input.taken as { runId?: unknown; commentIds?: unknown } | null | undefined;
  const taken: unknown[] = own?.runId === runId && Array.isArray(own.commentIds) ? own.commentIds.filter(id => !input.leftOut?.includes(id)) : [];
  // A message can join a request that somebody else's work made. Its author counts, not the request's.
  const left = wakes.filter(wake => wake.waits && (input.leavesWaitingMessages && wake.person || inOrder));
  const named = [...new Set([...left.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)), ...input.leftOut ?? []])].filter(id => isUuidLike(id) && !taken.includes(id) && !back.includes(id));
  // A deleted message has no words left to give twice. The history says that it was deleted.
  const live = named.length ? (await db.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, named), isNull(issueComments.deletedAt))))
    .filter(({ id, author }) => author && inOrder || input.leftOut?.includes(id) || input.leavesWaitingMessages && left.some(wake => wake.person && queuedCommentIdsFromWakePayload(wake.payload).includes(id)))
    .map(row => row.id) : [];
  const delivered = live.length ? await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: live }) : new Set<string>();
  const waiting = new Set(live.filter(id => !delivered.has(id)));
  return Object.assign(new Set([...back, ...waiting]), { waiting,
    requests: left.filter(wake => wake.person && (input.leavesWaitingMessages || inOrder)).map(wake => wake.payload) });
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
