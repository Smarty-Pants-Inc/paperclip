// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { runOfTaskSql } from "../recovery/task-runs.fork.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { isUuidLike } from "@paperclipai/shared";
import { CRASH_START_WAIT, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

export const CRASH_START_OWED_TEXT = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";

export type HistoryExclusions = ReadonlySet<string> & { waiting?: ReadonlySet<string> };

/** Crash recovery leaves messages that still wait for their own turns out of its start's history (`waiting`). What an earlier start left
 * and this run took into its own input (`taken`) waits no longer, although its request stays open until the turn begins.
 * What a Stop gave back to its author is never left out: its author may not have it in their input box, so whoever writes next is told of it
 * with a note (takenBackByStop in person-stop-result.ts). It doesn't wait either, though its request can still be open. Read the task's returns
 * by ID (a new send has a new ID), and compare the author with the person this run acts for: several people can stop the same run. */
export async function historyExclusions(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; runId: string; leavesWaitingMessages: boolean; taken?: unknown;
}): Promise<HistoryExclusions> {
  if (!input.leavesWaitingMessages) return new Set<string>();
  const { companyId, issueId, agentId, runId } = input;
  const returned = sql`${heartbeatRuns.resultJson}#>'{personStop,returned}'`;
  const ids = db.select({ id: sql<string>`jsonb_array_elements_text(case when jsonb_typeof(${returned}) = 'array' then ${returned} end)`,
    last: sql<string>`case when ${heartbeatRuns.resultJson}->'treeHoldTurnStop' is null then ${heartbeatRuns.resultJson}#>>'{personStop,lastPressedAt}' end` })
    .from(heartbeatRuns).where(runOfTaskSql(companyId, issueId));
  const givenBack = db.select({ id: sql<string | null>`${issueComments.id}::text`, payload: sql<unknown>`null::jsonb` }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt),
    // A second Stop can return a message to this very person. Then it waits no longer, either. An edit after Stop is new input.
    sql`exists (select 1 from (${ids.getSQL()}) as stopped(comment_id, pressed_at)
      where ${issueComments.id} = ${canonicalExecutionUuid(sql`stopped.comment_id`)}
        and (${issueComments.updatedAt} <= stopped.pressed_at::timestamptz
          or not exists (select 1 from heartbeat_runs current_run where current_run.company_id = ${companyId}
            and current_run.agent_id = ${agentId} and current_run.id = ${runId}
            and current_run.responsible_user_id = ${issueComments.authorUserId})))`));
  const rows = await givenBack.unionAll(db.select({ id: sql<string | null>`null::text`, payload: sql<unknown>`${agentWakeupRequests.payload}` })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)));
  const own = input.taken as { runId?: unknown; commentIds?: unknown } | null | undefined;
  const taken: unknown[] = own?.runId === runId && Array.isArray(own.commentIds) ? own.commentIds : [];
  const back = rows.flatMap(row => row.id ? [row.id] : []);
  const waiting = new Set(rows.flatMap(row => row.id ? [] : queuedCommentIdsFromWakePayload(row.payload)).filter(id => isUuidLike(id) && !taken.includes(id) && !back.includes(id)));
  return Object.assign(new Set(waiting), { waiting });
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
