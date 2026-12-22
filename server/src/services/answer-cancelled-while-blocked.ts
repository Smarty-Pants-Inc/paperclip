// Fork (ours): a person's answer to a task's question wakes the task. When a failed run holds the task blocked,
// the queue gate cancels that wake's run before it starts (`issue_not_in_progress`). That run did nothing, and its
// answer is still owed to the agent, so it never followed the held run: the fresh continuation does, and it reads
// the answer with the task's history.
import { and, eq, isNotNull, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, type Db } from "@paperclipai/db";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { noRetainedExecutionPredicate, type HeartbeatRunSqlAlias } from "./pre-dispatch-execution-evidence.js";

/**
 * The run was made by a resolved card of its own task, and no run has opened with that answer or read it since.
 * Recovery reads this often: each step is a lookup by key, and events are read only for the task's runs since the
 * answer. `offset 0` keeps the planner from turning either step into a scan of all runs or all events.
 */
const owesAnswer = (alias: HeartbeatRunSqlAlias): SQL => {
  const run = sql.raw(alias);
  return sql`exists (select 1 from issue_thread_interactions answer
    where answer.id = ${canonicalExecutionUuid(sql`${run}.context_snapshot->>'interactionId'`)}
      and answer.company_id = ${run}.company_id and answer.issue_id::text = ${run}.context_snapshot->>'issueId'
      and answer.status = ${run}.context_snapshot->>'interactionStatus' and answer.resolved_at is not null
      and not exists (select 1 from (
          select since.id, since.context_snapshot->>'interactionId' as interaction_id from heartbeat_runs since
          where since.company_id = answer.company_id and since.context_snapshot->>'issueId' = answer.issue_id::text
            and since.started_at is not null and since.status in ('running', 'succeeded')
            and coalesce(since.finished_at, 'infinity') >= answer.resolved_at offset 0) task_run
        where task_run.interaction_id = answer.id::text or exists (select 1 from heartbeat_run_events response_read
          where response_read.run_id = task_run.id and response_read.company_id = answer.company_id
            and response_read.event_type = 'interaction.response_read'
            and response_read.payload->>'interactionId' = answer.id::text
            and response_read.created_at >= answer.resolved_at offset 0)))`;
};

const madeByResolvedCard = (alias: HeartbeatRunSqlAlias) => sql.raw(`${alias}.context_snapshot->>'mutation' = 'interaction'
  and ${alias}.context_snapshot->>'interactionId' is not null and ${alias}.started_at is null`);

/** Cancelled before it started because the task was blocked, with every retained execution reference agreeing. */
export const answerCancelledWhileBlockedSql = (alias: HeartbeatRunSqlAlias): SQL => {
  // Bind the outer run first: the proof reads the table by its own name, which can also be the caller's alias.
  const neverStarted = sql`exists (select 1 from (select ${sql.raw(alias)}.id as id) cancelled_run
    join ${heartbeatRuns} on ${heartbeatRuns.id} = cancelled_run.id
    where ${and(eq(heartbeatRuns.runtimeMode, "legacy"), isNotNull(heartbeatRuns.finishedAt), noRetainedExecutionPredicate())})`;
  return sql`(case when ${sql.raw(alias)}.status = 'cancelled' and ${sql.raw(alias)}.error_code = 'issue_not_in_progress'
    and ${madeByResolvedCard(alias)} then ${neverStarted} and ${owesAnswer(alias)} else false end)`;
};

/** The answer's own run still waits in the queue of a blocked task: the gate has not judged it yet, so look again soon. */
export const QUEUED_ANSWER_RECHECK_MS = 15_000;
export async function isQueuedAnswerRunOfBlockedTask(db: Pick<Db, "select">, input: { companyId: string; runId: string; taskStatus: string }) {
  if (input.taskStatus !== "blocked") return false;
  const [queued] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "queued"),
    madeByResolvedCard("heartbeat_runs"), owesAnswer("heartbeat_runs"))).limit(1);
  return Boolean(queued);
}

/**
 * The answer's run was admitted as the task's recorded continuation (fresh-continuation-retry-fold.ts), which left the
 * task `todo`. That run is the only one that follows the held run, so the gate and the checkout let it start there.
 */
export async function answerRunIsContinuation(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string }) {
  const [delivered] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.status, "resolved"), sql`${issueRecoveryActions.evidence} @> ${JSON.stringify({
      continuationDelivery: "delivered", continuationRunId: input.runId, continuationDeliveredByPersonRun: true })}::jsonb`)).limit(1);
  return Boolean(delivered);
}
