import { sql, type SQL, type SQLWrapper } from "drizzle-orm";

/** Whether this run fell before its agent could begin. It has done nothing, so what it was started for is still to be done. */
export const fellBeforeWorkSql = (alias: string) => sql.raw(`case when ${alias}.status in ('failed', 'timed_out', 'interrupted')
  then coalesce(${alias}.result_json #> '{executionRecovery,providerWorkStarted}' = 'false'::jsonb, false) else false end`);

/** A run that waits, or one that has begun: then all of this is as it was when it began. */
export type NextRun = { companyId: SQLWrapper; agentId: SQLWrapper; createdAt: SQLWrapper; startedAt: SQLWrapper };

/** The same for what `run` goes on with, as it was when `run` began: a start that was still on its way then had not fallen yet. */
const fellByThenSql = (alias: string, run: Pick<NextRun, "startedAt">) => sql`(${fellBeforeWorkSql(alias)}
  and coalesce(${sql.raw(alias)}.finished_at, '-infinity') <= coalesce(${run.startedAt}, 'infinity'))`;

/** Among how many of its agent's runs on the task, the last ones made, the starts before a run are looked for. */
const LAST_MADE = 8;

/** The agent's starts on this task before `run` began, by when they began: a younger run can go first. The agent's condition is
 * written so that no index serves it: the runs are found by the task, which has few. Going back through all runs of an agent
 * takes long when this task has none. */
export const startsBeforeSql = (run: Omit<NextRun, "createdAt">, issueId: SQLWrapper) => sql`(select before.id, before.created_at, before.started_at, ${fellByThenSql("before", run)} as fell
  from heartbeat_runs before where before.company_id = ${run.companyId} and before.issue_id = ${issueId}
    and (before.agent_id = ${run.agentId}) is true and before.started_at < coalesce(${run.startedAt}, 'infinity')
  order by before.created_at desc limit ${LAST_MADE})`;

/** Whether nobody has worked on the task since this start of it. `run` is the one that waits now, never a step between the two:
 * work of anybody's before it was made ends what came before. Its own agent has then read everything, so that counts until
 * the run begins. Another agent's work after it was made doesn't: the run is still the next try, and its agent has read nothing. */
export const nobodyWorkedSinceSql = (start: string, run: NextRun, issueId: SQLWrapper, except: SQL = sql.empty()) => sql`not exists (select 1 from heartbeat_runs work
  where work.company_id = ${run.companyId} and work.issue_id = ${issueId} and work.id <> ${sql.raw(start)}.id ${except}
    and work.started_at >= ${sql.raw(start)}.started_at and work.started_at < case when work.agent_id = ${run.agentId}
      then coalesce(${run.startedAt}, 'infinity') else ${run.createdAt} end and not ${fellByThenSql("work", run)})`;

/** The starts that `run` goes on with, at most `most`: its agent's last ones on the task, as far back as each fell before the
 * agent could begin and nobody has worked on the task since. However the run came about counts for nothing: a retry, the
 * sweep's new run or a comment. */
export const fallenStartsSql = (run: NextRun, issueId: SQLWrapper, most: number) => sql`(select fallen.id, fallen.created_at, fallen.started_at
  from (select last.*, bool_and(last.fell) over (order by last.started_at desc, last.id desc) as in_a_row
    from ${startsBeforeSql(run, issueId)} last order by last.started_at desc, last.id desc limit ${most}) fallen
  where fallen.in_a_row and ${nobodyWorkedSinceSql("fallen", run, issueId)})`;
