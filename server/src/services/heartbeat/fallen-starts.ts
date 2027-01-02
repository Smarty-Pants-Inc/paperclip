import { sql, type SQL, type SQLWrapper } from "drizzle-orm";

/** A run that waited until the check for passed-over runs put a new one in its place (QUEUED_RUN_STALLED_CODE). It never began. */
const replaced = (alias: string) => `(${alias}.status = 'cancelled' and coalesce(${alias}.error_code, '') = 'queued_run_stalled')`;

/** Whether this run fell before its agent could begin. It has done nothing, so what it was started for is still to be done. */
export const fellBeforeWorkSql = (alias: string) => sql.raw(`case when ${alias}.status in ('failed', 'timed_out', 'interrupted')
  then coalesce(${alias}.result_json #> '{executionRecovery,providerWorkStarted}' = 'false'::jsonb, false) else ${replaced(alias)} end`);

/** When a run left the line: when it began, or when a new one took its place. Null while it waits. */
export const leftLineSql = (alias: string) => sql.raw(`coalesce(${alias}.started_at, case when ${replaced(alias)} then ${alias}.finished_at end)`);

/** Whether the check for passed-over runs put a new one in the place of this run. */
export const replacedSql = (alias: string) => sql.raw(replaced(alias));

/** A run that waits, or one that has begun: then all of this is as it was when it began. */
export type NextRun = { id: SQLWrapper; companyId: SQLWrapper; agentId: SQLWrapper; createdAt: SQLWrapper; startedAt: SQLWrapper };

/** The run whose place in the line `run` took when the check for passed-over runs made it, or null. It's the same wait that goes
 * on, so the line takes `run` for that one. The sweep's note in the context names it, and only a run of the same agent and task
 * that was really replaced counts. A retry copies the note, but then a start of the task lies between the two. */
export const tookPlaceOfSql = (run: Pick<NextRun, "companyId" | "agentId" | "createdAt"> & { contextSnapshot: SQLWrapper }, issueId: SQLWrapper) => sql`(select stood.id
  from heartbeat_runs stood where stood.company_id = ${run.companyId} and stood.issue_id = ${issueId} and (stood.agent_id = ${run.agentId}) is true
    and case when ${replacedSql("stood")} then ${run.contextSnapshot}->>'replacesStalledRunId' = stood.id::text else false end
    and not exists (select 1 from heartbeat_runs since where since.company_id = ${run.companyId} and since.issue_id = ${issueId}
      and since.started_at > stood.finished_at and since.started_at <= ${run.createdAt})
  limit 1)`;

/** The same for what `run` goes on with, as it was when `run` began: a start that was still on its way then had not fallen yet. */
const fellByThenSql = (alias: string, run: Pick<NextRun, "startedAt">) => sql`(${fellBeforeWorkSql(alias)}
  and coalesce(${sql.raw(alias)}.finished_at, '-infinity') <= coalesce(${run.startedAt}, 'infinity'))`;

/** Among how many of its agent's runs on the task, the last ones made, the starts before a run are looked for. */
const LAST_MADE = 8;

/** The agent's starts on this task before `run` began, by when they began (`started_at`; for a replaced one, when it left the line):
 * a younger run can go first. The agent's condition is written so that no index serves it: the runs are found by the task, which
 * has few. Going back through all runs of an agent takes long when this task has none. */
export const startsBeforeSql = (run: Omit<NextRun, "createdAt">, issueId: SQLWrapper) => sql`(select before.id, before.created_at, ${leftLineSql("before")} as started_at, ${fellByThenSql("before", run)} as fell,
    ${replacedSql("before")} as replaced
  from heartbeat_runs before where before.company_id = ${run.companyId} and before.issue_id = ${issueId}
    and (before.agent_id = ${run.agentId}) is true and before.id <> ${run.id} and ${leftLineSql("before")} < coalesce(${run.startedAt}, 'infinity')
  order by before.created_at desc limit ${LAST_MADE})`;

/** Whether nobody has worked on the task since this start of it, which left the line at `since`. `run` is the one that waits now,
 * never a step between the two: work of anybody's before it was made ends what came before. Its own agent has then read
 * everything, so that counts until the run begins. Another agent's work after it was made doesn't: the run is still the next
 * try, and its agent has read nothing. */
export const nobodyWorkedSinceSql = (start: string, since: SQLWrapper, run: Omit<NextRun, "id">, issueId: SQLWrapper, except: SQL = sql.empty()) => sql`not exists (select 1 from heartbeat_runs work
  where work.company_id = ${run.companyId} and work.issue_id = ${issueId} and work.id <> ${sql.raw(start)}.id ${except}
    and work.started_at >= ${since} and work.started_at < case when work.agent_id = ${run.agentId}
      then coalesce(${run.startedAt}, 'infinity') else ${run.createdAt} end and not ${fellByThenSql("work", run)})`;

/** The starts that `run` goes on with, at most `most`: its agent's last ones on the task, as far back as each fell before the
 * agent could begin and nobody has worked on the task since. However the run came about counts for nothing: a retry, the
 * sweep's new run or a comment. One that the sweep has `replaced` is among them. */
export const fallenStartsSql = (run: NextRun, issueId: SQLWrapper, most: number) => sql`(select fallen.id, fallen.created_at, fallen.started_at, fallen.replaced
  from (select last.*, bool_and(last.fell) over (order by last.started_at desc, last.id desc) as in_a_row
    from ${startsBeforeSql(run, issueId)} last order by last.started_at desc, last.id desc limit ${most}) fallen
  where fallen.in_a_row and ${nobodyWorkedSinceSql("fallen", sql.raw("fallen.started_at"), run, issueId)})`;
