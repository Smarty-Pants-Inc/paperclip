import { sql, type SQLWrapper } from "drizzle-orm";
import { OLDEST_DISPATCH_SHARE, QUEUED_RUN_AGING_MS } from "../heartbeat/queued-run-dispatch-order.js";
import { askedByPersonSql, personOriginRunSql } from "../heartbeat/queued-run-line.js";
import { cutOffSql, runSlotShare, waitsSinceSql } from "../heartbeat/run-slot-priority.js";
import { stalledRunServerLimitClause } from "../heartbeat/stalled-queued-run.js";

/**
 * The assigned-work sweep's test for a queued run the dispatcher keeps passing
 * over: its agent's oldest queued run, past the aging bound, with more than
 * OLDEST_DISPATCH_SHARE later starts that the dispatcher ranked no higher.
 */
export type StalledRunColumns = { id: SQLWrapper; companyId: SQLWrapper; agentId: SQLWrapper; status: SQLWrapper; createdAt: SQLWrapper };

const UUID_TEXT = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

/**
 * A run people wait on, as the dispatcher ranks it: a person asked for it
 * (itself or through its source chain, the dispatcher's own rule) or its task
 * was created by a person. `alias` names a heartbeat_runs row in the enclosing query.
 */
function personWaitingRunSql(alias: string) {
  const run = (column: string) => sql.raw(`${alias}.${column}`);
  return sql`(${personOriginRunSql(sql`${run("company_id")}`, sql`${run("id")}`)}
    or exists (select 1 from issues person_task where person_task.company_id = ${run("company_id")}
      and person_task.id = case when ${run("context_snapshot")}->>'issueId' ~* ${UUID_TEXT}
        then (${run("context_snapshot")}->>'issueId')::uuid end
      and person_task.created_by_user_id is not null))`;
}

/** While places go by priority, a start of its agent that goes before a run by the order itself does not pass it over: one
 * of a higher priority, or of the same one that goes on with a turn a lost machine or this server cut off, or one with a longer
 * wait, which every so many places goes first whatever its priority. It's the order of `lineUpForSlots` and `takeNextForSlot`.
 * A replacement would lose the time it has waited. */
function startedBeforeByOrderSql(run: StalledRunColumns) {
  if (runSlotShare() === null) {
    return sql`and not (${personWaitingRunSql("started")} and not exists (select 1 from heartbeat_runs waiting
      where waiting.id = ${run.id} and ${personWaitingRunSql("waiting")}))`;
  }
  const task = (alias: string) => sql.raw(`coalesce(${alias}.issue_id, ${alias}.native_issue_id,
    case when ${alias}.context_snapshot->>'issueId' ~* '${UUID_TEXT}' then (${alias}.context_snapshot->>'issueId')::uuid end)`);
  // Both as the line saw them when `started` began. What came later counts for neither: another start of the waiting run's task
  // that fell, or a person's word, can lift it only from then on.
  const began = sql.raw("started.started_at");
  const rank = (alias: string, source: string) => {
    const id = sql.raw(`${alias}.id`), run = { ...aliasedRun(source), startedAt: began };
    return sql`(case when ${askedByPersonSql(sql.raw(`${source}.company_id`), sql.raw(`${source}.id`), began)} then 0
      else case ${sql.raw(`${alias}.priority`)} when 'critical' then 1 when 'high' then 2 when 'low' then 4 else 3 end
        - case when ${cutOffSql(run, id)} then 0.5 else 0 end end)`;
  };
  // Among equal waits the line goes by the run's id.
  const wait = (alias: string, source: string) => sql`row(${waitsSinceSql({ ...aliasedRun(source), startedAt: began, contextSnapshot: sql.raw(`${source}.context_snapshot`) }, sql.raw(`${alias}.id`))}, ${sql.raw(`${source}.id`)})`;
  return sql`and not exists (select 1 from heartbeat_runs waits
    left join issues own on own.company_id = waits.company_id and own.id = ${task("waits")}
    left join issues other on other.company_id = started.company_id and other.id = ${task("started")}
    where waits.id = ${run.id} and (${rank("other", "started")} < ${rank("own", "waits")} or ${wait("other", "started")} < ${wait("own", "waits")}))`;
}

export function queuedRunStalledSql(run: StalledRunColumns, at: Date) {
  const agedBefore = new Date(at.getTime() - QUEUED_RUN_AGING_MS).toISOString();
  return sql<boolean>`(${run.status} = 'queued' and ${run.createdAt} <= ${agedBefore}::timestamptz${stalledRunServerLimitClause(run.id)}
    and not exists (select 1 from heartbeat_runs older where older.company_id = ${run.companyId}
      and older.agent_id = ${run.agentId} and older.status = 'queued' and older.created_at < ${run.createdAt})
    and (select count(*) from (select 1 from heartbeat_runs started where started.company_id = ${run.companyId}
      and started.agent_id = ${run.agentId} and started.id <> ${run.id}
      ${startedBeforeByOrderSql(run)}
      and started.started_at > greatest(${run.createdAt} + ${`${QUEUED_RUN_AGING_MS} milliseconds`}::interval,
        (select max(coalesce(prior.started_at, prior.finished_at)) from heartbeat_runs prior
          where prior.company_id = ${run.companyId} and prior.agent_id = ${run.agentId} and prior.created_at < ${run.createdAt}
            and (prior.started_at >= ${run.createdAt} or (prior.started_at is null and prior.finished_at >= ${run.createdAt}))))
      limit ${OLDEST_DISPATCH_SHARE + 1}) passed_over) > ${OLDEST_DISPATCH_SHARE})`;
}

export const aliasedRun = (alias: string): StalledRunColumns => ({ id: sql.raw(`${alias}.id`), companyId: sql.raw(`${alias}.company_id`),
  agentId: sql.raw(`${alias}.agent_id`), status: sql.raw(`${alias}.status`), createdAt: sql.raw(`${alias}.created_at`) });
