import { sql, type SQLWrapper } from "drizzle-orm";
import { OLDEST_DISPATCH_SHARE, QUEUED_RUN_AGING_MS } from "../heartbeat/queued-run-dispatch-order.js";
import { taskRankSql } from "../heartbeat/run-priority.js";
import { askedByPersonSql, personOriginRunSql } from "../heartbeat/queued-run-line.js";
import { checkEndedSql, holdsManySql, runSlotShare } from "../heartbeat/run-slot-priority.js";
import { stalledRunServerLimitClause } from "../heartbeat/stalled-queued-run.js";

/**
 * The assigned-work sweep's test for a queued run the dispatcher keeps passing
 * over: first in its agent's age order, past the aging bound, with more than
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

// Use the same effective ranks for both tests. A later start with a better
// rank is legitimate; an older queued run with a worse rank is not ahead.
const task = (alias: string) => sql.raw(`coalesce(${alias}.issue_id, ${alias}.native_issue_id,
  case when ${alias}.context_snapshot->>'issueId' ~* '${UUID_TEXT}' then (${alias}.context_snapshot->>'issueId')::uuid end)`);
const checkReturn = (source: string) => checkEndedSql(sql.raw(`${source}.context_snapshot`));
const ageRank = (alias: string, source: string) => {
  const id = sql.raw(`${alias}.id`), companyId = sql.raw(`${source}.company_id`);
  return sql`case when ${askedByPersonSql(companyId, sql.raw(`${source}.id`))} then 0
    else least(${taskRankSql(id, sql.raw(`${alias}.priority`))}, case when ${checkReturn(source)} or ${holdsManySql(companyId, id)} then 1.5 end) end`;
};

function firstInAgeOrderSql(run: StalledRunColumns) {
  if (runSlotShare() === null) {
    return sql`not exists (select 1 from heartbeat_runs older where older.company_id = ${run.companyId}
      and older.agent_id = ${run.agentId} and older.status = 'queued' and older.created_at < ${run.createdAt})`;
  }
  return sql`not exists (select 1 from heartbeat_runs waits
    join heartbeat_runs peer on peer.company_id = waits.company_id and peer.agent_id = waits.agent_id
      and peer.status = 'queued' and peer.id <> waits.id
    left join issues own on own.company_id = waits.company_id and own.id = ${task("waits")}
    left join issues other on other.company_id = peer.company_id and other.id = ${task("peer")}
    where waits.id = ${run.id} and (${ageRank("other", "peer")}, peer.created_at, peer.id)
      < (${ageRank("own", "waits")}, waits.created_at, waits.id))`;
}

/** While places go by priority, a start of its agent that goes before a run by the order itself does not pass it over: one
 * of a higher priority, a check return, or a task that many wait for. A replacement would lose the time it has waited. */
function startedBeforeByOrderSql(run: StalledRunColumns) {
  if (runSlotShare() === null) {
    return sql`and not (${personWaitingRunSql("started")} and not exists (select 1 from heartbeat_runs waiting
      where waiting.id = ${run.id} and ${personWaitingRunSql("waiting")}))`;
  }
  // A check can also go first within the same rank (in particular, two critical tasks).
  const rank = (alias: string, source: string) => sql`row(${ageRank(alias, source)}, not ${checkReturn(source)})`;
  return sql`and not exists (select 1 from heartbeat_runs waits
    left join issues own on own.company_id = waits.company_id and own.id = ${task("waits")}
    left join issues other on other.company_id = started.company_id and other.id = ${task("started")}
    where waits.id = ${run.id} and ${rank("other", "started")} < ${rank("own", "waits")})`;
}

export function queuedRunStalledSql(run: StalledRunColumns, at: Date) {
  const agedBefore = new Date(at.getTime() - QUEUED_RUN_AGING_MS).toISOString();
  return sql<boolean>`(${run.status} = 'queued' and ${run.createdAt} <= ${agedBefore}::timestamptz${stalledRunServerLimitClause(run.id)}
    and case when (select count(*) from (select 1 from heartbeat_runs started where started.company_id = ${run.companyId}
      and started.agent_id = ${run.agentId} and started.id <> ${run.id}
      ${startedBeforeByOrderSql(run)}
      and started.started_at > greatest(${run.createdAt} + ${`${QUEUED_RUN_AGING_MS} milliseconds`}::interval,
        (select max(coalesce(prior.started_at, prior.finished_at)) from heartbeat_runs prior
          where prior.company_id = ${run.companyId} and prior.agent_id = ${run.agentId} and prior.created_at < ${run.createdAt}
            and (prior.started_at >= ${run.createdAt} or (prior.started_at is null and prior.finished_at >= ${run.createdAt}))))
      limit ${OLDEST_DISPATCH_SHARE + 1}) passed_over) > ${OLDEST_DISPATCH_SHARE}
      then ${firstInAgeOrderSql(run)} else false end)`;
}

export const aliasedRun = (alias: string): StalledRunColumns => ({ id: sql.raw(`${alias}.id`), companyId: sql.raw(`${alias}.company_id`),
  agentId: sql.raw(`${alias}.agent_id`), status: sql.raw(`${alias}.status`), createdAt: sql.raw(`${alias}.created_at`) });
