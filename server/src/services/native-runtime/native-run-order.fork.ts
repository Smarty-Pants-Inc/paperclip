// Fork: the one order of the runs of a conversation. A run can wait while a later-made one works, and one put back into
// the queue keeps its first start time, so neither `created_at` nor `started_at` says which saved state is newer.
import { and, eq, sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";

/**
 * Date a turn by the Runner's delivery, not when an event arrived here. An interruption can be reported even
 * after another run answered. No closing event is a new delivery. A legacy delivery without a usable Runner
 * time uses its receipt, subject to the same bounds. A run with no delivery must still return null.
 */
export function lastDeliveredTurnAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  // A fast Runner's start can reach the server after another run has answered. It cannot have started
  // after its own run ended. PostgreSQL's least ignores missing times; the receipt is always present.
  const emittedAt = sql`(jsonb_path_query_first(turn.payload,
    'strict $.prpEvent.emittedAt ? (@ like_regex "^[0-9]{4}-[0-9]{2}-[0-9]{2}T.*(Z|[+-][0-9]{2}:[0-9]{2})$").datetime()',
    '{}'::jsonb, true) #>> '{}')::timestamptz`;
  // A coordinator restored after the delivery cannot have been its claim. Do not use it as a lower bound.
  const claim = lastClaimAt(run);
  return sql<Date | null>`(select max(greatest(case when ${claim} <= turn.created_at then ${claim} end,
      least(${emittedAt}, turn.created_at, ${run}.finished_at)))
    from ${heartbeatRunEvents} turn
    where turn.company_id = ${run}.company_id and turn.run_id = ${run}.id
      and turn.event_type in ('turn.accepted', 'turn.started'))`;
}

/** The run's last claim: its coordinator row, which goes away when a run is put back and is written again at the next admission. */
export function lastClaimAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`(select claim.created_at from ${nativeRunFinalizations} claim
    where claim.company_id = ${run}.company_id and claim.run_id = ${run}.id)`;
}

/** When the run last worked, as far as the database recorded it: its last delivered turn, else its last claim. */
export function recordedWorkAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`coalesce(${lastDeliveredTurnAt(run)}, ${lastClaimAt(run)})`;
}

/** The order of runs. One without any such record counts from its end; null when that is missing too: it has no place. */
export function lastWorkedAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`coalesce(${recordedWorkAt(run)}, ${run}.finished_at)`;
}

/**
 * The order of STARTS, not of saved states: when each run was last claimed. An event that arrives late says nothing about
 * which start came first. A start that failed before it left a claim record counts from its end; a run that has neither
 * stands where it was made.
 */
export function lastStartedAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date> {
  return sql<Date>`coalesce(${lastClaimAt(run)}, ${run}.finished_at, ${run}.created_at)`;
}

/**
 * Whether a run of the query came after this company's `runId`: it started later. A late event of an earlier run does not
 * make it a follower. While either has not ended and has no claim record, the one made later came after.
 * What is asked about `runId` names nothing of the query, so the database reads that run once, not once for each run.
 */
export function cameAfter(companyId: string, runId: string): SQL<boolean> {
  const own = sql.raw("own"), of = (value: SQL) => sql`(select ${value} from ${heartbeatRuns} own where own.company_id = ${companyId}::uuid and own.id = ${runId}::uuid)`;
  return sql<boolean>`(case when ${heartbeatRuns}.finished_at is not null and ${of(sql`coalesce(${lastClaimAt(own)}, own.finished_at)`)} is not null
      then ${lastStartedAt()} > ${of(lastStartedAt(own))}
      else (${heartbeatRuns}.created_at, ${heartbeatRuns}.id) > ${of(sql.raw("own.created_at, own.id"))} end)`;
}

/** A run made after `runId` that has not ended or left no record of its work. Its place is unknown, so it still counts as the newer one. */
export function openedAfterMade(runId: string): SQL<boolean> {
  return sql<boolean>`((${heartbeatRuns}.created_at, ${heartbeatRuns}.id) > (select made.created_at, made.id from ${heartbeatRuns} made
    where made.company_id = ${heartbeatRuns}.company_id and made.id = ${runId}::uuid)
    and (${heartbeatRuns}.finished_at is null or ${recordedWorkAt()} is null))`;
}

/** Offline preservation also reads old successful snapshots with no delivered-turn events. Their coordinator
 * rows can have been restored in any order. Keep those epochs in their original creation order; a dated turn
 * still wins over creation, and a failed or stopped attachment still needs its claim. Never used for live admission. */
export function archiveWorkAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`coalesce(${lastDeliveredTurnAt(run)}, case when ${run}.status = 'succeeded'
    then ${run}.created_at else coalesce(${lastClaimAt(run)}, ${run}.finished_at) end)`;
}

/**
 * Whether `otherRunId` worked after `runId`. With `ownTurn`, only a turn that `runId` itself delivered counts: a run that
 * has delivered none begins now, after everything that has ended. Compared in SQL: a Date drops the microseconds.
 */
export async function workedAfter(db: Pick<Db, "select">, input: {
  companyId: string; runId: string; otherRunId: string; ownTurn?: true; archive?: true;
}): Promise<boolean> {
  const own = sql.raw("own");
  const workAt = input.archive ? archiveWorkAt : lastWorkedAt;
  const [other] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.otherRunId),
    sql`${workAt()} > coalesce((select ${input.ownTurn ? lastDeliveredTurnAt(own) : workAt(own)} from ${heartbeatRuns} own
      where own.company_id = ${input.companyId}::uuid and own.id = ${input.runId}::uuid),
      ${sql.raw(input.ownTurn ? "'infinity'" : "'-infinity'")}::timestamptz)`)).limit(1);
  return other !== undefined;
}

/** `cameAfter` for two known runs. */
export async function startedAfter(db: Pick<Db, "select">, input: { companyId: string; runId: string; otherRunId: string }): Promise<boolean> {
  const [other] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.otherRunId), cameAfter(input.companyId, input.runId))).limit(1);
  return other !== undefined;
}
