// Fork: the one order of the runs of a conversation. A run can wait while a later-made one works, and one put back into
// the queue keeps its first start time, so neither `created_at` nor `started_at` says which saved state is newer.
import { and, eq, sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";

/**
 * The end of the run's last delivered turn, or the last sign of a turn that was lost before its end. Null when no turn
 * reached the provider. Events carry the database's clock, so servers whose clocks differ agree on the order.
 */
export function lastDeliveredTurnAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`(select turn.created_at from ${heartbeatRunEvents} turn
    where turn.company_id = ${run}.company_id and turn.run_id = ${run}.id
      and turn.event_type in ('turn.accepted', 'turn.started', 'turn.completed', 'turn.failed', 'turn.cancelled', 'turn.interrupted')
      and exists (select 1 from ${heartbeatRunEvents} delivered where delivered.company_id = ${run}.company_id
        and delivered.run_id = ${run}.id and delivered.event_type in ('turn.accepted', 'turn.started'))
    order by turn.seq desc limit 1)`;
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
