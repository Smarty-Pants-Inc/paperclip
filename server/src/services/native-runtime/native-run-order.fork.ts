// Fork: the one order of the starts of a conversation. A run can wait while a later-made one works, and one put back into the
// queue keeps its first start time, so neither `created_at` nor `started_at` says which start came first.
import { sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";

/** The run's last claim: its coordinator row, which goes away when a run is put back and is written again at the next admission. */
export function lastClaimAt(run: SQL = sql`${heartbeatRuns}`): SQL<Date | null> {
  return sql<Date | null>`(select claim.created_at from ${nativeRunFinalizations} claim
    where claim.company_id = ${run}.company_id and claim.run_id = ${run}.id)`;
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
