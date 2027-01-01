import { and, desc, eq, gt, inArray, sql, or } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { startEndedByStop } from "./stopped-start-proof.fork.js";
import { NATIVE_TURN_LOST_ON_RESTORE } from "./native-usage-accounting.js";

/**
 * Fork: a person stopped this run's turn. The turn came to its own end after that, in the same run, and was saved after that end:
 * nothing of the conversation is missing, and it goes on with that turn in it. A Stop ends the work, not the conversation. "End" is
 * what the Runner said of this very turn, the save is this run's own and the newest one, and nobody works on the run any more.
 * A start behind it that a person's Stop ended saves too, but it did nothing: its save is this turn's.
 *
 * A Runner that was put in the place of a hung one can also find that the turn is over with the old one. It can't know of a Stop, so it
 * writes a failed end, with a code of its own, after it has opened the conversation again. Only the server knows both: when a person's
 * Stop is on record for this run, that is the end of a stopped turn as well. The Runner writes the same code, and says that it can't be
 * recovered, when it doesn't open the conversation again. That one stays out, and so does every other failure.
 */
export async function stoppedTurnEndedAndSaved(db: Db, { companyId, issueId, sessionId, runId, providerLeaseId }: {
  companyId: string; issueId: string; sessionId?: string; runId: string; providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId) return false;
  const profile = heartbeatRuns.runnerProfileJson;
  const [stopped] = await db.select({ agentId: heartbeatRuns.agentId, normalizedSessionId: heartbeatRuns.nativeSessionId, saved: nativeHarnessBackups.status,
    savedAt: nativeHarnessBackups.createdAt }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, "native_retry_cancelled"),
      sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null and ${nativeRunFinalizations.recoveryState} is null`))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.issueId, issueId), inArray(nativeHarnessBackups.status, ["current", "superseded"])))
    .innerJoin(environmentLeases, and(eq(environmentLeases.heartbeatRunId, heartbeatRuns.id), eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.providerLeaseId, providerLeaseId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "cancelled"),
      sessionId ? eq(heartbeatRuns.nativeSessionId, sessionId) : undefined,
      sql`${profile}#>>'{sessionCheckpoint,identity,runId}' = ${runId} and ${profile}#>>'{sessionCheckpoint,activeTurnId}' is null`,
      or(eq(nativeEffectiveRunTerminalStateSql(sql`${profile}->'sessionCheckpoint'`), "cancelled"),
        sql`${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user' and (select coalesce(ended.payload#>'{prpEvent,payload,error}', ended.payload->'error')
          from heartbeat_run_events ended where ended.company_id = ${companyId}::uuid and ended.run_id = ${runId}::uuid
          and ended.event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled') order by ended.seq desc limit 1)
          @> ${JSON.stringify({ code: NATIVE_TURN_LOST_ON_RESTORE, recoverable: true })}::jsonb`),
      sql`${nativeHarnessBackups.createdAt} >= (select max(ended.created_at) from heartbeat_run_events ended where ended.company_id = ${companyId}::uuid
        and ended.run_id = ${runId}::uuid and ended.event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled'))`)).orderBy(desc(nativeHarnessBackups.createdAt)).limit(1);
  if (!stopped || stopped.saved === "current") return stopped !== undefined;
  const { agentId, normalizedSessionId, savedAt } = stopped;
  const later = await db.selectDistinct({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), gt(nativeHarnessBackups.createdAt, savedAt))).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  if (!normalizedSessionId || !later.length || later.length === NATIVE_RESUME_CANDIDATE_WINDOW) return false;
  for (const save of later) {
    if (save.runId !== runId && !await startEndedByStop(db, { companyId, agentId, issueId, normalizedSessionId, runId: save.runId })) return false;
  }
  return true;
}
