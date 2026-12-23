import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";

/**
 * Fork: a person stopped this run's turn. The turn came to its own end after that, in the same run, and was saved after that end:
 * nothing of the conversation is missing, and it goes on with that turn in it. A Stop ends the work, not the conversation. "End" is
 * what the Runner said of this very turn, the save is this run's own and the newest one, and nobody works on the run any more.
 */
export async function stoppedTurnEndedAndSaved(db: Pick<Db, "select">, { companyId, issueId, sessionId, runId, providerLeaseId }: {
  companyId: string; issueId: string; sessionId?: string; runId: string; providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId) return false;
  const profile = heartbeatRuns.runnerProfileJson;
  const [stopped] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, "native_retry_cancelled"),
      sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null and ${nativeRunFinalizations.recoveryState} is null`))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")))
    .innerJoin(environmentLeases, and(eq(environmentLeases.heartbeatRunId, heartbeatRuns.id), eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.providerLeaseId, providerLeaseId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "cancelled"),
      sessionId ? eq(heartbeatRuns.nativeSessionId, sessionId) : undefined,
      sql`${profile}#>>'{sessionCheckpoint,identity,runId}' = ${runId} and ${profile}#>>'{sessionCheckpoint,activeTurnId}' is null`,
      eq(nativeEffectiveRunTerminalStateSql(sql`${profile}->'sessionCheckpoint'`), "cancelled"),
      sql`${nativeHarnessBackups.createdAt} >= (select max(ended.created_at) from heartbeat_run_events ended where ended.company_id = ${companyId}::uuid
        and ended.run_id = ${runId}::uuid and ended.event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled'))`)).limit(1);
  return stopped !== undefined;
}
