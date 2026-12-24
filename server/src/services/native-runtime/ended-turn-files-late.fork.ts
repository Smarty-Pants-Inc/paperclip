import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { immutableRemoteWorkspaceRecoveryAttachment } from "../workspace-recovery-receipt.js";

const FILES_GIVEN_UP = "native_workspace_sync_out_retry_exhausted";

/**
 * Fork: this run's turn came to its end, its answer was accepted, and the conversation was saved after that end. Only its files could not
 * be saved in time, so the run counts as failed. They were saved later: the server's own receipt of that rescue is there. Nothing of the
 * conversation is missing, and nobody works on the run any more. So the conversation goes on with that turn in it.
 */
export async function onlyItsFilesCameLate(db: Db, { companyId, issueId, sessionId, runId, providerLeaseId }: {
  companyId: string; issueId: string; sessionId?: string; runId: string; providerLeaseId: string | null }): Promise<boolean> {
  if (!providerLeaseId) return false;
  const [found] = await db.select({ run: heartbeatRuns }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, FILES_GIVEN_UP),
      sql`${nativeRunFinalizations.resultId} is not null and ${nativeRunFinalizations.leaseOwner} is null`))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")))
    .innerJoin(environmentLeases, and(eq(environmentLeases.heartbeatRunId, heartbeatRuns.id), eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.providerLeaseId, providerLeaseId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, FILES_GIVEN_UP),
      sessionId ? eq(heartbeatRuns.nativeSessionId, sessionId) : undefined,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,identity,runId}' = ${runId} and ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,activeTurnId}' is null`,
      sql`${nativeHarnessBackups.createdAt} >= (select max(ended.created_at) from heartbeat_run_events ended where ended.company_id = ${companyId}::uuid
        and ended.run_id = ${runId}::uuid and ended.event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled'))`)).limit(1);
  // Not the receipt for an admission: the run that starts now already holds the folder.
  return found !== undefined && await immutableRemoteWorkspaceRecoveryAttachment(db, found.run) !== null;
}
