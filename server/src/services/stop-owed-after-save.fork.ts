// Fork: to save a failed start's files the server wakes its sandbox, after the provider confirmed that it had stopped, and stops it
// again. Only that first stop says that no agent of the run is at work any more: the save itself starts none. So files that are
// saved count although the second stop is not confirmed yet, and the task goes on in another sandbox. The second stop stays owed:
// its lease keeps the stop order, the regular clean-up asks again until the provider confirms, and until then nobody gets the box.
import { and, eq, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createHeartbeatRunState } from "./heartbeat/run-state.js";
import { hasBoundRemoteStopReceipt } from "./remote-execution-termination.js";
import { readStopOnlyCleanup } from "./sandbox-stop-and-retain.js";

type Lease = typeof environmentLeases.$inferSelect;

/** When this lease's sandbox was opened again for a save only, after the confirmed stop of this very run in it. Null: not proven. */
export function openedOnlyToSave(lease: Lease): { stoppedAt: Date; openedAt: Date } | null {
  if (lease.status !== "pending_cleanup") return null;
  const intent = readStopOnlyCleanup(lease) as { openedAfterStop?: Record<string, unknown>; openedAt?: unknown } | null;
  const stop = intent?.openedAfterStop, stoppedAt = Date.parse(String(stop?.confirmedAt)), openedAt = Date.parse(String(intent?.openedAt));
  return stop?.state === "stopped" && hasBoundRemoteStopReceipt({ ...lease, metadata: { remoteExecutionTermination: stop } })
    && Number.isFinite(stoppedAt) && Number.isFinite(openedAt) && stoppedAt <= openedAt ? { stoppedAt: new Date(stoppedAt), openedAt: new Date(openedAt) } : null;
}

/** Whether this lease's files were saved since it was opened for that, and none of our records shows anything else in its sandbox after
 * the confirmed stop: no other lease, no run that ended later or still goes on, no operation of a run but the save's own. No provider
 * tells when a sandbox was started, so it cannot be asked for that. */
export async function savedWithStopOwed(db: Pick<Db, "select">, lease: Lease): Promise<boolean> {
  const opened = openedOnlyToSave(lease);
  if (!opened || !lease.heartbeatRunId || !lease.provider || !lease.providerLeaseId) return false;
  const [saved] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, lease.companyId), eq(workspaceOperations.heartbeatRunId, lease.heartbeatRunId),
    eq(workspaceOperations.phase, "workspace_recovery"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'leaseId' = ${lease.id} and ${workspaceOperations.metadata}->>'providerLeaseId' = ${lease.providerLeaseId}
      and ${workspaceOperations.metadata}->>'storage' = 'remote_workspace' and ${workspaceOperations.finishedAt} >= ${opened.openedAt.toISOString()}::timestamptz`)).limit(1);
  if (!saved) return false;
  const [other] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, lease.id),
    eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    sql`${environmentLeases.acquiredAt} >= ${opened.stoppedAt.toISOString()}::timestamptz`)).limit(1);
  if (other) return false;
  const [busy] = await db.select({ id: heartbeatRuns.id }).from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, environmentLeases.companyId),
    eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId), sql`(${heartbeatRuns.finishedAt} is null or ${heartbeatRuns.finishedAt} >= ${opened.openedAt.toISOString()}::timestamptz
      or exists (select 1 from ${workspaceOperations} work where work.company_id = ${heartbeatRuns.companyId} and work.heartbeat_run_id = ${heartbeatRuns.id}
        and work.started_at >= ${opened.openedAt.toISOString()}::timestamptz and work.phase not in ('workspace_recovery', 'workspace_finalize', 'remote_workspace_snapshot')))`)).limit(1);
  return !busy;
}

/** Asked by the save itself, once the second stop was refused or not answered. The files are the workspace's current version, and the
 * task's conversation, if it has one, opens in another sandbox. Anything else waits for that stop, as before. */
export async function saveCountsWithStopOwed(db: Db, input: { companyId: string; issueId: string; agentId: string; leaseId: string; workspaceId: string; snapshotId: string }): Promise<boolean> {
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, input.leaseId)));
  if (!lease || !await savedWithStopOwed(db, lease)) return false;
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId)));
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!authority || authority.dirty || authority.writerRunId || authority.snapshotId !== input.snapshotId) return false;
  const pointer = await createHeartbeatRunState(db).getTaskSession(input.companyId, input.agentId, "paperclip_runner", input.issueId);
  const sessionId = pointer?.sessionParamsJson?.sessionId;
  if (!pointer?.lastRunId || typeof sessionId !== "string" || !sessionId) return true;
  const { savedConversationOpensElsewhere } = await import("./native-runtime/native-retired-backup-source.js");
  return savedConversationOpensElsewhere(db, { companyId: input.companyId, issueId: input.issueId, writerRunId: pointer.lastRunId, sessionId });
}
