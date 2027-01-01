// Fork: a start that has fallen in a kept sandbox asks whether the next one can go on in another: the last turn is Pi's and is saved, the task's files are
// saved, and nobody but this start has touched the folder since. These are the conditions of the replacement itself
// (reusable-sandbox-resume-replacement.ts). Where one is missing it refuses, and a message would wait for it.
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { readUnchangedBaseline } from "../remote-workspace-unchanged-baseline.js";
import { reusableSandboxBackupState } from "../reusable-sandbox-resume-replacement.js";

/** An unanswered question is a no. */
export async function lastTurnOpensElsewhere(db: Db, { companyId, runId, lastRunId }: { companyId: string; runId: string; lastRunId: string | undefined }): Promise<boolean> {
  if (!lastRunId) return false;
  try {
    // Only for Pi does the replacement ask whether the save holds this very run's turn. Of any other agent an older save would do for it, and its
    // conversation then can't go on there: a second fallen start, for nothing.
    const [last] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, lastRunId),
      eq(heartbeatRuns.driverKind, "pi_rpc"), sql`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}' is not null`));
    if (!last) return false;
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
    const [lease] = leases;
    if (leases.length !== 1 || !lease?.executionWorkspaceId || !lease.providerLeaseId) return false;
    const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, lease.executionWorkspaceId)));
    const authority = readRemoteWorkspaceAuthority(workspace?.metadata), clean = readUnchangedBaseline(workspace?.metadata);
    if (!authority?.snapshotId || (authority.writerRunId !== null && authority.writerRunId !== runId)
      || (authority.location && authority.location.providerLeaseId !== lease.providerLeaseId)) return false;
    // This start marks the folder itself. It notes beside that when the folder was clean before it.
    if (authority.dirty && !(clean?.runId === runId && clean.epoch === authority.epoch && clean.snapshotId === authority.snapshotId)) return false;
    const [files] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.companyId, companyId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, lease.executionWorkspaceId), eq(executionWorkspaceSnapshots.id, authority.snapshotId),
      eq(executionWorkspaceSnapshots.status, "committed")));
    return Boolean(files) && await reusableSandboxBackupState(db, lease as EnvironmentLease, lastRunId) === "current";
  } catch { return false; }
}
