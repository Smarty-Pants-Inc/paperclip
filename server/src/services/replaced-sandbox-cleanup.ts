import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY } from "./remote-workspace-abandoned-files-hold.js";
import { reusableSandboxRetiredSql } from "./reusable-sandbox-kept-marker.js";

/** Failure reason of a replaced sandbox whose last hold or owner ended after the replacement. */
export const REPLACED_SANDBOX_CLEANUP_REASON = "replaced_sandbox_unowned";

/**
 * Fork: a running sandbox that was replaced while its own run or its held files still needed it. The replacement only
 * marked it, and no run ever resumes a marked sandbox. The warm expiry leaves it out, so this is its only way down.
 * A sandbox marked to be kept is never listed, nor one with an operation in progress, held files or another live lease.
 */
function replacedSandboxCondition() {
  return and(
    sql`${environmentLeases.status} = 'retained'`,
    reusableSandboxRetiredSql(),
    sql`${environmentLeases.provider} is not null and ${environmentLeases.provider} <> 'local'`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`not (${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'sandboxStopAndRetain',
      'workspaceRestoreRecovery', 'workspaceRecoveryCleanup'])`,
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`,
    sql`coalesce(${environmentLeases.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}', '') <> 'pending'`,
    sql`not ${abandonedWorkspaceFilesHeldOnLeaseRowSql()}`,
    sql`not exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
      and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
      and other.status in ('active', 'retained', 'pending_cleanup'))`,
  );
}

const ownRunLiveSql = () => sql`exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
  and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))`;

/** When the cleanup next looks for replaced sandboxes: now, or after `waitMs` while their own runs are still live. */
export async function nextReplacedSandboxCleanupAt(db: Db, waitMs: number, now = Date.now()): Promise<number | null> {
  const [row] = await db.select({ waiting: sql<boolean | null>`bool_and(${ownRunLiveSql()})` })
    .from(environmentLeases).where(replacedSandboxCondition());
  return row?.waiting == null ? null : row.waiting ? now + waitMs : now;
}

/** Hand every replaced sandbox that nothing needs any more to the pending cleanup. Its usual checks still decide between
 * a destroy and a stop that keeps an unsaved session. */
export async function cleanUpReplacedSandboxes(db: Db, now = new Date()): Promise<void> {
  const due = and(replacedSandboxCondition(), sql`not ${ownRunLiveSql()}`);
  const leases = await db.select({ id: environmentLeases.id, companyId: environmentLeases.companyId,
    runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(due).limit(100);
  for (const lease of leases) await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "pending_cleanup", cleanupStatus: "failed", failureReason: REPLACED_SANDBOX_CLEANUP_REASON, releasedAt: now, updatedAt: now,
    metadata: sql`(${environmentLeases.metadata} - ${ABANDONED_WORKSPACE_FILES_PARKED_KEY}::text) || ${JSON.stringify({
      pendingCleanupInFlight: false, pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
  }).where(and(eq(environmentLeases.id, lease.id), due)), { companyId: lease.companyId, runId: lease.runId ?? undefined, leaseId: lease.id });
}
