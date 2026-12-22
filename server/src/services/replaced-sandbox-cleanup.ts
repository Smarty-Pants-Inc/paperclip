import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY } from "./remote-workspace-abandoned-files-hold.js";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import { nativeRunNeverLaunchedRunner } from "./environment-lease-release-deferral.js";
import { withWorkspaceLockKeepalive } from "./native-runtime/native-workspace-lock-keepalive.js";
import { readNativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";
import { reusableSandboxRetired, reusableSandboxRetiredSql } from "./reusable-sandbox-kept-marker.js";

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
    sql`not ${heldByAnotherLeaseSql()}`,
  );
}

const heldByAnotherLeaseSql = () => sql`exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
  and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
  and other.status in ('active', 'retained', 'pending_cleanup'))`;

const ownRunLiveSql = () => sql`exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
  and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))`;

/** Whether a replaced sandbox is in use: its own run is live, again or still, or another lease holds the same sandbox. */
export const replacedSandboxInUseSql = () => sql`(${ownRunLiveSql()} or ${heldByAnotherLeaseSql()})`;

/** The same question for one lease. */
export async function replacedSandboxInUse(db: Pick<Db, "select">, leaseId: string): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, leaseId), reusableSandboxRetiredSql(), replacedSandboxInUseSql()));
  return Boolean(row);
}

let takingDown: Promise<unknown> = Promise.resolve();

/**
 * Makes the provider call that takes a replaced sandbox down, unless the sandbox is in use: then it answers null. The
 * question and the call are under the lock that every new lease of the sandbox takes, so a new lease is seen here, or it
 * waits until the call is over. The lock has its own connection and is kept alive when the database limits idle
 * transactions. One call at a time in this process.
 */
export function whileReplacedSandboxUnused<T>(db: Db, lease: { id: string; companyId: string; provider: string | null; providerLeaseId: string | null },
  call: () => Promise<T>): Promise<{ result: T } | null> {
  const next = () => withDedicatedDbConnection(db, lock => lock.transaction(async tx => {
    await lockLeaseAllocation(tx, lease);
    const [limit] = await tx.execute<{ ms: string | null }>(sql`select
      (select setting::bigint from pg_settings where name = 'idle_in_transaction_session_timeout') as ms`);
    return await replacedSandboxInUse(tx, lease.id) ? null
      : withWorkspaceLockKeepalive(tx, Number(limit?.ms), async () => ({ result: await call() }));
  }));
  const mine = takingDown.then(next);
  takingDown = mine.catch(() => undefined);
  return mine;
}

/**
 * A claimed cleanup of a replaced sandbox can have waited for minutes. In that time its run can go on in it, or another
 * lease can take it. Then this gives the sandbox back in one write, with a stop that was already decided, and answers
 * true. The pass below takes it down when that use has ended.
 */
export async function handBackReplacedSandboxInUse(db: Db, lease: { id: string; companyId: string; heartbeatRunId: string | null },
  attemptId: string): Promise<boolean> {
  const back = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "retained", cleanupStatus: "success", failureReason: null, updatedAt: new Date(),
    metadata: sql`(${environmentLeases.metadata} - 'sandboxStopAndRetain') || ${JSON.stringify({
      pendingCleanupInFlight: false, pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "pending_cleanup"), reusableSandboxRetiredSql(),
    sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attemptId}`,
    sql`${environmentLeases.metadata}->>'pendingCleanupInFlight' = 'true'`,
    // A recovery that works on the sandbox keeps its own rules.
    sql`not (${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup'])`,
    sql`not coalesce(${environmentLeases.metadata}->'sandboxStopAndRetain' ? 'priorStop', false)`,
    replacedSandboxInUseSql())).returning({ id: environmentLeases.id }),
  { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
  return back.length > 0;
}

/**
 * Whether a replaced sandbox can hold the only copy of its run's last turn. Its session counts as saved only when the
 * verified save of this very sandbox was made after the run ended and after the last turn it recorded. A save from the
 * middle of a run says nothing about the turns that followed. Such a sandbox is stopped and keeps its disk; it is never
 * destroyed by itself. A run that never started a runner left nothing in it.
 */
export async function replacedSandboxUnsaved(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId" | "metadata">): Promise<boolean> {
  if (!reusableSandboxRetired({ metadata: lease.metadata ?? {} }) || !lease.heartbeatRunId || !lease.providerLeaseId
    || !lease.provider || lease.provider === "local") return false;
  if ((lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return false;
  const [run] = await db.select({ finishedAt: heartbeatRuns.finishedAt, runtimeMode: heartbeatRuns.runtimeMode }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lease.heartbeatRunId), eq(heartbeatRuns.companyId, lease.companyId)));
  if (!run || (run.runtimeMode === "native" && await nativeRunNeverLaunchedRunner(db, lease.heartbeatRunId, lease.companyId))) return false;
  const savedAt = Date.parse(readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId)?.completedAt ?? "");
  if (!Number.isFinite(savedAt) || !run.finishedAt || savedAt < run.finishedAt.getTime()) return true;
  const [turn] = await db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, lease.companyId), eq(heartbeatRunEvents.runId, lease.heartbeatRunId),
    inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES))).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return Boolean(turn && savedAt < turn.at.getTime());
}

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
