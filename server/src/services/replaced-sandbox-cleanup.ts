import { and, desc, eq, sql } from "drizzle-orm";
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

/** Every run that held this very sandbox under a lease, the latest first. Each run that takes a sandbox over has its own row. */
async function runsThatHeldSandbox(db: Db, lease: Pick<typeof environmentLeases.$inferSelect, "companyId" | "provider" | "providerLeaseId">) {
  const rows = await db.select({ id: heartbeatRuns.id, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt, runtimeMode: heartbeatRuns.runtimeMode })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id));
  return [...new Map(rows.map(run => [run.id, run])).values()];
}

/** The start of the last native run that started a runner in this sandbox. A run that never did has no work in it, but the runs before it can. */
export async function lastRunnerStartInSandbox(db: Db, lease: Parameters<typeof runsThatHeldSandbox>[1]): Promise<Date | null> {
  for (const run of await runsThatHeldSandbox(db, lease)) {
    if (run.runtimeMode === "native" && run.startedAt && !(await nativeRunNeverLaunchedRunner(db, run.id, lease.companyId))) return run.startedAt;
  }
  return null;
}

/**
 * Whether a replaced sandbox can hold the only copy of a run's last turn. Its session counts as saved only when the
 * verified save of this very sandbox was made after the end of every run that worked in it, and after the last turn
 * these recorded. A save from the middle of a run says nothing about the turns that followed, and the lease's own run
 * can have ended before it did anything in a sandbox that others used for days. Such a sandbox is stopped and keeps its
 * disk; it is never destroyed by itself. A run that never started a runner left nothing in it.
 */
export async function replacedSandboxUnsaved(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId" | "metadata">): Promise<boolean> {
  if (!reusableSandboxRetired({ metadata: lease.metadata ?? {} }) || !lease.heartbeatRunId || !lease.providerLeaseId
    || !lease.provider || lease.provider === "local") return false;
  if ((lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return false;
  const savedAt = Date.parse(readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId)?.completedAt ?? "");
  const runs = await runsThatHeldSandbox(db, lease);
  for (const run of runs) {
    if (Number.isFinite(savedAt) && run.finishedAt && savedAt >= run.finishedAt.getTime()) continue;
    if (run.runtimeMode !== "native" || !(await nativeRunNeverLaunchedRunner(db, run.id, lease.companyId))) return true;
  }
  if (!runs.length || !Number.isFinite(savedAt)) return false;
  // The last turn that each of them recorded, whatever its saved end says.
  const [later] = await db.execute(sql`select 1 from unnest(${sql.param(runs.map(run => run.id))}::uuid[]) held(run_id)
    cross join lateral (select turn.created_at from ${heartbeatRunEvents} turn where turn.company_id = ${lease.companyId}::uuid
      and turn.run_id = held.run_id and turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])
      order by turn.seq desc limit 1) last_turn
    where date_trunc('milliseconds', last_turn.created_at) > ${new Date(savedAt).toISOString()}::timestamptz limit 1`);
  return Boolean(later) || await replacedConversationUnsaved(db, lease);
}

/**
 * Whether the last lines of a conversation can lie in this sandbox alone, because the session opened another one there
 * since. The save of the later one says nothing about them. The Runner's own receipt (`session.started`; a resume writes
 * none) shows each replacement. The one before it counts as saved only by a verified save of that session from this
 * sandbox, made after its last turn here and before it was replaced. Every lease of the sandbox still has its save's
 * stamp. Without such a save the answer is yes.
 */
export async function replacedConversationUnsaved(db: Db, lease: Parameters<typeof runsThatHeldSandbox>[1]): Promise<boolean> {
  const here = and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!));
  const replaced = await db.execute<{ session: string; last_turn_ms: string; replaced_ms: string }>(sql`with held as (
      select distinct ${heartbeatRuns.id} as run_id, ${heartbeatRuns.nativeSessionId}::text as session from ${environmentLeases}
      join ${heartbeatRuns} on ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId} and ${heartbeatRuns.companyId} = ${environmentLeases.companyId}
      where ${here} and ${heartbeatRuns.nativeSessionId} is not null),
    started as (select held.session, event.created_at, lag(event.created_at) over (partition by held.session order by event.created_at, event.seq) as earlier
      from held join ${heartbeatRunEvents} event on event.company_id = ${lease.companyId}::uuid and event.run_id = held.run_id
      where event.event_type = 'session.started' and event.source_event_id is not null)
    select started.session, floor(extract(epoch from max(turn.created_at)) * 1000)::text as last_turn_ms,
      floor(extract(epoch from started.created_at) * 1000)::text as replaced_ms
    from started join held on held.session = started.session
      join ${heartbeatRunEvents} turn on turn.company_id = ${lease.companyId}::uuid and turn.run_id = held.run_id
        and turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])
        and turn.created_at < started.created_at and turn.created_at > coalesce(started.earlier, '-infinity')
    group by started.session, started.created_at`);
  if (!replaced.length) return false;
  const saves = (await db.select({ stamp: sql<unknown>`${environmentLeases.metadata}->'nativeHarnessBackup'` }).from(environmentLeases).where(here))
    .map(({ stamp }) => readNativeHarnessBackupStamp(stamp, lease.providerLeaseId!));
  return replaced.some(({ session, last_turn_ms, replaced_ms }) => !saves.some(save => save?.normalizedSessionId === session
    && Date.parse(save.completedAt) >= Number(last_turn_ms) && Date.parse(save.completedAt) <= Number(replaced_ms)));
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
