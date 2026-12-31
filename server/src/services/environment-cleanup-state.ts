import { and, eq, or, sql } from "drizzle-orm";
import { environmentLeases, sandboxCreationOperations, type Db } from "@paperclipai/db";
import { hasDeferredEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { nextAbandonedWorkspaceFileHoldExpiryAt } from "./remote-workspace-abandoned-files-hold.js";
import { nextReplacedSandboxCleanupAt } from "./replaced-sandbox-cleanup.js";
import { programLimits } from "./sandbox-program.fork.js";
import { nextProgramAt } from "./sandbox-program-stop.fork.js";
import { nextWarmSandboxStopAt } from "./warm-sandbox-expiry.js";
import { STOPPED_FOR_HOLDER_KEY } from "./sandbox-stop-and-retain.js";

export const ENVIRONMENT_CLEANUP_RETRY_MS = 5 * 60_000;
const EMERGENCY_STOP_RETRY_MS = 30_000;

// Escalate and slow cleanup after this many attempts; never abandon a live lease.
export const PENDING_CLEANUP_SWEEP_ATTEMPT_CAP = 5;

// The reaper stores its retry attempt count under this key in the lease metadata.
export const PENDING_CLEANUP_ATTEMPTS_METADATA_KEY = "pendingCleanupRetryAttempts";

/**
 * Whether a lease's `pendingCleanupInFlight` claim is still actively fencing
 * other callers. Missing or non-numeric expiry fails closed (treated as
 * active); an expiry at or before `nowMs` (including one explicitly ended by
 * `settleEnvironmentTeardownClaim`) has lapsed and may be reclaimed.
 */
export function isPendingCleanupInFlight(
  metadata: Record<string, unknown> | null | undefined,
  nowMs = Date.now(),
): boolean {
  if (metadata?.pendingCleanupInFlight !== true) return false;
  const expiresAt = metadata.pendingCleanupLeaseExpiresAtMs;
  return typeof expiresAt !== "number" || !Number.isFinite(expiresAt) || expiresAt > nowMs;
}

// Read the stored retry attempt count as a safe value, directly in SQL. A
// provider can write a malformed value under the attempts key. The type guard
// makes any non-number value read as zero. The reader computes as numeric and
// never casts to int, so a finite number outside the 32-bit range (for example
// 1e300) never throws. The reader clamps a negative value to zero and a positive
// value to the attempt cap. One malformed lease therefore never aborts the page
// sweep. This matches the TypeScript reader `readPendingCleanupRetryAttempts`,
// which clamps to the same range. The claim predicate compares the two readers,
// so both must yield the same value for every input.
export function pendingCleanupAttemptsSql() {
  return sql`
    case
      when jsonb_typeof(${environmentLeases.metadata} -> ${PENDING_CLEANUP_ATTEMPTS_METADATA_KEY}) = 'number'
        then least(
          greatest(
            floor((${environmentLeases.metadata} ->> ${PENDING_CLEANUP_ATTEMPTS_METADATA_KEY})::numeric),
            0
          ),
          ${PENDING_CLEANUP_SWEEP_ATTEMPT_CAP}
        )
      else 0
    end`;
}

// Choose the `jsonb_set` target root. A provider can write a scalar or array
// metadata root. `jsonb_set` fails on a non-object root, so the reader uses the
// stored metadata only when its root is an object. A NULL, scalar, or array root
// reads as an empty object. `jsonb_typeof(NULL)` is NULL, so the else branch also
// covers a NULL root.
export function pendingCleanupMetadataObjectSql() {
  return sql`case when jsonb_typeof(${environmentLeases.metadata}) = 'object' then ${environmentLeases.metadata} else '{}'::jsonb end`;
}

export function recoverableSandboxCreationCondition() {
  return and(
    sql`${sandboxCreationOperations.state} in ('pending', 'needs_reconciliation')`,
    or(
      sql`${sandboxCreationOperations.state} = 'pending'`,
      and(
        sql`${sandboxCreationOperations.state} = 'needs_reconciliation'`,
        sql`coalesce(${sandboxCreationOperations.metadata}->>'creationReconciliationReason', '') <> 'company_deleted'`,
        sql`${sandboxCreationOperations.metadata}->>'runnerTaskLease' = 'true'`,
        sql`jsonb_typeof(${sandboxCreationOperations.metadata}->'runnerTaskCreationContextId') = 'string' and ${sandboxCreationOperations.metadata}->>'runnerTaskCreationContextId' <> ''`,
        or(sql`jsonb_typeof(${sandboxCreationOperations.metadata}->'creationProviderLeaseId') = 'string' and ${sandboxCreationOperations.metadata}->>'creationProviderLeaseId' <> ''`,
          and(sql`${sandboxCreationOperations.metadata}->>'creationOperationVersion' = '1'`,
            sql`jsonb_typeof(${sandboxCreationOperations.metadata}->'providerMetadata') = 'object'`)),
      ),
    ),
  );
}

export function recoveredCleanupFirstAttemptSql() {
  return sql`(${environmentLeases.failureReason} in ('orphaned_active_lease_recovered', 'retained_orphan_sandbox_released', 'plugin_runner_task_cleanup_unconfirmed', 'release_cleanup_failed')
    or ${environmentLeases.metadata}->'sandboxStopAndRetain'->>'recoveredOrphanedRunLease' = 'true'
    or ${environmentLeases.metadata}->'sandboxStopAndRetain'->>'warmWindowExpired' = 'true'${programLimits()
      ? sql` or ${environmentLeases.metadata}->'sandboxStopAndRetain'->>'sandboxProgramCancelled' = 'true'` : sql``}
    or ${environmentLeases.metadata}->${STOPPED_FOR_HOLDER_KEY}->>'leaseId' = ${environmentLeases.id}::text
    or ${environmentLeases.metadata}->'workspaceRecoveryCleanup'->>'runId' = ${environmentLeases.heartbeatRunId}::text)
    and coalesce(${environmentLeases.metadata}->>'pendingCleanupRetryAttempts', '0') = '0'
    and coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`;
}

export function pendingCleanupDeadlineSql(now = Date.now()) {
  const deadline = sql`case
    when ${environmentLeases.metadata}->>'pendingCleanupInFlight' = 'true'
      and ${environmentLeases.metadata} ? 'pendingCleanupLeaseExpiresAtMs'
      then ${environmentLeases.metadata}->'pendingCleanupLeaseExpiresAtMs'
    else ${environmentLeases.metadata}->'pendingCleanupRetryAfterMs' end`;
  return sql`case when jsonb_typeof(${deadline}) = 'number' then
    case when (${deadline})::numeric <= ${now + 30 * 60_000 + 1_000}
      then greatest(0, (${deadline})::numeric) else 0 end
    else 0 end`;
}

// Use the lease's own company at each read and write: a sweep can span a Resume.
export function pendingCleanupBackoffMsSql(backoffMs: number) {
  if (backoffMs <= 4_000) return sql`${backoffMs}::bigint`;
  // Only the short initial series of stop-only checks after a save. The sweep's
  // existing escalation and persisted cooldown still apply if the box hangs.
  return sql`case when ${environmentLeases.metadata}#>>'{sandboxStopAndRetain,savedWorkspace}' = 'true'
    and ${pendingCleanupAttemptsSql()} < ${PENDING_CLEANUP_SWEEP_ATTEMPT_CAP} then 4000
    when ${backoffMs}::bigint <= ${EMERGENCY_STOP_RETRY_MS} then ${backoffMs}::bigint
    when exists (
    select 1 from companies c where c.id = ${environmentLeases.companyId}
      and c.status = 'paused' and c.pause_reason = 'emergency_stop'
  ) then ${EMERGENCY_STOP_RETRY_MS}::bigint else ${backoffMs}::bigint end`;
}

// Aim for +5, +10, +20, +40, +80 and +160 seconds. Index zero is the original stop
// if the sweep makes it; the other indices are the gaps after each check.
export const STOP_CHECK_DELAYS_MS = [5_000, 5_000, 10_000, 20_000, 40_000, 80_000] as const;
/** The first ordinary try comes when it would have come without the quick checks. */
export const FIRST_ORDINARY_TRY_AFTER_CHECKS_MS = ENVIRONMENT_CLEANUP_RETRY_MS - STOP_CHECK_DELAYS_MS.reduce<number>((sum, ms) => sum + ms, 0);

/** A run's own release leaves retryAfter=0 and stamps releasedAt when the
 * provider doesn't confirm. A prepared but unasked stop still has its request
 * id as attempt id. After that first answer only the last sweep's claim can
 * grant another quick check. No short schedule for exports or destruction. */
export function pendingStopCheckSql() {
  const m = environmentLeases.metadata;
  const next = sql`${m}#>>'{pendingCleanupController,nextStopCheck}'`;
  return sql<number | null>`case when ${m}#>>'{sandboxStopAndRetain,schema}' = 'paperclip.sandbox-stop-and-retain.v1'
    and not (${m} ? 'nativeWorkspaceExportResume') and ${environmentLeases.releasedAt} is not null
    and jsonb_typeof(${m}->'pendingCleanupAttemptId') = 'string' and ${m}->>'pendingCleanupInFlight' = 'false'
    and ${m}->>'pendingCleanupRetryCapWarned' = 'false' and (
      exists (select 1 from heartbeat_runs waiting where waiting.company_id = environment_leases.company_id
        and waiting.status in ('queued', 'scheduled_retry') and (waiting.retry_of_run_id = environment_leases.heartbeat_run_id
          or coalesce(waiting.issue_id, waiting.native_issue_id) = environment_leases.issue_id
          or (waiting.issue_id is null and waiting.native_issue_id is null and waiting.context_snapshot->>'issueId' = environment_leases.issue_id::text)))
      or exists (select 1 from agent_wakeup_requests message where message.company_id = environment_leases.company_id
        and message.status = 'deferred_issue_execution' and message.requested_by_actor_type = 'user'
        and message.payload->>'issueId' = environment_leases.issue_id::text))
    then case when ${m}#>>'{pendingCleanupController,attemptId}' = ${m}->>'pendingCleanupAttemptId'
        and ${next} in ('1','2','3','4','5','6') then (${next})::int
      when ${m}->>'pendingCleanupRetryAfterMs' = '0' then
        case when ${m}->>'pendingCleanupAttemptId' = ${m}#>>'{sandboxStopAndRetain,requestId}' then 0 else 1 end
    end end`;
}

// A check can shorten the row-age and worker-spacing floors, never the
// persisted cooldown or another controller's claim. Startup skips row age.
export function pendingCleanupBackoffSql(backoffMs: number, earliest = 0) {
  return sql`case when ${pendingStopCheckSql()} > 0 then
    extract(epoch from ${environmentLeases.releasedAt}) * 1000 + ${STOP_CHECK_DELAYS_MS[0]}
    when ${environmentLeases.metadata}#>>'{pendingCleanupController,nextStopCheck}' = '7' or ${backoffMs <= 0} or (${recoveredCleanupFirstAttemptSql()}) then ${earliest}::numeric
    else greatest(${earliest}::numeric, extract(epoch from ${environmentLeases.updatedAt}) * 1000 + ${pendingCleanupBackoffMsSql(backoffMs)}) end`;
}

export async function nextEnvironmentCleanupAt(db: Db, backoffMs = ENVIRONMENT_CLEANUP_RETRY_MS, earliest = 0): Promise<number | null> {
  const [row] = await db.select({ next: sql<string | null>`min(greatest(${pendingCleanupBackoffSql(backoffMs, earliest)},
    ${pendingCleanupDeadlineSql()}))` }).from(environmentLeases).where(sql`${environmentLeases.status} = 'pending_cleanup'`);
  const [creation] = await db.select({ next: sql<string | null>`min(extract(epoch from ${sandboxCreationOperations.nextAttemptAt}) * 1000)` })
    .from(sandboxCreationOperations).where(recoverableSandboxCreationCondition());
  const expiry = await nextAbandonedWorkspaceFileHoldExpiryAt(db);
  const warmStop = await nextWarmSandboxStopAt(db);
  const replaced = await nextReplacedSandboxCleanupAt(db, backoffMs);
  const buffered = hasDeferredEnvironmentCleanup(db) ? Date.now() + backoffMs : null;
  const deadlines = [creation?.next, expiry, warmStop, replaced, buffered, await nextProgramAt(db)]
    .filter((value): value is string | number => value != null).map(value => Math.max(earliest, Number(value)));
  if (row?.next != null) deadlines.push(Number(row.next));
  return deadlines.length ? Math.min(...deadlines) : null;
}
