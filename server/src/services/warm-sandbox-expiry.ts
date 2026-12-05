import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { and, asc, eq, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
import { prepareSupersededWarmSandboxStop } from "./sandbox-stop-and-retain.js";

/**
 * Warm sandbox expiry.
 *
 * A warm run ends with its reusable lease `retained` and its sandbox still
 * running, so the next turn on the same task starts warm. Physical stop follows
 * the runner's idle window by two minutes. The original stop-only path assumes
 * its controller's in-memory timer already closed and saved the runner; a hard
 * controller restart loses that timer. The optional close-claim boundary below
 * is groundwork for recovery, not an installed recover-and-close owner.
 *
 * The warm window is the run's resolved runner idle timeout
 * (`resolveWarmRunnerIdleTimeoutMsForRun`). Acquisition saves it on the lease; the window starts when
 * the run releases the lease (`lastUsedAt`). A lease saved before the window was
 * recorded uses the longest window a run can configure, so it is never stopped
 * early.
 *
 * Due sandboxes are stopped through the existing stop-only contract
 * (`prepareSupersededWarmSandboxStop`): the lease moves to `pending_cleanup`
 * with a stop-and-retain intent, the environment cleanup sweep asks the
 * provider to stop the exact sandbox, and the confirmed stop releases the lease
 * as stopped and kept, which the next run on the task resumes. Nothing here
 * calls a provider or lists provider resources: only this instance's own lease
 * rows are judged, so another company's or environment's sandbox is never
 * touched.
 *
 * The environment cleanup worker wakes at `nextWarmSandboxStopAt` (and on every
 * lease release, and at boot), so an idle instance schedules one deadline and
 * never scans.
 */

/** Lease metadata key holding the run's warm window (ms), saved at acquisition. */
export const WARM_SANDBOX_IDLE_TIMEOUT_KEY = "warmSandboxIdleTimeoutMs";

/** Marker on the stop-and-retain intent: the warm window ended. */
export const WARM_WINDOW_EXPIRED_KEY = "warmWindowExpired";

export const WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS = 2 * 60_000;

const STOP_PAGE_SIZE = 25;

function positiveWindowSql(value: ReturnType<typeof sql>) {
  return sql`case when jsonb_typeof(${value}) = 'number' and (${value})::numeric > 0
    then (${value})::numeric end`;
}

/** Epoch ms when the runner's idle window ends, without the box-stop margin. */
export function warmRunnerIdleEndsAtSql() {
  const window = sql`least(coalesce(
    ${positiveWindowSql(sql`${environmentLeases.metadata}->${WARM_SANDBOX_IDLE_TIMEOUT_KEY}`)},
    ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS}), ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS})`;
  return sql`(extract(epoch from ${environmentLeases.lastUsedAt}) * 1000 + ${window})`;
}

/** The existing physical-stop deadline remains two minutes after runner close. */
export function warmWindowEndsAtSql() {
  return sql`(${warmRunnerIdleEndsAtSql()} + ${WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS})`;
}

export const WARM_RUNNER_IDLE_CLOSE_KEY = "warmRunnerIdleClose";
export const WARM_RUNNER_IDLE_CLOSE_FAILED_KEY = "warmRunnerIdleCloseFailed";

function warmRunnerIdleCloseExpiresAtSql() {
  return positiveWindowSql(sql`${environmentLeases.metadata}->${WARM_RUNNER_IDLE_CLOSE_KEY}->'expiresAtMs'`);
}

function warmRunnerIdleCloseHeldSql() {
  const expires = warmRunnerIdleCloseExpiresAtSql();
  // A malformed claim is not permission to stop its runner. Its owner must
  // settle it explicitly; a valid abandoned claim wakes at its saved expiry.
  return sql`(coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${WARM_RUNNER_IDLE_CLOSE_KEY}
    and (${expires} is null or ${expires} > extract(epoch from clock_timestamp()) * 1000))`;
}

/** Selection hint only, not proof of ownership or a verified save. The close
 * owner must revalidate the exact run, checkpoint, journal and backup digest.
 * Published stamps use canonical UTC ISO strings, so comparison needs no cast
 * of potentially malformed provider metadata to a PostgreSQL timestamp. */
export function warmRunnerUnclosedSql() {
  const stamp = sql`${environmentLeases.metadata}->'nativeHarnessBackup'`;
  return sql`(jsonb_typeof(${environmentLeases.metadata}->${WARM_SANDBOX_IDLE_TIMEOUT_KEY}) = 'number'
    and exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
      and run.company_id = ${environmentLeases.companyId} and run.runtime_mode = 'native' and run.status = 'succeeded'
      and not coalesce(${stamp}->>'schema' = 'paperclip.native-harness-backup-stamp.v2'
        and ${stamp}->>'authorizedProviderLeaseId' = ${environmentLeases.providerLeaseId}
        and ${stamp}->>'normalizedSessionId' = run.native_session_id::text
        and ${stamp}->>'runnerInstanceId' = run.runner_instance_id::text
        and ${stamp}->>'completedAt' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}Z$'
        and ${stamp}->>'completedAt' >= to_char(${environmentLeases.lastUsedAt} at time zone 'UTC',
          'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'), false)))`;
}

/** This callback claims and registers tracked close work, not provider I/O in
 * the sweep. It must prove the previous controller gone, serialize with lease
 * reuse and run admission, and publish a verified save before releasing its
 * durable claim. A selected lease alone never authorizes session.close(). */
export type ClaimWarmRunnerIdleClose = (lease: typeof environmentLeases.$inferSelect) => Promise<void>;

export async function closeUnownedWarmRunnersPastWindow(
  db: Db, claimClose: ClaimWarmRunnerIdleClose, now = new Date(),
): Promise<{ inspected: number }> {
  const ends = warmRunnerIdleEndsAtSql();
  const due = await db.select().from(environmentLeases).where(and(
    warmSandboxExpiryCandidateCondition(), warmRunnerUnclosedSql(),
    sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${WARM_RUNNER_IDLE_CLOSE_FAILED_KEY})`,
    sql`${ends} <= ${now.getTime()}`,
  )).orderBy(asc(environmentLeases.lastUsedAt)).limit(STOP_PAGE_SIZE);
  for (const lease of due) await claimClose(lease);
  return { inspected: due.length };
}

/**
 * A retained warm sandbox that only its own ended run references. Anything
 * still using the sandbox holds it: a live run's lease on the same sandbox, a
 * run on the task that is starting now (it may be resuming this sandbox before
 * its lease is written), or an operation already in progress on the lease.
 * Superseded and replaced leases belong to the retained-orphan settle.
 * Plugin Runner task leases (`driver: "plugin"`) are excluded: their cleanup
 * releases through the plugin rather than the verified stop-only contract, so
 * it cannot promise to keep the task's files.
 */
export function warmSandboxExpiryCandidateCondition(includeIdleCloseClaims = false) {
  return and(
    eq(environmentLeases.status, "retained"),
    eq(environmentLeases.leasePolicy, "reuse_by_environment"),
    sql`coalesce(${environmentLeases.metadata}->>'driver', '') <> 'plugin'`,
    sql`${environmentLeases.heartbeatRunId} is not null`,
    sql`${environmentLeases.provider} is not null and ${environmentLeases.provider} <> 'local'`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ?| array['nativeWorkspaceExportResume',
      'sandboxStopAndRetain', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup', 'runnerTaskSourceConsumer',
      'portableTaskSuccessor', 'reusableLeaseSuccessor', 'reusableSandboxLeaseSuperseded',
      ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}])`,
    includeIdleCloseClaims ? undefined : sql`not ${warmRunnerIdleCloseHeldSql()}`,
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`,
    sql`coalesce(${environmentLeases.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}', '') <> 'pending'`,
    sql`not exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
      and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))`,
    sql`not exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
      and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
      and other.status in ('active', 'retained', 'pending_cleanup'))`,
    sql`not exists (select 1 from heartbeat_runs other where other.company_id = ${environmentLeases.companyId}
      and other.id <> ${environmentLeases.heartbeatRunId} and other.status = 'running'
      and ${environmentLeases.issueId} is not null
      and (other.issue_id = ${environmentLeases.issueId} or other.native_issue_id = ${environmentLeases.issueId}))`,
  );
}

/** Next physical stop, or (when explicitly enabled by a close owner) the
 * earlier unsaved-runner deadline. Do not enable runner-close wakes until the
 * recover-and-close owner and its admission fence are installed together. */
export async function nextWarmSandboxStopAt(db: Db, includeRunnerClose = false): Promise<number | null> {
  const stop = warmWindowEndsAtSql();
  const deadline = includeRunnerClose ? sql`case when ${warmRunnerUnclosedSql()}
    and not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${WARM_RUNNER_IDLE_CLOSE_FAILED_KEY})
    then ${warmRunnerIdleEndsAtSql()} else ${stop} end` : stop;
  const expires = warmRunnerIdleCloseExpiresAtSql();
  const [row] = await db.select({ next: sql<string | null>`min(case
    when ${warmRunnerIdleCloseHeldSql()} and ${expires} is null then null
    else greatest(${deadline}, coalesce(${expires}, 0)) end)` })
    .from(environmentLeases).where(warmSandboxExpiryCandidateCondition(true));
  return row?.next == null ? null : Number(row.next);
}

/**
 * Hand every retained warm sandbox whose window has ended to the stop-only
 * cleanup. Returns how many were handed over; the cleanup sweep that follows
 * dispatches their stops at once.
 */
export async function stopWarmSandboxesPastWindow(db: Db, now = new Date()): Promise<{ stopping: number }> {
  const ends = warmWindowEndsAtSql();
  const due = await db.select({ lease: environmentLeases, endsAt: sql<string>`${ends}` }).from(environmentLeases)
    .where(and(warmSandboxExpiryCandidateCondition(), sql`${ends} <= ${now.getTime()}`))
    .orderBy(asc(environmentLeases.lastUsedAt)).limit(STOP_PAGE_SIZE);
  let stopping = 0;
  for (const { lease, endsAt } of due) {
    // The stop intent is a compare-and-swap on the exact retained row, so a run
    // that reacquired the sandbox since this read keeps it.
    const prepared = await prepareSupersededWarmSandboxStop(db, lease, {
      [WARM_WINDOW_EXPIRED_KEY]: true, warmWindowEndedAt: new Date(Number(endsAt)).toISOString(),
    });
    if (prepared) stopping++;
  }
  return { stopping };
}

export async function stopWarmSandboxesPastWindowWhenDue(db: Db, now = new Date()): Promise<{ stopping: number }> {
  const next = await nextWarmSandboxStopAt(db);
  if (next === null || next > now.getTime()) return { stopping: 0 };
  return await stopWarmSandboxesPastWindow(db, now);
}

/** Lease metadata that records the run's warm window, or nothing for a run
 * that keeps no warm runner on the sandbox. */
export function warmSandboxWindowMetadata(warmRunnerIdleTimeoutMs: number | undefined): Record<string, number> {
  return warmRunnerIdleTimeoutMs !== undefined && Number.isSafeInteger(warmRunnerIdleTimeoutMs) && warmRunnerIdleTimeoutMs > 0
    ? { [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: warmRunnerIdleTimeoutMs } : {};
}
