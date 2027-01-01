import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { controllerInstances, environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
import { prepareSupersededWarmSandboxStop } from "./sandbox-stop-and-retain.js";
import { readWarmCloseOwed, WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { logger } from "../middleware/logger.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { readEnvironmentLeaseController } from "./environment-lease-controller.js";
import { isProcessRunAdmissionClosed } from "./heartbeat/run-admission.js";

/**
 * Warm sandbox expiry.
 *
 * A warm run ends with its reusable lease `retained` and its sandbox still
 * running, so the next turn on the same task starts warm. Once the run's warm
 * window has passed, nothing needs that sandbox running: the warm runner has
 * already gone idle. Before this, only the provider's own idle auto-stop ever
 * stopped it, and any provider activity (or a provider with no auto-stop) kept
 * it running, and billing, indefinitely.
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

/**
 * Lease metadata: when the expiry next looks at a sandbox whose warm session this
 * server still holds (epoch ms). That session saves only when it closes, and its own
 * idle close can run after the window ends (a person's Stop followed by a workspace
 * copy-back retry). Like every other stop road, the expiry closes the session first.
 * A busy or failed close is rechecked until WARM_CLOSE_HOLD_MS after the window end;
 * a close still running then gets one more WARM_CLOSE_HOLD_MS. Then the sandbox is
 * stopped and kept as before. With more than one controller the sweep can run on a
 * process that does not hold the session: when the lease's controller stamp names a
 * live peer and the lease has no backup stamp from after its run started, the expiry
 * waits the same bounded hold for that peer's own close to save it.
 */
export const WARM_EXPIRY_RECHECK_AT_KEY = "warmExpiryRecheckAt";
export const WARM_EXPIRY_RECHECK_MS = 30_000;

const STOP_PAGE_SIZE = 25;

function positiveWindowSql(value: ReturnType<typeof sql>) {
  return sql`case when jsonb_typeof(${value}) = 'number' and (${value})::numeric > 0
    then (${value})::numeric end`;
}

/** Epoch ms when the lease's warm window ends. */
export function warmWindowEndsAtSql() {
  const window = sql`least(coalesce(
    ${positiveWindowSql(sql`${environmentLeases.metadata}->${WARM_SANDBOX_IDLE_TIMEOUT_KEY}`)},
    ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS}), ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS})`;
  return sql`(extract(epoch from ${environmentLeases.lastUsedAt}) * 1000 + ${window} + ${WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS})`;
}

/** Epoch ms when the expiry next looks at the lease: its window end, or later while it waits for a held warm session's close. */
function warmExpiryDueAtSql() {
  return sql`greatest(${warmWindowEndsAtSql()},
    coalesce(${positiveWindowSql(sql`${environmentLeases.metadata}->${WARM_EXPIRY_RECHECK_AT_KEY}`)}, 0))`;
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
export function warmSandboxExpiryCandidateCondition() {
  return and(
    warmLeaseCondition(),
    warmMetadataCondition(),
    sql`not exists (select 1 from heartbeat_runs other where other.company_id = ${environmentLeases.companyId}
      and other.id <> ${environmentLeases.heartbeatRunId} and other.status = 'running'
      and ${environmentLeases.issueId} is not null
      and (other.issue_id = ${environmentLeases.issueId} or other.native_issue_id = ${environmentLeases.issueId}))`,
  );
}

function warmLeaseCondition() {
  return and(
    sql`${environmentLeases.status} = 'retained'`,
    eq(environmentLeases.leasePolicy, "reuse_by_environment"),
    sql`${environmentLeases.heartbeatRunId} is not null`,
    sql`${environmentLeases.provider} is not null and ${environmentLeases.provider} <> 'local'`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`not exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
      and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))`,
    sql`not exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
      and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
      and other.status in ('active', 'retained', 'pending_cleanup'))`,
  );
}

function warmMetadataCondition() {
  return and(
    sql`coalesce(${environmentLeases.metadata}->>'driver', '') <> 'plugin'`,
    sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ?| array['nativeWorkspaceExportResume',
      'sandboxStopAndRetain', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup',
      'portableTaskSuccessor', 'reusableLeaseSuccessor',
      ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}])`,
    // Fork: a box whose saved session went on in another box still runs, and no later settle stops it while its task stays.
    sql`coalesce(${environmentLeases.metadata}#>>'{reusableSandboxLeaseSuperseded,reason}', 'harness_backup_restored_elsewhere')
      = 'harness_backup_restored_elsewhere'`,
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`,
    sql`coalesce(${environmentLeases.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}', '') <> 'pending'`,
  );
}

/** When the next retained warm sandbox's window ends, or null when none waits. */
export async function nextWarmSandboxStopAt(db: Db): Promise<number | null> {
  // For the whole fleet, give the anti-join one equality key per task binding.
  // The point check above uses the equivalent OR. Null bindings never match;
  // equal bindings need no deduplication under NOT EXISTS.
  const noSuccessor = sql`not exists (
    select 1 from (
      select id, company_id, unnest(array[issue_id, native_issue_id]) as task_id
      from heartbeat_runs where status = 'running'
    ) other where other.company_id = ${environmentLeases.companyId}
      and other.id <> ${environmentLeases.heartbeatRunId} and other.task_id = ${environmentLeases.issueId})`;

  // Join before the poorly estimated JSON filters. The empty path returns the
  // entire JSON value unpacked; OFFSET 0 keeps PostgreSQL from inlining that
  // read into each guard and each term of the deadline.
  const leases = db.select({
    lastUsedAt: environmentLeases.lastUsedAt,
    metadata: sql`${environmentLeases.metadata} #> '{}'`.as("metadata"),
  }).from(environmentLeases).where(sql`${and(warmLeaseCondition(), noSuccessor)} offset 0`).as("environment_leases");
  const [row] = await db.select({ next: sql<string | null>`min(${warmExpiryDueAtSql()})` })
    .from(leases).where(warmMetadataCondition());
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
    .where(and(warmSandboxExpiryCandidateCondition(), sql`${warmExpiryDueAtSql()} <= ${now.getTime()}`))
    .orderBy(asc(environmentLeases.lastUsedAt)).limit(STOP_PAGE_SIZE);
  let stopping = 0;
  for (const { lease: listed, endsAt } of due) {
    // The page is read once; a close below can take long enough for a later candidate to
    // change hands. Act only on the exact retained generation that was listed.
    let lease = await currentGeneration(db, listed);
    if (!lease) continue;
    const holdEnds = Number(endsAt) + WARM_CLOSE_HOLD_MS;
    if (lease.environmentId && lease.providerLeaseId) {
      const executor = await import("./native-runtime/native-session-executor.js");
      // A warm session this server still holds for this lease's run saves only when it
      // closes. Close it first, as the release, destroy and delete roads do, and only that
      // run's session: never a successor's on the same sandbox.
      const scope = { environmentId: lease.environmentId, providerLeaseId: lease.providerLeaseId,
        ...(lease.heartbeatRunId ? { ownerRunId: lease.heartbeatRunId } : {}) };
      if (executor.warmNativeSessionHeldOnSandbox(scope)) {
        // Right before the close: still an expiry candidate (no successor run on the task,
        // no other lease on the sandbox). A successor may be resuming this sandbox.
        if (!await stillExpiryCandidate(db, lease)) continue;
        // Once this server is shutting down, the restart sweep owns its held sessions'
        // closes (with their own budget). Checked after the last await before the close:
        // do not start a close here, which would lengthen the shutdown's delivery-work
        // stop, and do not stop the sandbox under the session.
        if (isProcessRunAdmissionClosed()) continue;
        const closing = await executor.closeWarmNativeSessionsForEnvironment({ ...scope,
          reason: "warm window ended", forceStopUnsettled: false, retryIdleCloseOnFailure: true, db })
          .catch(() => ({ closed: 0, busy: 0, failed: 1, failures: [] }));
        // The close stamps its backup on the lease; read the row again so the stop below
        // lands in this pass, and only if the lease is still this run's retained lease.
        const after = await currentGeneration(db, lease, { allowMetadataChange: true });
        if (!after) continue;
        lease = after;
        if (executor.warmNativeSessionHeldOnSandbox(scope)) {
          // Never cut a close that is still running: it gets one more hold past the first.
          const waitEnds = holdEnds + (closing.busy > 0 ? WARM_CLOSE_HOLD_MS : 0);
          if (now.getTime() < waitEnds) {
            await writeWarmExpiryRecheck(db, lease, Math.min(now.getTime() + WARM_EXPIRY_RECHECK_MS, waitEnds));
            logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
              busy: closing.busy, failed: closing.failed, holdLeftMs: waitEnds - now.getTime() },
            "warm window ended with its warm session still held; the expiry waits for the session to close");
            continue;
          }
          logger.warn({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
            busy: closing.busy, failed: closing.failed },
          "warm window hold ended before the warm session closed; stopping and keeping the sandbox, the session stays on its disk");
        }
      } else if (await peerOwesWarmClose(db, lease)) {
        if (now.getTime() < holdEnds) {
          await writeWarmExpiryRecheck(db, lease, Math.min(now.getTime() + WARM_EXPIRY_RECHECK_MS, holdEnds));
          logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
            holdLeftMs: holdEnds - now.getTime() },
          "warm window ended while a peer controller still owes the warm session's backup; the expiry waits for it");
          continue;
        }
        logger.warn({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId },
          "warm window hold ended before a peer controller saved the warm session; stopping and keeping the sandbox, the session stays on its disk");
      }
    }
    // The stop intent is a compare-and-swap on the exact retained row, so a run
    // that reacquired the sandbox since this read keeps it.
    // The candidate test is part of the stop's own compare-and-swap, so a successor that
    // started (or reacquired the sandbox) after the read or during the close keeps it.
    const prepared = await prepareSupersededWarmSandboxStop(db, lease, {
      [WARM_WINDOW_EXPIRED_KEY]: true, warmWindowEndedAt: new Date(Number(endsAt)).toISOString(),
    }, warmSandboxExpiryCandidateCondition());
    if (prepared) stopping++;
  }
  return { stopping };
}

/**
 * The lease row as it is now, if it is still the retained lease of the same run (and,
 * unless allowMetadataChange, with the same metadata) that the expiry listed.
 */
async function currentGeneration(db: Db, listed: typeof environmentLeases.$inferSelect,
  options: { allowMetadataChange?: boolean } = {}): Promise<typeof environmentLeases.$inferSelect | null> {
  const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, listed.id)).limit(1);
  if (!row || row.status !== "retained" || row.heartbeatRunId !== listed.heartbeatRunId
    || row.providerLeaseId !== listed.providerLeaseId) return null;
  if (!options.allowMetadataChange && JSON.stringify(row.metadata) !== JSON.stringify(listed.metadata)) return null;
  return row;
}

/** The lease still passes the expiry's candidate test: no live run of its own, no successor
 * run on its task, no other lease on the sandbox. */
async function stillExpiryCandidate(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, lease.id), warmSandboxExpiryCandidateCondition())).limit(1);
  return Boolean(row);
}

/**
 * When the expiry next looks at this exact lease generation: the same retained row, run
 * and metadata it read, so a run that reacquired the sandbox since keeps its lease as is.
 */
async function writeWarmExpiryRecheck(db: Db, lease: typeof environmentLeases.$inferSelect, recheckAt: number) {
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb)
    || ${JSON.stringify({ [WARM_EXPIRY_RECHECK_AT_KEY]: recheckAt })}::jsonb` })
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "retained"),
      lease.heartbeatRunId ? eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId) : sql`${environmentLeases.heartbeatRunId} is null`,
      sql`${environmentLeases.metadata} is not distinct from ${lease.metadata === null ? null : JSON.stringify(lease.metadata)}::jsonb`));
}

/** Fork: the server that ran the lease's run last, and so holds its session. After a hand-over the lease's stamp can still
 * name the first one (see also recovery-run-ownership.ts). */
async function warmSessionServer(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<string | null> {
  const [native] = lease.heartbeatRunId ? await db.select({ bootId: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.runId, lease.heartbeatRunId), eq(nativeRunFinalizations.companyId, lease.companyId))) : [];
  return native?.bootId ?? readEnvironmentLeaseController(lease.metadata)?.bootId ?? null;
}

/** Fork: every server that can be closing the session. The one whose release marked the lease put its own name there with the mark, and it
 * only does that for a session it holds, whatever server the run's row names. */
async function warmClosingServers(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<string[]> {
  const marked = readWarmCloseOwed(lease) ? readEnvironmentLeaseController(lease.metadata)?.bootId : null;
  return [...new Set([await warmSessionServer(db, lease), marked])].filter(bootId => bootId != null);
}

/** Fork: this server itself holds a session in the sandbox. */
async function warmSessionHeldHere(lease: typeof environmentLeases.$inferSelect, whose: { ownerRunId?: string; exceptRunId?: string } = {}): Promise<boolean> {
  if (!lease.environmentId || !lease.providerLeaseId) return false;
  const executor = await import("./native-runtime/native-session-executor.js");
  return executor.warmNativeSessionHeldOnSandbox({ environmentId: lease.environmentId, providerLeaseId: lease.providerLeaseId, ...whose });
}

/**
 * The lease's run executed on a live peer controller, which holds its warm session in
 * its own memory, and the lease has no backup stamp from after that run started.
 */
async function peerOwesWarmClose(db: Db, lease: typeof environmentLeases.$inferSelect,
  options: { closing?: boolean } = {}): Promise<boolean> {
  const peers = (await warmClosingServers(db, lease)).filter(bootId => bootId !== currentControllerBootId());
  if (peers.length === 0) return false;
  const [peer] = await db.select({ bootId: controllerInstances.bootId }).from(controllerInstances)
    .where(and(inArray(controllerInstances.bootId, peers), isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
      sql`${controllerInstances.leaseExpiresAt} > now()`)).limit(1);
  if (!peer) return false;
  const { warmSessionBackupOwed } = await import("./environment-runtime.js");
  return warmSessionBackupOwed(db, lease, options);
}

/**
 * Fork: until when this server leaves a finished run's sandbox alone, because the run's own server is up and can still be
 * closing the session it holds in memory; or null. An empty registry here is no proof that nothing is left to do, and neither
 * is a save: that server stops the sandbox itself, right after its close. The hold is the release's own: from its mark, or
 * from the end of the run while the release has not written one. A Stop ends it, except for another run's session in a
 * borrowed sandbox: that one ends when the server its mark names is done with it (borrowedOwnerDone, which also asks that
 * server again). A server that holds the run's session itself never waits. With now = 0: also a hold that is over.
 */
export async function peerWarmCloseHoldEnds(db: Db, lease: typeof environmentLeases.$inferSelect, now = Date.now()): Promise<number | null> {
  if (lease.status !== "active" || !lease.heartbeatRunId || !lease.providerLeaseId) return null;
  const owed = readWarmCloseOwed(lease);
  const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lease.heartbeatRunId), eq(heartbeatRuns.companyId, lease.companyId)));
  if (!run || run.status === "cancelled" && !owed?.borrowedCloseBootId) return null;
  const since = owed?.since ?? run.finishedAt;
  const ends = since ? new Date(since).getTime() + WARM_CLOSE_HOLD_MS : 0;
  if (ends <= now) return null;
  if (owed?.borrowedCloseBootId) {
    const { borrowedOwnerDone } = await import("./unsaved-session-box.fork.js");
    return owed.borrowedCloseBootId === currentControllerBootId() || await borrowedOwnerDone(db, lease, owed.borrowedCloseBootId) ? null : ends;
  }
  if (await warmSessionHeldHere(lease, { ownerRunId: lease.heartbeatRunId })) return null;
  return await peerOwesWarmClose(db, lease, { closing: true }) ? ends : null;
}

/**
 * Fork: a finished run's sandbox isn't taken from a server that can still be closing a session there: another one that is up
 * (peerWarmCloseHoldEnds), or this one, which holds a session there or marked the lease for its own release. For the same five minutes,
 * and a Stop cuts short only its own run's close.
 */
export async function warmClosePending(db: Db, lease: typeof environmentLeases.$inferSelect, now: number): Promise<boolean> {
  if (await peerWarmCloseHoldEnds(db, lease, now) !== null) return true;
  const owed = readWarmCloseOwed(lease), here = currentControllerBootId();
  const [run] = lease.heartbeatRunId ? await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lease.heartbeatRunId), eq(heartbeatRuns.companyId, lease.companyId))) : [];
  const since = owed?.since ?? run?.finishedAt, stopped = run?.status === "cancelled";
  if (!since || new Date(since).getTime() + WARM_CLOSE_HOLD_MS <= now) return false;
  if (owed?.borrowedCloseBootId) return owed.borrowedCloseBootId === here;
  if (await warmSessionHeldHere(lease, stopped ? { exceptRunId: lease.heartbeatRunId! } : {})) return true;
  if (!owed || stopped) return false;
  // The mark of a server that is gone holds up nobody.
  const servers = await warmClosingServers(db, lease);
  return servers.length === 0 || servers.includes(here);
}

/**
 * Fork: when to stop a finished run's sandbox although nobody put its release off: at the end of the wait for the run's own server, if
 * that one can't be counted on to come back. It is up and never released; or a hand-over left the first server's name on the lease, so
 * that no proof about that one frees the sandbox once the last one goes down; or this server still holds the session.
 */
export async function warmCloseOverdueAt(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<number | null> {
  const owed = readWarmCloseOwed(lease);
  if (lease.status !== "active" || !lease.heartbeatRunId || owed?.borrowedCloseBootId) return null;
  const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, lease.heartbeatRunId), eq(heartbeatRuns.companyId, lease.companyId)));
  const since = owed?.since ?? run?.finishedAt;
  if (!run || run.status === "cancelled" || !since) return null;
  const server = await warmSessionServer(db, lease);
  return server && server !== readEnvironmentLeaseController(lease.metadata)?.bootId || await warmSessionHeldHere(lease)
    ? new Date(since).getTime() + WARM_CLOSE_HOLD_MS : await peerWarmCloseHoldEnds(db, lease, 0);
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
