import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, type Db } from "@paperclipai/db";
import { controllerInstanceDispatchExpirySql, holdOwnControllerInstanceForClaim } from "./controller-instance-lease.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { readRunControllerReadiness, subscribeRunControllerReadiness, type ScanOwners } from "./run-start-handover.js";
import { limitTransaction } from "./transaction-limits.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

/** The instance-wide scans that run on one controller at a time, each with its own lease row. */
export const INSTANCE_SCAN_KINDS = ["accounting", "environment_cleanup", "terminal_workspaces", "ownership_report"] as const;
export type InstanceScanKind = (typeof INSTANCE_SCAN_KINDS)[number] | "attention_retention";
const scanTermKey = (kind: InstanceScanKind) => `generation:${kind}`;

/** Off by default: every controller then puts old attention items away by itself, as before. */
export function sharedAttentionRetentionEnabled() {
  return crossProcessWorkEnabled() && process.env.PAPERCLIP_ATTENTION_RETENTION_SCAN_LEASE === "true";
}

/**
 * How long an admission check waits for the scan row's lock. The waiting check holds this boot's own
 * controller row, which the dispatch lease renewal (`writeLease` in run-start-handover.ts) also writes
 * under its 1 s `writeStatementTimeoutMs`. PostgreSQL applies lock_timeout to each lock acquisition, and
 * a row lock queued behind another waiter takes two (the tuple lock, then the holder's transaction), so
 * a check holds that row for at most about twice this long: 600 ms, under the renewal's 1 s. A check
 * that cannot get the lock in time counts as refused and asks again after ADMISSION_LOCK_RETRY_MS.
 */
const ADMISSION_LOCK_TIMEOUT_MS = 300;
const ADMISSION_LOCK_RETRY_MS = 2_000;

/** Split-process startup only, outside the migration sequence like process_work_claims. */
export async function provisionInstanceScanLease(db: Pick<Db, "transaction">): Promise<void> {
  await db.transaction(async (tx) => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:instance_scan_leases', 0))`);
    await tx.execute(sql`create table if not exists instance_scan_leases (
      kind text primary key,
      holder_boot_id text,
      expires_at timestamptz
    )`);
    const kinds = sharedAttentionRetentionEnabled() ? [...INSTANCE_SCAN_KINDS, "attention_retention"] : INSTANCE_SCAN_KINDS;
    for (const kind of kinds) {
      await tx.execute(sql`insert into instance_scan_leases (kind) values (${kind}) on conflict do nothing`);
    }
  }, { isolationLevel: "read committed" });
}

// A lapsed lease does not release a PostgreSQL lock. A controller that stops while it holds a scan's row would
// keep every successor out for as long as it stays stopped, so PostgreSQL ends its transaction instead.
export const SCAN_ROW_IDLE_MS = 10_000;

/** The scan has a new holder. Thrown inside a transaction to undo what it changed. */
export class ScanMovedError extends Error {}

type Denial = { retryAt: number | null; holder?: string };
type Admission = Denial | { generation: string };
const watchers = new WeakMap<Db, Set<(owners: ScanOwners) => void>>();

/** The dispatch renewal reads all terms in its existing statement. This is a
 * wake signal only: never admit a pass or update a local term from this read. */
export function observeInstanceScans(db: Db, owners: ScanOwners) {
  for (const observe of watchers.get(db) ?? []) {
    try { observe(owners); }
    catch (error) { process.emitWarning(`Could not wake a shared scan: ${String(error)}`); }
  }
}

/**
 * Admission to start a pass of one shared scan, not authority over a pass already in progress.
 * Each admitted pass extends the scan's own row by `ttlMs`. A peer takes the row when the named
 * boot is stopped, fenced or being fenced, or when both the row and that boot's dispatch lease have
 * lapsed by the database clock. So a controller that stops running this scan (cleanup in an idle
 * drain) or stops altogether hands it on within `ttlMs`, while a controller that may still start
 * runs keeps it through quiet periods and long passes.
 */
export function createInstanceScanLease(db: Db, kind: InstanceScanKind, ttlMs: number) {
  const bootId = currentControllerBootId();
  // The term lives in a row of its own, as a decimal number in the text column. The table keeps the three
  // columns an older build reads and writes, and that build looks up its scans by name, so it never sees it.
  const termKey = scanTermKey(kind);
  const ttl = sql`${`${ttlMs} milliseconds`}::interval`;
  let denial: Denial | null = { retryAt: null };
  let pending: Promise<Admission> | null = null;
  let generation: string | undefined;
  let wakeSent = false;

  async function checkAdmission(): Promise<Admission> {
    try {
      return await db.transaction(async (tx) => {
        if (!await holdOwnControllerInstanceForClaim(tx)) return { retryAt: null };
        // A freeze after SELECT FOR UPDATE must not pin the scan lock indefinitely.
        await limitTransaction(tx, { lockMs: ADMISSION_LOCK_TIMEOUT_MS, idleMs: SCAN_ROW_IDLE_MS });
        const [lease] = await tx.execute<{ holder_boot_id: string | null }>(sql`
          select holder_boot_id from instance_scan_leases where kind = ${kind} for update`);
        if (!lease) throw new Error(`Instance scan lease row is missing: ${kind}`);

        if (lease.holder_boot_id !== null && lease.holder_boot_id !== bootId) {
          // Read a fresh snapshot after the row lock. Do not lock the rival's controller row: it may
          // hold that row while waiting for this one. Round up only the retry delay, not the
          // timestamps, and use the DB clock for both liveness and time remaining.
          const lapses = sql`greatest((select expires_at from instance_scan_leases where kind = ${kind}),
            ${controllerInstanceDispatchExpirySql()})`;
          const [holder] = await tx.select({
            remainingMs: sql<number | null>`ceil(extract(epoch from (${lapses} - clock_timestamp())) * 1000)::double precision`,
          }).from(controllerInstances).where(and(
            eq(controllerInstances.bootId, lease.holder_boot_id),
            isNull(controllerInstances.stoppedAt),
            isNull(controllerInstances.fencedAt),
            isNull(controllerInstances.fencedByEpoch),
          ));
          if (holder?.remainingMs != null && holder.remainingMs > 0) return { retryAt: performance.now() + holder.remainingMs, holder: lease.holder_boot_id };
        }

        // The scan's row is locked, so nobody else can move the term. It advances only with the holder.
        if (lease.holder_boot_id !== bootId) {
          await tx.execute(sql`insert into instance_scan_leases (kind, holder_boot_id) values (${termKey}, '1')
            on conflict (kind) do update set holder_boot_id = (instance_scan_leases.holder_boot_id::bigint + 1)::text`);
        }
        const [grant] = await tx.execute<{ generation: string | null }>(sql`update instance_scan_leases set
          holder_boot_id = ${bootId}, expires_at = clock_timestamp() + ${ttl} where kind = ${kind}
          returning (select term.holder_boot_id from instance_scan_leases term where term.kind = ${termKey}) as generation`);
        if (!grant?.generation) throw new Error(`Instance scan lease row disappeared: ${kind}`);
        return { generation: grant.generation };
      }, { isolationLevel: "read committed" });
    } catch (error) {
      if (postgresErrorCode(error) === "55P03") return { retryAt: performance.now() + ADMISSION_LOCK_RETRY_MS };
      throw error;
    }
  }

  return {
    subscribe(wake: () => void) {
      const listeners = watchers.get(db) ?? new Set<(owners: ScanOwners) => void>();
      watchers.set(db, listeners);
      const observe = (owners: ScanOwners) => {
        if (generation === undefined || denial || pending || wakeSent) return;
        const term = owners[termKey];
        // Ignore snapshots older than our committed grant. Also notice a peer
        // from an older build which changed the holder without advancing the term.
        if (!term || BigInt(term) < BigInt(generation) || (owners[kind] === bootId && term === generation)) return;
        wake();
        wakeSent = true;
      };
      listeners.add(observe);
      return () => { listeners.delete(observe); };
    },
    async tryAcquire(onHandoff?: () => void): Promise<boolean> {
      // Serialize this scan's checks so overlapping passes share a denial, never a grant.
      while (pending) await pending.catch(() => {});
      if (denial?.retryAt != null && performance.now() < denial.retryAt) return false;
      pending = checkAdmission();
      try {
        const result = await pending;
        if (!("generation" in result)) { denial = result; return false; }
        denial = null;
        wakeSent = false;
        if (generation !== result.generation) onHandoff?.();
        generation = result.generation;
        return true;
      } catch (error) {
        denial = { retryAt: null };
        throw error;
      } finally {
        pending = null;
      }
    },
    pageGuard() {
      const term = generation;
      if (term === undefined || denial) throw new Error("A scan page needs a committed grant");
      return {
        current: () => !wakeSent && generation === term,
        /** Last in a transaction that writes for this scan: share the scan's rows until it commits, or undo it.
         * A paused process may not have noticed yet that the scan has moved on. The write before this takes as
         * long as it needs. From here on the transaction only commits, and PostgreSQL ends it if it doesn't. */
        confirm: async (tx: Pick<Db, "execute">) => {
          await limitTransaction(tx, { idleMs: SCAN_ROW_IDLE_MS, lockMs: 2_000, statementMs: 5_000 });
          const [row] = await tx.execute<{ held: boolean }>(sql`select exists (select 1 from instance_scan_leases scan
            join instance_scan_leases term on term.kind = ${termKey}
            where scan.kind = ${kind} and scan.holder_boot_id = ${bootId}
              and term.holder_boot_id = ${term} for share of scan, term) as held`);
          if (!row?.held) throw new ScanMovedError(`The scan has a new holder: ${kind}`);
        },
      };
    },
    deniedHolder: () => denial?.holder,
    // Use a monotonic countdown for admission; translate to local wall time only for the scheduler.
    nextCheckAt: (): Date | null => denial?.retryAt == null ? null
      : new Date(Date.now() + Math.ceil(denial.retryAt - performance.now())),
  };
}

// Longer than the dispatch lease plus one peer refresh (20 s + 5 s).
// A peer disappearance wakes a parked worker even if no producer writes.
// Readiness can keep a standby quiet, never admit it: only the database
// decides whether the previous holder's lease has actually lapsed.
export function createRecoverableScanLease(db: Db, kind: "terminal_workspaces" | "ownership_report" | "attention_retention") {
  const ttlMs = 30_000;
  const lease = createInstanceScanLease(db, kind, ttlMs);
  let continueUntil = 0;
  function holderReady() {
    const boot = lease.deniedHolder();
    return boot && readRunControllerReadiness().peers.some(peer => peer.bootId === boot);
  }
  return {
    async admit(continuation = false, onHandoff?: () => void) {
      // A rotation is one pass, not a new transaction per page. Renew
      // long rotations, and never carry admission across a readiness loss.
      const start = performance.now();
      if (continuation && start < continueUntil) return true;
      continueUntil = 0;
      if (holderReady() || !await lease.tryAcquire(onHandoff)) return false;
      continueUntil = start + ttlMs;
      return true;
    },
    pageGuard: lease.pageGuard,
    retryAt: () => holderReady() ? null : lease.nextCheckAt()?.getTime() ?? null,
    subscribe(wake: () => void) {
      const stopScan = lease.subscribe(() => { continueUntil = 0; wake(); });
      const stopReadiness = subscribeRunControllerReadiness(() => {
        if (!readRunControllerReadiness().self) continueUntil = 0;
        if (lease.deniedHolder() && !holderReady()) wake();
      });
      return () => { stopReadiness(); stopScan(); };
    },
  };
}

export type RecoverableScanLease = ReturnType<typeof createRecoverableScanLease>;
