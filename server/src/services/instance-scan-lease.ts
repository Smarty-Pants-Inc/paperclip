import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, type Db } from "@paperclipai/db";
import { controllerInstanceDispatchExpirySql, holdOwnControllerInstanceForClaim } from "./controller-instance-lease.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

/** The instance-wide scans that run on one controller at a time, each with its own lease row. */
export const INSTANCE_SCAN_KINDS = ["accounting", "environment_cleanup"] as const;
export type InstanceScanKind = (typeof INSTANCE_SCAN_KINDS)[number];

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
    for (const kind of INSTANCE_SCAN_KINDS) {
      await tx.execute(sql`insert into instance_scan_leases (kind) values (${kind}) on conflict do nothing`);
    }
  }, { isolationLevel: "read committed" });
}

type Denial = { retryAt: number | null };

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
  const ttl = sql`${`${ttlMs} milliseconds`}::interval`;
  let denial: Denial | null = { retryAt: null };
  let pending: Promise<Denial | null> | null = null;

  async function checkAdmission(): Promise<Denial | null> {
    try {
      return await db.transaction(async (tx) => {
        if (!await holdOwnControllerInstanceForClaim(tx)) return { retryAt: null };
        await tx.execute(sql.raw(`set local lock_timeout = '${ADMISSION_LOCK_TIMEOUT_MS}ms'`));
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
          if (holder?.remainingMs != null && holder.remainingMs > 0) return { retryAt: performance.now() + holder.remainingMs };
        }

        await tx.execute(sql`update instance_scan_leases set holder_boot_id = ${bootId},
          expires_at = clock_timestamp() + ${ttl} where kind = ${kind}`);
        return null;
      }, { isolationLevel: "read committed" });
    } catch (error) {
      if (postgresErrorCode(error) === "55P03") return { retryAt: performance.now() + ADMISSION_LOCK_RETRY_MS };
      throw error;
    }
  }

  return {
    async tryAcquire(): Promise<boolean> {
      // Serialize this scan's checks so overlapping passes share a denial, never a grant.
      while (pending) await pending.catch(() => {});
      if (denial?.retryAt != null && performance.now() < denial.retryAt) return false;
      pending = checkAdmission();
      try {
        denial = await pending;
        return denial === null;
      } catch (error) {
        denial = { retryAt: null };
        throw error;
      } finally {
        pending = null;
      }
    },
    // Use a monotonic countdown for admission; translate to local wall time only for the scheduler.
    nextCheckAt: (): Date | null => denial?.retryAt == null ? null
      : new Date(Date.now() + Math.ceil(denial.retryAt - performance.now())),
  };
}
