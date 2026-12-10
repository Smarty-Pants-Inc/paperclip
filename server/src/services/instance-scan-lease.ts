import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, type Db } from "@paperclipai/db";
import { controllerInstanceEffectiveExpirySql, holdOwnControllerInstanceForClaim } from "./controller-instance-lease.js";
import { currentControllerBootId } from "./controller-process-identity.js";

/** Split-process startup only, outside the migration sequence like process_work_claims. */
export async function provisionInstanceScanLease(db: Pick<Db, "transaction">): Promise<void> {
  await db.transaction(async (tx) => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:instance_scan_lease', 0))`);
    await tx.execute(sql`create table if not exists instance_scan_lease (
      singleton boolean primary key check (singleton),
      holder_boot_id text
    )`);
    await tx.execute(sql`insert into instance_scan_lease (singleton) values (true) on conflict do nothing`);
  }, { isolationLevel: "read committed" });
}

type Denial = { retryAt: number | null };

/** Admission to start a shared scan, not authority over a pass already in progress. */
export function createInstanceScanLease(db: Db) {
  const bootId = currentControllerBootId();
  let denial: Denial | null = { retryAt: null };
  let pending: Promise<Denial | null> | null = null;

  function checkAdmission(): Promise<Denial | null> {
    return db.transaction(async (tx) => {
      if (!await holdOwnControllerInstanceForClaim(tx)) return { retryAt: null };
      const [lease] = await tx.execute<{ holder_boot_id: string | null }>(sql`
        select holder_boot_id from instance_scan_lease where singleton for update`);
      if (!lease) throw new Error("Instance scan lease row is missing");
      if (lease.holder_boot_id === bootId) return null;

      if (lease.holder_boot_id !== null) {
        // Read a fresh snapshot after the singleton lock. Do not lock the rival's controller row:
        // it may hold that row while waiting for this singleton. Round up only the retry delay,
        // not the timestamps, and use the DB clock for both liveness and time remaining.
        const [holder] = await tx.select({
          remainingMs: sql<number>`ceil(extract(epoch from (${controllerInstanceEffectiveExpirySql()} - clock_timestamp())) * 1000)::double precision`,
        }).from(controllerInstances).where(and(
          eq(controllerInstances.bootId, lease.holder_boot_id),
          isNull(controllerInstances.stoppedAt),
          isNull(controllerInstances.fencedAt),
          isNull(controllerInstances.fencedByEpoch),
        ));
        if (holder && holder.remainingMs > 0) return { retryAt: performance.now() + holder.remainingMs };
      }

      await tx.execute(sql`update instance_scan_lease set holder_boot_id = ${bootId} where singleton`);
      return null;
    }, { isolationLevel: "read committed" });
  }

  return {
    async tryAcquire(): Promise<boolean> {
      // Serialize the two local workers' checks so they share a denial, never a grant.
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
