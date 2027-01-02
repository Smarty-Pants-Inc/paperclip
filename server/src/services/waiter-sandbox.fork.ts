import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { LEASE_RELEASE_DEFERRAL_KEY, LEASE_RELEASE_DUE_NOW } from "./environment-lease-release-deferral.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { WARM_CLOSE_HOLD_MS, WARM_CLOSE_OWED_KEY } from "./warm-close-owed.js";

type Lease = Pick<typeof environmentLeases.$inferSelect, "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId">;

/**
 * Fork: a run that waits for the server holding its conversation never had it. Both runs' leases name the same sandbox, and that server
 * is still at work there until it has closed its session and saved it. Null for any other run. `stillUsedBy` names that server until its
 * own record says that the session is closed, or it is gone, or it was asked (`since`) longer ago than a close may hold a sandbox: a run
 * that ends at the bound of its wait leaves nothing to wait for. What this process holds itself it knows without asking.
 */
export async function sandboxOfWaitingRun(db: Db, lease: Lease): Promise<{ stillUsedBy: string | null; since: string } | null> {
  if (!lease.heartbeatRunId || !lease.providerLeaseId) return null;
  const [waiter] = await db.select({ ownerRunId: sql<string | null>`${nativeRunFinalizations.failureDetail}#>>'{waitingForOwner,runId}'`,
    since: sql<string | null>`${nativeRunFinalizations.failureDetail}#>>'{waitingForOwner,since}'` }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, lease.companyId), eq(nativeRunFinalizations.runId, lease.heartbeatRunId)));
  if (!waiter?.ownerRunId || !waiter.since) return null;
  const { ownerRunId, since } = waiter;
  if (!(Date.parse(since) + WARM_CLOSE_HOLD_MS > Date.now())) return { stillUsedBy: null, since };
  const [holder] = await db.select({ owner: nativeRunFinalizations, finishedAt: heartbeatRuns.finishedAt,
    profile: sql<unknown>`jsonb_build_object('nativeExecutionInput', jsonb_build_object('session', jsonb_build_object('lifecyclePolicy',
      ${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,session,lifecyclePolicy}')))` })
    .from(nativeRunFinalizations).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(eq(nativeRunFinalizations.companyId, lease.companyId), sql`${nativeRunFinalizations.runId}::text = ${ownerRunId}`,
      sql`exists (select 1 from environment_leases held where held.company_id = ${lease.companyId} and held.heartbeat_run_id = ${nativeRunFinalizations.runId}
        and held.provider = ${lease.provider} and held.provider_lease_id = ${lease.providerLeaseId})`));
  if (!holder) return { stillUsedBy: null, since };
  const { liveWarmSessionOwnerRetryAt, persistedWarmLifecyclePolicy } = await import("./native-runtime/native-restart-recovery.js");
  const alive = await liveWarmSessionOwnerRetryAt({ owner: holder.owner, finishedAt: holder.finishedAt,
    idleTimeoutMs: persistedWarmLifecyclePolicy(holder.profile)?.idleTimeoutMs ?? null });
  return { stillUsedBy: alive ? holder.owner.controllerBootId : null, since };
}

/** Fork: this server has closed its session. A sandbox that only waited for that is given back now. */
export async function giveBackWaitersSandbox(db: Db, input: { companyId: string; runId: string; controllerBootId: string }): Promise<void> {
  const waiting = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.status, "active"), sql`${environmentLeases.metadata}#>>${`{${WARM_CLOSE_OWED_KEY},borrowedCloseBootId}`}::text[] = ${input.controllerBootId}`,
    sql`exists (select 1 from environment_leases held where held.company_id = ${input.companyId} and held.heartbeat_run_id = ${input.runId}
      and held.provider = ${environmentLeases.provider} and held.provider_lease_id = ${environmentLeases.providerLeaseId})`));
  if (waiting.length) await db.transaction(async tx => {
    // Our own first look at that sandbox set the next one 30 seconds later.
    await tx.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${LEASE_RELEASE_DEFERRAL_KEY},retryAt}`}::text[], to_jsonb(${LEASE_RELEASE_DUE_NOW}::text))` })
      .where(and(eq(environmentLeases.status, "active"), inArray(environmentLeases.id, waiting.map(lease => lease.id))));
    // The worker reads the same hint only once in 30 seconds. This one names the close, so it is a new one.
    for (const lease of waiting) await notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases,
      JSON.stringify({ companyId: input.companyId, leaseId: lease.id, closedSessionOf: input.runId }));
  });
}
