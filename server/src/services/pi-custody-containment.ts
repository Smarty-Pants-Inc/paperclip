import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, piCustodyDebts, type Db } from "@paperclipai/db";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { holdPiCustody } from "./pi-custody-debts.js";
import { hasStopOnlyCleanup, prepareUnconfirmedSourceSandboxStop, SANDBOX_ALLOCATION_HOLDER_STATUSES } from "./sandbox-stop-and-retain.js";

// Only the owner-checked permanent failure transaction can initiate containment. A reattachable executor that merely
// lost its monitor must not stop the runner. Reuse the workspace-preservation intent when it has already been written.
export async function containUnsupervisedPi(tx: Db, owner: { companyId: string; runId: string; leaseId: string; providerLeaseId: string }, graceMs: number) {
  const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, owner.companyId),
    eq(environmentLeases.id, owner.leaseId), eq(environmentLeases.heartbeatRunId, owner.runId),
    eq(environmentLeases.provider, "boat"), eq(environmentLeases.providerLeaseId, owner.providerLeaseId)))
    .for("update");
  if (!lease?.providerLeaseId) return null;
  await holdPiCustody(tx, lease, { supervisionUnconfirmed: true });
  const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, lease.id),
    eq(environmentLeases.provider, "boat"), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    inArray(environmentLeases.status, SANDBOX_ALLOCATION_HOLDER_STATUSES))).limit(1);
  if (other || lease.metadata?.pendingCleanupInFlight === true || lease.metadata?.remoteExecutionTermination) return null;
  const stop = hasStopOnlyCleanup(lease) ? lease : await prepareUnconfirmedSourceSandboxStop(tx, lease);
  if (!stop) return null;
  // If this controller dies during cancellation, dispatch at the existing cleanup deadline. Only the drain has a
  // deadline; the hold does not. A normal return below makes the intent immediately due in the same wake.
  const [debt] = await tx.update(piCustodyDebts).set({ dueAt: new Date(Date.now() + graceMs),
    evidence: sql`${piCustodyDebts.evidence} || '{"draining":true}'::jsonb` }).where(and(
    eq(piCustodyDebts.companyId, owner.companyId), eq(piCustodyDebts.leaseId, owner.leaseId), eq(piCustodyDebts.status, "open")))
    .returning({ epoch: piCustodyDebts.epoch });
  if (!debt) return null;
  return async (db: Db) => db.transaction(async transaction => {
    const [done] = await transaction.update(piCustodyDebts).set({ dueAt: new Date(), updatedAt: new Date(),
      evidence: sql`${piCustodyDebts.evidence} - 'draining'` }).where(and(eq(piCustodyDebts.epoch, debt.epoch),
      eq(piCustodyDebts.status, "open"), sql`${piCustodyDebts.evidence} ? 'draining'`)).returning({ epoch: piCustodyDebts.epoch });
    if (done) await notifyEnvironmentCleanup(transaction, owner);
  });
}
