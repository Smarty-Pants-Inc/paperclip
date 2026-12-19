import { and, eq, inArray, ne } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { holdPiCustody } from "./pi-custody-debts.js";
import { hasStopOnlyCleanup, prepareUnconfirmedSourceSandboxStop, SANDBOX_ALLOCATION_HOLDER_STATUSES } from "./sandbox-stop-and-retain.js";

// Only the owner-checked permanent failure transaction can initiate containment. A reattachable executor that merely
// lost its monitor must not stop the runner. Reuse the workspace-preservation intent when it has already been written.
export async function containUnsupervisedPi(tx: Db, owner: { companyId: string; runId: string; leaseId: string; providerLeaseId: string },
  runnerClose: "settled" | "failed" | "unconfirmed") {
  const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, owner.companyId),
    eq(environmentLeases.id, owner.leaseId), eq(environmentLeases.heartbeatRunId, owner.runId),
    eq(environmentLeases.provider, "boat"), eq(environmentLeases.providerLeaseId, owner.providerLeaseId)))
    .for("update");
  if (!lease?.providerLeaseId) return null;
  await holdPiCustody(tx, lease, { runnerClose });
  const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, lease.id),
    eq(environmentLeases.provider, "boat"), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    inArray(environmentLeases.status, SANDBOX_ALLOCATION_HOLDER_STATUSES))).limit(1);
  if (other || lease.metadata?.pendingCleanupInFlight === true || lease.metadata?.remoteExecutionTermination) return null;
  return hasStopOnlyCleanup(lease) ? lease : await prepareUnconfirmedSourceSandboxStop(tx, lease);
}
