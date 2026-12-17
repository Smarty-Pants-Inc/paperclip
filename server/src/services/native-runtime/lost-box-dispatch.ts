import { and, eq, inArray } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { lockNativeRunnerCheckpointOwner, type NativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { lostBoxOwnerAdmitted } from "./lost-box-owner.js";

/**
 * Hold the successor's claim through the one Runner spawn that settles a product-stopped box's owner (the exited-idle dispatch fence, for a result-less owner): the successor's
 * owner row is locked and must still be its own unexpired, result-less observation; the owner's ended lease row carries the custody stamp and the cwd; the successor's lease is
 * active on the same box and cwd; the owner predicate still admits it; the box still reads exactly the cut the original holds (the caller's recheck); and the attempt's one
 * dispatch is consumed before the spawn, inside the same transaction (a compare-and-set of the shared claim on the owner's lease row, so a second settler anywhere finds it spent). Anything else refuses with the idle fence's own error.
 */
export async function dispatchLostBoxSettle<T>(input: {
  db: Db; owner: NativeRunnerCheckpointOwner; ownerRunId: string; ownerLeaseId: string; leaseId: string; environmentId: string; remoteCwd: string; providerLeaseId: string;
  recheck: () => Promise<boolean>; consumeDispatch: (tx: Db) => Promise<void>; signal: AbortSignal;
}, dispatch: () => Promise<T>): Promise<T> {
  const { owner } = input;
  const changed = () => new Error("runner_harness_state_mismatch: exited_idle_predecessor_changed");
  return input.db.transaction(async tx => {
    const checkOwner = async () => {
      const row = await lockNativeRunnerCheckpointOwner(tx, owner);
      if (row.phase !== "observed" || !owner.leaseOwner || row.leaseOwner !== owner.leaseOwner || row.resultId || !row.leaseExpiresAt || row.leaseExpiresAt <= new Date(row.now)) throw changed();
    };
    await checkOwner();
    const leases = await tx.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.issueId, owner.issueId), eq(environmentLeases.environmentId, input.environmentId),
      eq(environmentLeases.providerLeaseId, input.providerLeaseId), inArray(environmentLeases.id, [input.ownerLeaseId, input.leaseId]))).orderBy(environmentLeases.id).for("share");
    const ended = leases.find(row => row.id === input.ownerLeaseId), current = leases.find(row => row.id === input.leaseId);
    if (!ended || ended.heartbeatRunId !== input.ownerRunId || !ended.releasedAt || !["released", "expired"].includes(ended.status) || ended.cleanupStatus === "failed"
      || ended.metadata?.pendingCleanupInFlight === true || ended.metadata?.remoteCwd !== input.remoteCwd || !ended.metadata?.lostBoxCustody
      || !current || current.status !== "active" || current.heartbeatRunId !== owner.runId || current.metadata?.remoteCwd !== input.remoteCwd) throw changed();
    if (!await lostBoxOwnerAdmitted(tx as unknown as Db, { companyId: owner.companyId, issueId: owner.issueId, priorRunId: input.ownerRunId, keptRunId: owner.runId })) throw changed();
    if (!await input.recheck()) throw changed();
    await checkOwner();
    input.signal.throwIfAborted();
    await input.consumeDispatch(tx as unknown as Db);
    return dispatch();
  });
}
