// Fork: a server asks a sandbox whether its Runner lives, for as long as the Runner has no connection. Every such question is a command,
// and a command wakes a sandbox that sleeps, or undoes a stop that has just begun. So before it asks, it looks here whether this
// deployment is putting the sandbox to sleep. Only the database is read: any server can have ordered the stop.
import { and, desc, eq } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { runSandboxUseEnded } from "../run-sandbox-use.fork.js";
import { hasStopOnlyCleanup } from "../sandbox-stop-and-retain.js";

/** More leases than one sandbox can have in use. The newest say how it stands. */
const NEWEST = 20;

/**
 * "stopping": every run in this sandbox is over, and a server is stopping it right now, to keep it. "stopped": the provider has confirmed
 * that stop, and nobody has woken it since. "in_use": all else. A run has the sandbox, also one whose connection broke in the middle of
 * its work; or a warm session waits in it for its next message; or the last stop failed and the next one hasn't begun; or it is being
 * removed, which no question can undo. So has a run that was stopped or lost here: it asks a sandbox nothing any more once somebody stops
 * it, takes its Runner for gone and ends (run-sandbox-use.fork.ts). The stop can be waiting for just that.
 */
export async function sandboxRest(db: Pick<Db, "select">, box: { companyId: string; environmentId: string; providerLeaseId: string }): Promise<"in_use" | "stopping" | "stopped"> {
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.environmentId, box.environmentId),
    eq(environmentLeases.providerLeaseId, box.providerLeaseId))).orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(NEWEST);
  if (leases.some(lease => runSandboxUseEnded(lease) || ["active", "retained"].includes(lease.status))) return "in_use";
  const pending = leases.filter(lease => lease.status === "pending_cleanup");
  if (pending.length) return pending.some(({ metadata }) => hasStopOnlyCleanup({ metadata }) && metadata?.pendingCleanupInFlight === true
    && Number(metadata.pendingCleanupLeaseExpiresAtMs) > Date.now()) ? "stopping" : "in_use";
  return leases[0] && hasRemoteTerminationReceipt(leases[0]) ? "stopped" : "in_use";
}
