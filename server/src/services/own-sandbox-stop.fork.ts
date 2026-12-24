import { and, desc, eq } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { reusableSandboxAwaitsRun } from "./reusable-sandbox-kept-marker.js";
import { SANDBOX_ALLOCATION_HOLDER_STATUSES } from "./sandbox-stop-and-retain.js";

/** Fork: a sandbox that the server has stopped itself refuses every command, and who asks it again and again learns nothing more.
 * Marks such a refusal with `sandboxStopConfirmed`. A sandbox that is just being woken refuses with the same words, so the refusal
 * alone says nothing. No lease may hold the sandbox, and its newest one needs the receipt of the stop, which a wake for file recovery
 * takes away first. (A Runner that stays warm goes on under the leases of later runs.) Nor is it the last word of a sandbox that holds
 * the only copy of a turn: the task's next run wakes it once more, and its session goes on there. The mark proves nothing about the
 * Runner's work, and nobody may start another Runner because of it. */
export async function markOwnSandboxStop(db: Db, lease: { companyId: string; provider: string | null; providerLeaseId: string | null }, error: unknown): Promise<void> {
  if (!lease.provider || !lease.providerLeaseId || !(error instanceof Error) || sandboxProviderFailureLabel(error).label !== "sandbox_not_running") return;
  try {
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId))).orderBy(desc(environmentLeases.acquiredAt));
    if (!leases[0] || !hasRemoteTerminationReceipt(leases[0]) || reusableSandboxAwaitsRun(leases[0])
      || leases.some(row => (SANDBOX_ALLOCATION_HOLDER_STATUSES as readonly string[]).includes(row.status))) return;
    Object.assign(error, { sandboxStopConfirmed: true });
  } catch { /* Without an answer from the database the refusal stays what it was. */ }
}
