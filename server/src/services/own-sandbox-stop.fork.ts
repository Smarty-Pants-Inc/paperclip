import { and, desc, eq, inArray } from "drizzle-orm";
import { companies, environmentLeases, type Db } from "@paperclipai/db";
import { databaseWorkScopeKey, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { reusableSandboxAwaitsRun } from "./reusable-sandbox-kept-marker.js";
import { emergencyCloseDeadline, SANDBOX_ALLOCATION_HOLDER_STATUSES } from "./sandbox-stop-and-retain.js";

type Allocation = { companyId: string; provider: string | null; providerLeaseId: string | null };
type Fence = { companies: Set<string>; refreshing?: Promise<void>; uncertain?: boolean };
const fences = new WeakMap<object, Fence>();

// A file transfer may return to a live owner after the fallback stopped
// its sandbox. This also covers commands issued by the previous run's Runner.
// Only Emergency STOP and reconnect invalidate the fast path. Never poll,
// or add a DB round trip to commands of a company that isn't stopped.
export function emergencySandboxCommandGuard(db: Db) {
  const scope = databaseWorkScopeKey(db);
  let fence = fences.get(scope);
  if (!fence) {
    fence = { companies: new Set() };
    fences.set(scope, fence);
    if (scope !== db) listen(db, fence);
  }
  const state = fence;
  return (lease: Allocation) => {
    if (state.refreshing || state.uncertain || state.companies.has(lease.companyId)) {
      return checkCommand(db, state, lease);
    }
  };
}

function listen(db: Db, state: Fence) {
  subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeEmergencyClose, (event, hints) => {
    if (event !== "settled") return;
    // Read durable state, including on reconnect or reordered STOP/Resume
    // notifications. A failed refresh makes each dispatch check its own row.
    const changed = hints?.size && !state.refreshing && !state.uncertain ? [...hints] : null;
    const refresh: Promise<void> = db.select({ id: companies.id }).from(companies)
      .where(and(eq(companies.status, "paused"), eq(companies.pauseReason, "emergency_stop"),
        changed ? inArray(companies.id, changed) : undefined))
      .then(rows => {
        if (state.refreshing !== refresh) return;
        if (changed) for (const id of changed) state.companies.delete(id);
        else state.companies.clear();
        for (const row of rows) state.companies.add(row.id);
        state.uncertain = false;
      }, () => { state.uncertain = true; })
      .finally(() => { if (state.refreshing === refresh) state.refreshing = undefined; });
    state.refreshing = refresh;
  });
}

async function checkCommand(db: Db, state: Fence, lease: Allocation) {
  while (state.refreshing) await state.refreshing;
  if ((!state.uncertain && !state.companies.has(lease.companyId)) || !lease.provider || !lease.providerLeaseId) return;
  const [row] = await db.select({ id: environmentLeases.id, metadata: environmentLeases.metadata, status: environmentLeases.status })
    .from(environmentLeases).innerJoin(companies, eq(companies.id, environmentLeases.companyId)).where(and(
      eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId), eq(companies.status, "paused"),
      eq(companies.pauseReason, "emergency_stop"),
    )).orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(1);
  if (!row) return;
  const deadline = emergencyCloseDeadline(row);
  if (deadline !== null && (deadline <= Date.now() || row.status === "released" || row.metadata?.pendingCleanupInFlight === true)) {
    throw new Error("Company Emergency STOP closed this sandbox's command window.");
  }
}

/** Fork: a sandbox that the server has stopped itself refuses every command, and who asks it again and again learns nothing more.
 * Marks such a refusal with `sandboxStopConfirmed`. A sandbox that is just being woken refuses with the same words, so the refusal
 * alone says nothing. No lease may hold the sandbox, and its newest one needs the receipt of the stop, which a wake for file recovery
 * takes away first. (A Runner that stays warm goes on under the leases of later runs.) Nor is it the last word of a sandbox that holds
 * the only copy of a turn: the task's next run wakes it once more, and its session goes on there. The mark proves nothing about the
 * Runner's work, and nobody may start another Runner because of it. */
export async function markOwnSandboxStop(db: Db, lease: Allocation, error: unknown): Promise<void> {
  if (!lease.provider || !lease.providerLeaseId || !(error instanceof Error) || sandboxProviderFailureLabel(error).label !== "sandbox_not_running") return;
  try {
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId))).orderBy(desc(environmentLeases.acquiredAt));
    if (!leases[0] || !hasRemoteTerminationReceipt(leases[0]) || reusableSandboxAwaitsRun(leases[0])
      || leases.some(row => (SANDBOX_ALLOCATION_HOLDER_STATUSES as readonly string[]).includes(row.status))) return;
    Object.assign(error, { sandboxStopConfirmed: true });
  } catch { /* Without an answer from the database the refusal stays what it was. */ }
}
