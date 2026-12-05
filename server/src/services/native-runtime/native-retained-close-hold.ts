import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import type { SessionCloseHoldTransition } from "../../vendor/paperclip-runner/index.js";
import { RETAINED_CLOSE_HOLD_MS, nativeSessionCleanupBlock } from "../../vendor/paperclip-runner/index.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { proveControllerInstance } from "../controller-instance-lease.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { LEASE_RELEASE_DEFERRAL_KEY, readLeaseReleaseDeferral } from "../environment-lease-release-deferral.js";

const KEY = "nativeRetainedCloseHold";
type Binding = { companyId: string; issueId: string; runId: string; sessionId: string };
type Hold = Binding & { leaseId: string; ownerBootId: string; phase: "closing" | "held" | "settled" | "quarantined";
  startedAt: string; deadlineAtMs?: number };

function readHold(value: unknown): Hold | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const hold = value as Hold;
  return [hold.companyId, hold.issueId, hold.runId, hold.sessionId, hold.leaseId, hold.ownerBootId, hold.startedAt]
    .every(value => typeof value === "string" && value.length > 0)
    && ["closing", "held", "settled", "quarantined"].includes(hold.phase) ? hold : null;
}

/** Called inside result acceptance, before a terminal status can release a lease. */
export async function recordSuccessfulCloseHold(tx: Db, binding: Binding): Promise<void> {
  const leases = await tx.select({ id: environmentLeases.id, metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, binding.companyId), eq(environmentLeases.heartbeatRunId, binding.runId),
      eq(environmentLeases.status, "active"))).for("update");
  for (const lease of leases) {
    if (lease.metadata && Object.hasOwn(lease.metadata, KEY)) {
      const previous = readHold(lease.metadata[KEY]);
      // Same acceptance never renews a deadline.
      if (previous && previous.leaseId === lease.id
        && Object.entries(binding).every(([key, value]) => previous[key as keyof Binding] === value)) continue;
      // Only another binding's hold that is still open ON THIS LEASE conflicts.
      // A hold that is over (settled, quarantined, expired, its owner gone) or
      // that was copied here from the box's earlier lease is replaced: it has
      // nothing left to protect, and the next start's own check still applies.
      if (await openRetainedCloseHold(tx, lease.id, lease.metadata[KEY]) !== null) throw new Error("native_retained_close_hold_conflict");
    }
    const hold: Hold = { ...binding, leaseId: lease.id, ownerBootId: currentControllerBootId(), phase: "closing",
      startedAt: new Date().toISOString() };
    await tx.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb)
      || ${JSON.stringify({ [KEY]: hold })}::jsonb` }).where(eq(environmentLeases.id, lease.id));
  }
}

/** Only the same boot and exact run/session can finish its recorded obligation. */
export async function transitionSuccessfulCloseHold(db: Db, binding: Binding, transition: SessionCloseHoldTransition): Promise<void> {
  await db.transaction(async tx => {
    const leases = await tx.select({ id: environmentLeases.id, metadata: environmentLeases.metadata }).from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, binding.companyId), eq(environmentLeases.heartbeatRunId, binding.runId),
        sql`${environmentLeases.metadata} ? ${KEY}`)).for("update");
    for (const lease of leases) {
      const previous = readHold(lease.metadata?.[KEY]);
      if (!previous || previous.leaseId !== lease.id || previous.ownerBootId !== currentControllerBootId()
        || Object.entries(binding).some(([key, value]) => previous[key as keyof Binding] !== value)) {
        throw new Error("native_retained_close_hold_owner_lost");
      }
      if (previous.phase === "settled") {
        if (transition.phase === "settled") continue;
        throw new Error("native_retained_close_hold_already_settled");
      }
      const deadlineAtMs = previous.deadlineAtMs ?? transition.deadlineAtMs;
      if (transition.phase === "held" && (!Number.isSafeInteger(deadlineAtMs)
        || deadlineAtMs! <= Date.now() || deadlineAtMs! > Date.now() + RETAINED_CLOSE_HOLD_MS)) {
        throw new Error("native_retained_close_hold_invalid_deadline");
      }
      if (transition.phase !== "quarantined" && (previous.phase === "quarantined"
        || (deadlineAtMs !== undefined && Date.now() >= deadlineAtMs))) {
        throw new Error("native_retained_close_hold_expired");
      }
      const hold: Hold = { ...previous, phase: transition.phase, ...(deadlineAtMs === undefined ? {} : { deadlineAtMs }) };
      // The run's own release was skipped while this hold was open and waits on
      // its retry backoff. A hold that just ended (settled or quarantined) makes
      // that same recorded release due now, so the box is put away by the
      // ordinary road at once instead of at the next backoff step.
      const deferral = transition.phase === "held" ? null : readLeaseReleaseDeferral(lease.metadata);
      const releaseNow = deferral ? { [LEASE_RELEASE_DEFERRAL_KEY]: { ...deferral, retryAt: new Date().toISOString() } } : {};
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases,
        JSON.stringify({ companyId: binding.companyId, runId: binding.runId, leaseId: lease.id }));
      await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata}
        || ${JSON.stringify({ [KEY]: hold, ...releaseNow })}::jsonb` }).where(eq(environmentLeases.id, lease.id));
    }
  });
}

/**
 * A hold counts only while its own owner can still finish it: phase `closing`
 * or `held`, on this very lease, before its deadline, and owned either by this
 * boot with its in-process close owner still working or by another boot that is
 * alive. Anything else (settled, quarantined, past the deadline, copied from an
 * earlier lease of the box, malformed, or left by a boot that is gone) is OVER.
 * An over hold neither keeps the lease nor answers for admission: release and
 * the next start then go on exactly as before this hold existed, and the next
 * start's own check of the runner's saved state (runner_not_settled) decides.
 * A hold is a bounded wait. It is never a verdict and never a latch.
 */
async function openRetainedCloseHold(db: Db, leaseId: string, value: unknown): Promise<Hold | null> {
  const hold = readHold(value);
  if (!hold || hold.leaseId !== leaseId || (hold.phase !== "closing" && hold.phase !== "held")) return null;
  if (hold.deadlineAtMs !== undefined && Date.now() >= hold.deadlineAtMs) return null;
  if (hold.ownerBootId === currentControllerBootId()) {
    return nativeSessionCleanupBlock({ companyId: hold.companyId, issueId: hold.issueId }) === "pending" ? hold : null;
  }
  const owner = await proveControllerInstance(db, hold.ownerBootId, new Date(hold.startedAt), { readOnly: true });
  return owner === "live" || owner === "grace" ? hold : null;
}

/** Re-read at the common release entry: a previously loaded row can be stale. */
export async function retainedCloseHoldsLease(db: Db, input: { companyId: string; leaseId: string }): Promise<boolean> {
  const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, input.leaseId))).limit(1);
  if (!lease?.metadata || !Object.hasOwn(lease.metadata, KEY)) return false;
  return await openRetainedCloseHold(db, input.leaseId, lease.metadata[KEY]) !== null;
}

/** While a hold is open the next wake waits. Once it is over this answers nothing. */
export async function retainedCloseAdmissionBlock(db: Db, input: { companyId: string; issueId: string }): Promise<"pending" | null> {
  const leases = await db.select({ id: environmentLeases.id, metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, input.companyId),
      inArray(environmentLeases.status, ["active", "pending_cleanup"]),
      sql`${environmentLeases.metadata}->${KEY}->>'issueId' = ${input.issueId}`));
  for (const lease of leases) {
    if (await openRetainedCloseHold(db, lease.id, lease.metadata?.[KEY]) !== null) return "pending";
  }
  return null;
}
