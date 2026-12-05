import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import type { SessionCloseHoldTransition } from "../../vendor/paperclip-runner/index.js";
import { RETAINED_CLOSE_HOLD_MS } from "../../vendor/paperclip-runner/index.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { proveControllerInstance } from "../controller-instance-lease.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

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
      // Same acceptance never renews a deadline. A later turn may reuse the
      // box only after the previous turn's obligation was settled.
      if (previous && Object.entries(binding).every(([key, value]) => previous[key as keyof Binding] === value)) continue;
      if (!previous || previous.phase !== "settled") throw new Error("native_retained_close_hold_conflict");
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
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases,
        JSON.stringify({ companyId: binding.companyId, runId: binding.runId, leaseId: lease.id }));
      await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata}
        || ${JSON.stringify({ [KEY]: hold })}::jsonb` }).where(eq(environmentLeases.id, lease.id));
    }
  });
}

/** Re-read at the common release entry: a previously loaded row can be stale. */
export async function retainedCloseHoldsLease(db: Db, input: { companyId: string; leaseId: string }): Promise<boolean> {
  const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, input.leaseId))).limit(1);
  if (!lease?.metadata || !Object.hasOwn(lease.metadata, KEY)) return false;
  const hold = readHold(lease.metadata[KEY]);
  // Timeout, owner loss, restart, and malformed obligations never earn reuse.
  return hold === null || hold.phase !== "settled";
}

/** A live owner can wait; quarantine/expiry refuses admission, never earns reuse. */
export async function retainedCloseAdmissionBlock(db: Db, input: { companyId: string; issueId: string },
  localBlock: "pending" | "operator_required" | null): Promise<"pending" | "operator_required" | "retained_close_refused" | null> {
  const leases = await db.select({ id: environmentLeases.id, metadata: environmentLeases.metadata }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, input.companyId),
      inArray(environmentLeases.status, ["active", "pending_cleanup"]),
      sql`${environmentLeases.metadata}->${KEY}->>'issueId' = ${input.issueId}`));
  let pending = false;
  for (const lease of leases) {
    const hold = readHold(lease.metadata?.[KEY]);
    if (hold?.phase === "settled") continue;
    if (!hold || hold.leaseId !== lease.id) return "operator_required";
    if (hold.phase === "quarantined"
      || (hold.deadlineAtMs !== undefined && Date.now() >= hold.deadlineAtMs)) return "retained_close_refused";
    if (hold.ownerBootId === currentControllerBootId()) {
      if (localBlock !== "pending") return "operator_required";
    } else {
      const owner = await proveControllerInstance(db, hold.ownerBootId, new Date(hold.startedAt), { readOnly: true });
      if (owner !== "live" && owner !== "grace") return "operator_required";
    }
    pending = true;
  }
  return pending ? "pending" : null;
}
