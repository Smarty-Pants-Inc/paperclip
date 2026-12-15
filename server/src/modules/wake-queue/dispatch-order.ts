import { agentWakeupRequests } from "@paperclipai/db";
import { asc, sql } from "drizzle-orm";

// This server-authored key moves dispatch slots, not receipt identities or
// chronology. Stop and reset boundaries continue to use the original times.
export const WAKE_DISPATCH_SLOT = "_paperclipDispatchSlot";
const savedSlot = sql`${agentWakeupRequests.payload}->(${WAKE_DISPATCH_SLOT}::text)`;
const slotAt = sql`${savedSlot}->>0`;
const slotId = sql`${savedSlot}->>1`;
const validSlot = sql`${agentWakeupRequests.idempotencyKey} like 'conversation-comment:%'
  and jsonb_typeof(${savedSlot}) = 'array'
  and (${slotAt}) ~ '^-?[0-9]{1,18}(\\.[0-9]{1,6})?$'
  and (${slotId}) ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'`;
const dispatchAt = sql`case when ${validSlot} then (${slotAt})::numeric
  else extract(epoch from ${agentWakeupRequests.requestedAt}) end`;
const dispatchId = sql`case when ${validSlot} then (${slotId})::uuid else ${agentWakeupRequests.id} end`;
const dispatchTuple = sql`(${dispatchAt}, ${dispatchId})`;

export const wakeDispatchOrder = [asc(dispatchAt), asc(dispatchId)] as const;

// Read and persist the slot as JSON text; JS Date would lose sub-millisecond precision.
export const wakeDispatchSlot = sql<string>`jsonb_build_array(${dispatchAt}, ${dispatchId})::text`;

export function wakeDispatchesBefore(receiptId: string, companyId: string) {
  return sql`${dispatchTuple} < (select ${dispatchAt}, ${dispatchId}
    from ${agentWakeupRequests} where ${agentWakeupRequests.id} = ${receiptId}
      and ${agentWakeupRequests.companyId} = ${companyId})`;
}

/**
 * Wakes ordered before an incoming receipt that has an id. A persisted receipt compares by its saved slot. One not
 * yet written (a linked chat message's action, for example) compares by the time and id it is written with: a lookup
 * of its row alone finds none, and the comparison against no row matches no earlier wake.
 */
export function wakeDispatchesBeforeIncomingReceipt(receipt: { id: string; requestedAt: Date }, companyId: string) {
  const saved = (value: typeof dispatchAt) => sql`(select ${value} from ${agentWakeupRequests}
    where ${agentWakeupRequests.id} = ${receipt.id} and ${agentWakeupRequests.companyId} = ${companyId})`;
  return sql`${dispatchTuple} < (
    coalesce(${saved(dispatchAt)}, extract(epoch from ${receipt.requestedAt.toISOString()}::timestamptz)),
    coalesce(${saved(dispatchId)}, ${receipt.id}::uuid))`;
}

export function wakeDispatchesBeforeNewReceipt(requestedAt: Date) {
  return sql`${dispatchAt} < extract(epoch from ${requestedAt.toISOString()}::timestamptz)`;
}

// A new payload may replace the data on an existing receipt, but cannot set its slot.
export function preserveWakeDispatchSlot(payload: Record<string, unknown> | null) {
  const clean = payload === null ? sql`null::jsonb` : sql`${JSON.stringify(payload)}::jsonb - ${WAKE_DISPATCH_SLOT}::text`;
  return sql<Record<string, unknown> | null>`case when ${validSlot} then jsonb_set(coalesce(${clean}, '{}'::jsonb), array[${WAKE_DISPATCH_SLOT}]::text[], ${savedSlot})
    else ${clean} end`;
}
