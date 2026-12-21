import { agentWakeupRequests } from "@paperclipai/db";
import { asc, sql } from "drizzle-orm";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../../lib/queued-comment-context.js";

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

/** SQL predicate: the deferred wake carries a person's plain task comment. */
export const personCommentWakeSql = sql<boolean>`coalesce((
  ${agentWakeupRequests.requestedByActorType} = 'user'
  and nullif(btrim(${agentWakeupRequests.requestedByActorId}), '') is not null
  and coalesce(${agentWakeupRequests.payload} ->> 'mutation', '') <> 'interaction'
  and nullif(btrim(${agentWakeupRequests.payload} ->> 'interactionId'), '') is null
  and nullif(btrim(${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text ->> 'interactionId'), '') is null
  and (
    (coalesce(jsonb_typeof(${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text -> 'wakeCommentIds') = 'array', false)
      and coalesce(jsonb_array_length(${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text -> 'wakeCommentIds'), 0) > 0)
    or (coalesce(jsonb_typeof(${agentWakeupRequests.payload} -> 'wakeCommentIds') = 'array', false)
      and coalesce(jsonb_array_length(${agentWakeupRequests.payload} -> 'wakeCommentIds'), 0) > 0)
    or nullif(btrim(coalesce(
      ${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text ->> 'wakeCommentId',
      ${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text ->> 'commentId',
      ${agentWakeupRequests.payload} ->> 'wakeCommentId',
      ${agentWakeupRequests.payload} ->> 'commentId'
    )), '') is not null
  )
), false)`;

const systemWakeSql = sql<boolean>`coalesce(${agentWakeupRequests.requestedByActorType} = 'system', false)`;

/**
 * Release-drain order: a person's plain comment wake dispatches before an
 * unstarted system follow-up. Once a person-comment run that already waited
 * out a system follow-up finishes, that older system wake goes first so
 * continuous comments cannot starve it. Within each group the dispatch slot
 * and arrival order stay unchanged.
 */
export function wakeReleaseDispatchOrder(finishingPersonRunStartedAt?: Date | null) {
  const bypassedSystem = finishingPersonRunStartedAt
    ? sql<boolean>`(${systemWakeSql} and ${agentWakeupRequests.requestedAt} < ${finishingPersonRunStartedAt.toISOString()}::timestamptz)`
    : sql<boolean>`false`;
  const tier = sql<number>`case
    when ${bypassedSystem} then 0
    when ${systemWakeSql} then 2
    else 1
  end`;
  return [asc(tier), asc(dispatchAt), asc(dispatchId)] as const;
}

// Read and persist the slot as JSON text; JS Date would lose sub-millisecond precision.
export const wakeDispatchSlot = sql<string>`jsonb_build_array(${dispatchAt}, ${dispatchId})::text`;

export function wakeDispatchesBefore(receiptId: string, companyId: string) {
  return sql`${dispatchTuple} < (select ${dispatchAt}, ${dispatchId}
    from ${agentWakeupRequests} where ${agentWakeupRequests.id} = ${receiptId}
      and ${agentWakeupRequests.companyId} = ${companyId})`;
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
