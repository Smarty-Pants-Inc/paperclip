import { agentWakeupRequests } from "@paperclipai/db";
import { asc, sql } from "drizzle-orm";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../../lib/queued-comment-context.js";
import { parseObject, readNonEmptyString } from "./domain/values.js";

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

// Fork: person-comment wakes dispatch ahead of deferred system follow-ups.
/** Payload marker on a deferred system follow-up receipt once a person-priority wake passed it. */
export const PASSED_BY_PERSON_WAKE_KEY = "_paperclipPassedByPersonWake";
const wakeContext = sql`${agentWakeupRequests.payload} -> ${DEFERRED_WAKE_CONTEXT_KEY}::text`;
const SYSTEM_FOLLOW_UP_WAKE_REASONS = ["chat_task_completed", "issue_monitor_due"] as const;

/**
 * SQL predicate: the deferred wake is an unstarted system follow-up (a chat
 * completion report or a monitor check). A child completion report is not in
 * this class: a person's comment joins its deferred wake instead, so the
 * report is delivered with the comment.
 */
export function isSystemFollowUpWake(input: {
  requestedByActorType?: string | null;
  reason?: string | null;
  payload?: unknown;
}): boolean {
  if (input.requestedByActorType !== "system") return false;
  const payload = parseObject(input.payload);
  const context = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  const reasons = [
    readNonEmptyString(context.wakeReason),
    readNonEmptyString(payload.wakeReason),
    readNonEmptyString(input.reason),
  ].filter((reason): reason is string => reason !== null);
  const listed = Array.isArray(context.wakeReasons) ? context.wakeReasons : [];
  const wakeReasons = [...reasons, ...listed.flatMap((value) => readNonEmptyString(value) ?? [])];
  return wakeReasons.some((reason) => (SYSTEM_FOLLOW_UP_WAKE_REASONS as readonly string[]).includes(reason))
    || readNonEmptyString(context.source) === "issue.monitor"
    || readNonEmptyString(payload.source) === "issue.monitor";
}

export const systemFollowUpWakeSql = sql<boolean>`coalesce((
  ${agentWakeupRequests.requestedByActorType} = 'system'
  and (
    coalesce(
      ${wakeContext} ->> 'wakeReason',
      ${agentWakeupRequests.payload} ->> 'wakeReason',
      ${agentWakeupRequests.reason}
    ) in ('chat_task_completed', 'issue_monitor_due')
    or coalesce(${wakeContext} -> 'wakeReasons', '[]'::jsonb) @> '["chat_task_completed"]'::jsonb
    or coalesce(${wakeContext} -> 'wakeReasons', '[]'::jsonb) @> '["issue_monitor_due"]'::jsonb
    or coalesce(${wakeContext} ->> 'source', ${agentWakeupRequests.payload} ->> 'source') = 'issue.monitor'
  )
), false)`;

/** SQL predicate: the deferred wake carries a person's plain task comment. */
export const personCommentWakeSql = sql<boolean>`coalesce((
  ${agentWakeupRequests.requestedByActorType} = 'user'
  and nullif(btrim(${agentWakeupRequests.requestedByActorId}), '') is not null
  and coalesce(${agentWakeupRequests.payload} ->> 'mutation', '') <> 'interaction'
  and nullif(btrim(${agentWakeupRequests.payload} ->> 'interactionId'), '') is null
  and nullif(btrim(${wakeContext} ->> 'interactionId'), '') is null
  and (
    (coalesce(jsonb_typeof(${wakeContext} -> 'wakeCommentIds') = 'array', false)
      and coalesce(jsonb_array_length(${wakeContext} -> 'wakeCommentIds'), 0) > 0)
    or (coalesce(jsonb_typeof(${agentWakeupRequests.payload} -> 'wakeCommentIds') = 'array', false)
      and coalesce(jsonb_array_length(${agentWakeupRequests.payload} -> 'wakeCommentIds'), 0) > 0)
    or nullif(btrim(coalesce(
      ${wakeContext} ->> 'wakeCommentId',
      ${wakeContext} ->> 'commentId',
      ${agentWakeupRequests.payload} ->> 'wakeCommentId',
      ${agentWakeupRequests.payload} ->> 'commentId'
    )), '') is not null
  )
), false)`;

/** SQL predicate: the deferred wake answers an interaction card (a card answer). */
export const cardAnswerWakeSql = sql<boolean>`coalesce((
  coalesce(${agentWakeupRequests.payload} ->> 'mutation', '') = 'interaction'
  or nullif(btrim(${agentWakeupRequests.payload} ->> 'interactionId'), '') is not null
  or nullif(btrim(${wakeContext} ->> 'interactionId'), '') is not null
), false)`;

/** SQL predicate: the deferred wake carries a child's completion report. */
export const childCompletionReportWakeSql = sql<boolean>`coalesce((
  ${agentWakeupRequests.requestedByActorType} = 'system'
  and (
    coalesce(
      ${wakeContext} ->> 'wakeReason',
      ${agentWakeupRequests.payload} ->> 'wakeReason',
      ${agentWakeupRequests.reason}
    ) = 'issue_children_completed'
    or nullif(btrim(${wakeContext} ->> 'nativeChildCompletionDecisionId'), '') is not null
    or nullif(btrim(${agentWakeupRequests.payload} ->> 'nativeChildCompletionDecisionId'), '') is not null
  )
), false)`;

const passedSystemFollowUpSql = sql<boolean>`coalesce(
  ${agentWakeupRequests.payload} ->> ${PASSED_BY_PERSON_WAKE_KEY}::text = 'true', false
)`;

/**
 * Release-drain order: a card answer dispatches first, then a person's
 * comment wake, and an unstarted system follow-up last. A child completion
 * report waits behind a person's comment so the comment's run reopens a
 * finished task before the report is delivered, never cancelled unread. Each
 * deferred system follow-up receipt may be passed at most once: once a
 * person-priority wake passed it (a marker on that receipt, or an older
 * receipt behind a finishing person-comment run), that receipt dispatches
 * ahead of later person comments. Card answers keep their own highest tier so
 * they never wait behind a system follow-up. Within each group the dispatch
 * slot and arrival order stay unchanged.
 */
export function wakeReleaseDispatchOrder(finishingPersonRunStartedAt?: Date | null) {
  // Fork: person-comment wakes dispatch ahead of deferred system follow-ups.
  const bypassedSystem = sql<boolean>`(${systemFollowUpWakeSql} and (
    ${passedSystemFollowUpSql}
    or ${finishingPersonRunStartedAt
      ? sql`${agentWakeupRequests.requestedAt} < ${finishingPersonRunStartedAt.toISOString()}::timestamptz`
      : sql`false`}
  ))`;
  const tier = sql<number>`case
    when ${cardAnswerWakeSql} then 0
    when ${bypassedSystem} then 1
    when ${personCommentWakeSql} then 2
    when ${childCompletionReportWakeSql} then 3
    when ${systemFollowUpWakeSql} then 4
    else 2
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
