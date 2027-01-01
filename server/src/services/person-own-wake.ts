import { sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests } from "@paperclipai/db";
import { agentPressedChatRetryWakeSql, dispatchedRetryReceiptId, personPressedRetryReceiptSql } from "./task-retry-presser.js";

type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL; requestedByActorId?: SQL };
// Closed producer audit: these save a run's old input, not a new person's act.
// continuous-unanswered: is the failed run's pre-dispatch input handback (native-predispatch-input.ts).
// pause-returned: is the input Pi handed back at a manual Pause (person-stop-before-turn.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:", "pause-returned:"] as const;

const DISPATCH_PREFIX = "task-retry-dispatch:";

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * A Retry is a person's own wake only with positive evidence that the person pressed it: its receipt (the wake itself, or
 * the receipt its dispatch wake names) records a person's own press, consistent with its requester. An agent's press
 * for the person, and a receipt from before the presser was recorded, are not the person's own wake. A connected chat's
 * Retry has a wake of its own, in the name of the message's author: an agent's press makes that no act of theirs either.
 * Pass SQL column expressions, not alias strings; a null counts as false. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return sql`(${carriesPersonsInputSql(wake)} and not ${agentPressedChatRetryWakeSql(wake)})`;
}

/** The same without the question who pressed a connected chat's Retry: whoever did, the wake carries the person's message. */
function carriesPersonsInputSql(wake: WakeSql): SQL {
  return sql`(${sql.join([sql`coalesce(${wake.requestedByActorType} = 'user', false)`,
    ...rewrittenReceiptPrefixes.map(prefix => sql`not (left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix})`),
    sql`not (coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false))`,
    sql`not (coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false))`,
    sql`(${wake.payload}->'taskRetry' is null or ${personPressedRetryReceiptSql({ payload: wake.payload,
      requestedByActorType: wake.requestedByActorType, requestedByActorId: wake.requestedByActorId ?? sql`${wake.payload}#>>'{taskRetry,actorId}'` })})`,
    sql`(left(coalesce(${wake.idempotencyKey}, ''), ${DISPATCH_PREFIX.length}) <> ${DISPATCH_PREFIX} or exists (
      select 1 from ${agentWakeupRequests} retry_receipt where retry_receipt.company_id = ${wake.companyId}
        and retry_receipt.id = ${dispatchedRetryReceiptId(wake.idempotencyKey)}
        ${wake.requestedByActorId ? sql`and retry_receipt.requested_by_actor_id = ${wake.requestedByActorId}` : sql``}
        and ${personPressedRetryReceiptSql({ payload: sql`retry_receipt.payload`, id: sql`retry_receipt.id`,
          requestedByActorType: sql`retry_receipt.requested_by_actor_type`, requestedByActorId: sql`retry_receipt.requested_by_actor_id` })}))`,
  ], sql` and `)})`;
}

/**
 * A person's message still owed an answer, the one rule the pause's stop uses to keep "a person's
 * message" (pausing-new-messages.ts, pause-turn-before-cancel.ts): a person's own wake, or another
 * message a person's Stop re-admitted "like a later one" (person-stop-before-turn.ts). Never a run's
 * saved input (continuous-unanswered:, pause-returned:, interaction-retained:, a task retry, input-only).
 * A connected chat's Retry is kept whoever pressed it: it carries the chat's message, and may have taken newer ones along.
 */
export const personMessageWakeRequestSql = sql`(${carriesPersonsInputSql({ id: sql`${agentWakeupRequests.id}`,
  companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
  payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}`,
  requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}` })}
  or (coalesce(${agentWakeupRequests.requestedByActorType} = 'user', false)
    and left(coalesce(${agentWakeupRequests.idempotencyKey}, ''), length('person-stop-postpress:')) = 'person-stop-postpress:'
    and not (coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb, false))))`;

/**
 * A person's answer that no longer waits on the cancelled run: the pause's stop saved it
 * (pause-turn-before-cancel.ts), or another run took it since. The late half of that run's cancellation must not cancel the answer with it.
 */
export function answerLeftItsRun(wake: { idempotencyKey: string | null; runId: string | null }, cancelledRunId: string) {
  return (wake.idempotencyKey ?? "").startsWith("question-response:") && wake.runId !== cancelledRunId;
}
