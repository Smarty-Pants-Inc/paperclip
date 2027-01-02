import { sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests } from "@paperclipai/db";

type WakeSql = { id: SQL; companyId: SQL; requestedByActorType: SQL; payload: SQL; idempotencyKey: SQL };
// Closed producer audit: these save a run's old input, not a new person's act.
// continuous-unanswered: is the failed run's pre-dispatch input handback (native-predispatch-input.ts).
// pause-returned: is the input Pi handed back at a manual Pause (person-stop-before-turn.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:", "pause-returned:"] as const;

/** BUGS-41 v5 §7.1: (i) user, (ii) no system rewrite, (iii) not input-only.
 * Pass SQL column expressions, not alias strings; a null counts as false. */
export function isPersonOwnWakeSql(wake: WakeSql): SQL {
  return sql`(${sql.join([sql`coalesce(${wake.requestedByActorType} = 'user', false)`,
    ...rewrittenReceiptPrefixes.map(prefix => sql`not (left(coalesce(${wake.idempotencyKey}, ''), length(${prefix})) = ${prefix})`),
    sql`not (coalesce(jsonb_typeof(${wake.payload}#>'{taskRetry,initiatedBy}') = 'string', false))`,
    sql`not (coalesce(${wake.payload}->'preDispatchInputOnly' = 'true'::jsonb, false))`], sql` and `)})`;
}

/**
 * A person's message still owed an answer, the one rule the pause's stop uses to keep "a person's
 * message" (pausing-new-messages.ts, pause-turn-before-cancel.ts): a person's own wake, or another
 * message a person's Stop re-admitted "like a later one" (person-stop-before-turn.ts). Never a run's
 * saved input (continuous-unanswered:, pause-returned:, interaction-retained:, a task retry, input-only).
 */
export const personMessageWakeRequestSql = sql`(${isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`,
  companyId: sql`${agentWakeupRequests.companyId}`, requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`,
  payload: sql`${agentWakeupRequests.payload}`, idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` })}
  or (coalesce(${agentWakeupRequests.requestedByActorType} = 'user', false)
    and left(coalesce(${agentWakeupRequests.idempotencyKey}, ''), length('person-stop-postpress:')) = 'person-stop-postpress:'
    and not (coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb, false))))`;

/**
 * A person's answer to the agent's card has a wake of its own, and its key tells it: their answer to a question, or their yes or no (or choice) on
 * another card. A card that somebody withdrew is no answer. The wake can name no comment, so a pause and a paused agent's admission know it by this key.
 */
const DECISION_KEY = "^interaction:[0-9a-f-]{36}:(accepted|answered|rejected)$";
export const isPersonDecisionKey = (key: string | null | undefined) => new RegExp(DECISION_KEY).test(key ?? "");
export const isPersonAnswerKey = (key: string | null | undefined) => (key ?? "").startsWith("question-response:") || isPersonDecisionKey(key);
export const personAnswerKeySql = sql`(coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'question-response:%'
  or coalesce(${agentWakeupRequests.idempotencyKey}, '') ~ ${DECISION_KEY})`;

/**
 * A person's answer that no longer waits on the cancelled run: the pause's stop saved it
 * (pause-turn-before-cancel.ts), or another run took it since. The late half of that run's cancellation must not cancel the answer with it.
 */
export function answerLeftItsRun(wake: { idempotencyKey: string | null; runId: string | null }, cancelledRunId: string) {
  return isPersonAnswerKey(wake.idempotencyKey) && wake.runId !== cancelledRunId;
}
