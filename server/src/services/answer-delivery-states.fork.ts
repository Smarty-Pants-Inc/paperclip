import { sql } from "drizzle-orm";
import { agentWakeupRequests, issueQuestionResponseDeliveries } from "@paperclipai/db";

/** The states from which this server may send an answer, and the ones that end its sending. Any other state belongs to a
 * newer server on the same database: what it means only that server knows. */
export const SENDABLE_ANSWER_STATES = ["pending", "delivering"];
export const ENDED_ANSWER_STATES = ["delivered", "fallback_queued", "failed"];
/** A person's Stop holds the answer back, or one turn has it reserved. Only that custody sends it (question-response-delivery.ts). */
export const HELD_ANSWER_STATES = ["held", "reserved"];

const known = sql.raw([...SENDABLE_ANSWER_STATES, ...HELD_ANSWER_STATES, ...ENDED_ANSWER_STATES].map(state => `'${state}'`).join(", "));
/** Leaves out the saved wake of an answer in a state that this server doesn't know: only a server that knows it starts that wake. */
export const wakeOfNoUnknownAnswer = sql`not exists (select 1 from ${issueQuestionResponseDeliveries} answer
  where answer.correlation_id = ${agentWakeupRequests.idempotencyKey} and answer.company_id = ${agentWakeupRequests.companyId}
  and answer.status not in (${known}))`;
