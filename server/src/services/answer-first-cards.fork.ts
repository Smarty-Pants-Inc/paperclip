import { and, eq, inArray, not, sql } from "drizzle-orm";
import { issueThreadInteractions, type Db } from "@paperclipai/db";
import { governedActionPayloadSql } from "./issue-question-context.js";
import type { NativeStatusDecision } from "./native-runtime/status-arbiter.js";
import { askedWithOutsideChatCondition } from "./outside-chat-answers.fork.js";

/**
 * Ours: cards that only ask. The turn that puts one up goes on, to its written answer in a chat and to the rest of its work on a task, and waits on the
 * card when it ends, as upstream does for a connection card (TURN_END_GOVERNED_WAIT_KINDS). Parking at the card dropped what the agent was about to
 * write or do, and gave every message it had read back to the queue. A card that asks for permission (a confirmation, a checkbox confirmation, verdicts
 * on items, or any card with a governed action) still stops the turn at once: nobody works on under an approval that is not given. So does every other
 * card, such as suggested tasks.
 */
const ANSWER_FIRST_CARD_KINDS = ["ask_user_questions"] as const;

/** A question of the model's own program that ran out of its live time: the server saved it as a card and interrupted the program's turn, so there is no turn to go on with. */
const takenOverFromLiveSql = () => sql`(${issueThreadInteractions.payload}->>'runtimeRequestId') is not null`;

/** Over issue_thread_interactions: the cards that do not stop the turn that made them. The one place that says where the rule holds. */
export function answerFirstCardCondition() {
  return and(inArray(issueThreadInteractions.kind, [...ANSWER_FIRST_CARD_KINDS]), not(governedActionPayloadSql()), not(takenOverFromLiveSql()),
    // Also in a person's own chat with the agent: a voice call can be connected with it, and then the question is published there.
    not(askedWithOutsideChatCondition()))!;
}

const QUESTION_IS_NO_PERMISSION = "A question is not a permission: ask for a permission only with a confirmation card. Take an old card of yours down before you put up a new one.";
/** What the agent is told when it has put such a card up, by the card tool and by the API: in its chat, and on its task. */
const ANSWER_FIRST_CARD_INSTRUCTION = `The card is in the chat and this turn goes on. Now write your answer to everything the person has written so far, then end the turn: text from before the card is not shown as your answer. Do nothing that depends on the person's reply to the card; that reply starts your next turn. ${QUESTION_IS_NO_PERMISSION}`;
const TASK_QUESTION_INSTRUCTION = `The card is on the task and this turn goes on. Now do the rest of your order that does not depend on the person's answer. Don't do what you have just asked about, and don't choose for them. Then end the turn waiting for this card: the person's answer starts your next turn, also when it comes while you still work. Don't report the task as done while the question is open. What the person should read now, post as a comment: while the card is open, your last words are not always shown on the task. ${QUESTION_IS_NO_PERMISSION}`;

/** The same for a card that asks for permission: it stops the turn, so the next turn reads this. */
const PERMISSION_CARD_INSTRUCTION = "The card is in the chat and this turn stops here; the person's decision starts your next turn. Do nothing under this permission before it is given. Take an old card of yours down before you put up a new one.";
const PERMISSION_CARD_KINDS = ["request_confirmation", "request_checkbox_confirmation", "request_item_verdicts"];

/** What to tell the agent about the card it has just put up in its chat or on the task that this run works on; null for any other card. */
export async function ownCardInstruction(db: Pick<Db, "select">, card: { id: string; kind: string }, runId: string,
  issue: { companyId: string; conversationAgentId?: string | null; conversationUserId?: string | null; executionRunId?: string | null }): Promise<string | null> {
  const chat = Boolean(issue.conversationAgentId && issue.conversationUserId);
  if (chat && PERMISSION_CARD_KINDS.includes(card.kind)) return PERMISSION_CARD_INSTRUCTION;
  if (!(ANSWER_FIRST_CARD_KINDS as readonly string[]).includes(card.kind) || (!chat && issue.executionRunId !== runId)) return null;
  const [goesOn] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, card.id), eq(issueThreadInteractions.companyId, issue.companyId), answerFirstCardCondition())).limit(1);
  return goesOn ? (chat ? ANSWER_FIRST_CARD_INSTRUCTION : TASK_QUESTION_INSTRUCTION) : null;
}

/**
 * The turn has gone on after its question and has ended, and the question is still open. Its answer starts the next turn, so the agent gets no notice now that a
 * card waits. Such a notice wakes no run; a repeated review card doesn't save it either (native-review-renewal.ts). In a chat that has come to rest it'd even
 * stay in the queue for good, and the server would take it up again and again, before newer ones. Any other card keeps its notice.
 */
export async function withoutNoticeOfOwnQuestion(db: Pick<Db, "select">, decision: NativeStatusDecision, run: { id: string; companyId: string }): Promise<NativeStatusDecision> {
  const gate = decision.reasonCode === "governed_gate_pending" ? decision.effects.flatMap(effect => effect.kind === "create_interaction" && effect.gate?.kind === "interaction" ? [effect.gate] : [])[0] : undefined;
  if (!gate) return decision;
  const [own] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.id, gate.id),
    eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.sourceRunId, run.id), answerFirstCardCondition())).limit(1);
  return own ? { ...decision, effects: decision.effects.filter(effect => !(effect.kind === "notify_owner" && effect.reason === "governed_gate_pending")) } : decision;
}

/** Whether the run wrote this final after it had put up a card in its chat, whichever way the card was made (the card tool or the API). */
export async function finalFollowsOwnCard(db: Pick<Db, "execute">, input: { companyId: string; issueId: string; runId: string; finalSeq: number }) {
  const rows = await db.execute(sql`select 1 as follows from issue_thread_interactions card
    join heartbeat_runs own on own.id = card.source_run_id and own.company_id = card.company_id and own.agent_id = card.created_by_agent_id
    join heartbeat_run_events written on written.run_id = own.id and written.company_id = own.company_id and written.seq = ${input.finalSeq}
      and written.event_type = 'item.completed' and written.payload#>>'{prpEvent,payload,kind}' = 'agentMessage'
    where card.company_id = ${input.companyId}::uuid and card.issue_id = ${input.issueId}::uuid and card.source_run_id = ${input.runId}::uuid
      and card.created_at < written.created_at limit 1`);
  return rows.length > 0;
}
