import { and, inArray, not, sql } from "drizzle-orm";
import { issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { governedActionPayloadSql, hasGovernedPayload, GOVERNED_ACTION_PAYLOAD_KEYS } from "./issue-question-context.js";

/**
 * Ours: cards that only ask. The turn that puts one up goes on to its written answer and waits on the card when it ends, as
 * upstream does for a connection card (TURN_END_GOVERNED_WAIT_KINDS). Parking at the card dropped the answer the agent was
 * about to write, and gave every message it had read back to the queue. A card that asks for permission (a confirmation, a
 * checkbox confirmation, verdicts on items, or any card with a governed action) still stops the turn at once: nobody works
 * on under an approval that is not given. So does every other card, such as suggested tasks.
 */
const ANSWER_FIRST_CARD_KINDS = ["ask_user_questions"] as const;

/** The one place that says where the rule holds: in a person's chat with an agent, not on tasks. */
type CardIssue = { conversationAgentId?: string | null; conversationUserId?: string | null };
const answerFirstIssue = (issue: CardIssue) => Boolean(issue.conversationAgentId && issue.conversationUserId);
const answerFirstIssueSql = () => sql`exists (select 1 from ${issues} where ${issues.id} = ${issueThreadInteractions.issueId}
  and ${issues.companyId} = ${issueThreadInteractions.companyId}
  and ${issues.conversationAgentId} is not null and nullif(${issues.conversationUserId}, '') is not null)`;

/** The same rule for one card and its issue. */
function isAnswerFirstCard(card: { kind: string; payload: unknown }, issue: CardIssue) {
  return (ANSWER_FIRST_CARD_KINDS as readonly string[]).includes(card.kind) &&
    !hasGovernedPayload(card.payload, GOVERNED_ACTION_PAYLOAD_KEYS) && answerFirstIssue(issue);
}

/** Over issue_thread_interactions: the cards that do not stop the turn that made them. */
export function answerFirstCardCondition() {
  return and(inArray(issueThreadInteractions.kind, [...ANSWER_FIRST_CARD_KINDS]), not(governedActionPayloadSql()), answerFirstIssueSql())!;
}

/** What the agent is told when it has put such a card up, by the card tool and by the API. */
const ANSWER_FIRST_CARD_INSTRUCTION = "The card is in the chat and this turn goes on. Now write your answer to everything the person has written so far, then end the turn: text from before the card is not shown as your answer. Do nothing that depends on the person's reply to the card; that reply starts your next turn. A question is not a permission: ask for a permission only with a confirmation card. Take an old card of yours down before you put up a new one.";

/** The same for a card that asks for permission: it stops the turn, so the next turn reads this. */
const PERMISSION_CARD_INSTRUCTION = "The card is in the chat and this turn stops here; the person's decision starts your next turn. Do nothing under this permission before it is given. Take an old card of yours down before you put up a new one.";
const PERMISSION_CARD_KINDS = ["request_confirmation", "request_checkbox_confirmation", "request_item_verdicts"];

/** What to tell the agent about the card it has just put up in its chat; null for any other card. */
export function ownCardInstruction(card: { kind: string; payload: unknown }, issue: CardIssue): string | null {
  if (isAnswerFirstCard(card, issue)) return ANSWER_FIRST_CARD_INSTRUCTION;
  return answerFirstIssue(issue) && PERMISSION_CARD_KINDS.includes(card.kind) ? PERMISSION_CARD_INSTRUCTION : null;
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
