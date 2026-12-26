import { sql } from "drizzle-orm";
import { type Db } from "@paperclipai/db";

/** Ours: what the agent of a person's chat is told about a card it has just put up there. A question stops its turn as well, and needs no words. */
type CardIssue = { conversationAgentId?: string | null; conversationUserId?: string | null };
const personsChat = (issue: CardIssue) => Boolean(issue.conversationAgentId && issue.conversationUserId);

/** Told with a card that asks for permission, by the card tool and by the API. The next turn reads it. */
const PERMISSION_CARD_INSTRUCTION = "The card is in the chat and this turn stops here; the person's decision starts your next turn. Do nothing under this permission before it is given. Take an old card of yours down before you put up a new one.";
const PERMISSION_CARD_KINDS = ["request_confirmation", "request_checkbox_confirmation", "request_item_verdicts"];

/** What to tell the agent about the card it has just put up in its chat; null for any other card. */
export function ownCardInstruction(card: { kind: string }, issue: CardIssue): string | null {
  return personsChat(issue) && PERMISSION_CARD_KINDS.includes(card.kind) ? PERMISSION_CARD_INSTRUCTION : null;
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
