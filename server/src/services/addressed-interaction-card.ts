import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issueThreadInteractions, type Db } from "@paperclipai/db";

/**
 * A pending card on a task can be addressed to an agent that is not the task's
 * assignee. Creating the card wakes that addressee with `interaction_pending`,
 * but Paperclip runs an agent on a task only as its assignee or its native
 * reviewer, so the dispatch gate refuses that run with
 * `interaction_addressee_cannot_run`. These helpers are the gate's card check
 * and the attention check that hands such a card to a person, the same way a
 * card addressed to an agent that cannot run at all reaches a person.
 */

/** Recorded by the dispatch gate on the addressee's refused card wake. */
export const ADDRESSEE_CANNOT_RUN_ERROR_CODE = "interaction_addressee_cannot_run";

/** The card is still pending, on this company's task, and addressed to this agent. */
export function pendingCardAddressedTo(input: {
  companyId: string;
  issueId: string;
  interactionId: string;
  agentId: string;
}) {
  return and(
    eq(issueThreadInteractions.id, input.interactionId),
    eq(issueThreadInteractions.companyId, input.companyId),
    eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.addresseeAgentId, input.agentId),
    eq(issueThreadInteractions.status, "pending"),
  );
}

/**
 * The agent-addressed cards whose addressee's card wake the dispatch gate
 * refused. Such an addressee cannot answer the card, so a person must.
 */
export async function addresseeRefusedCardIds(
  db: Pick<Db, "select">,
  companyId: string,
  cards: ReadonlyArray<{ id: string; issueId: string; addresseeAgentId: string | null }>,
): Promise<Set<string>> {
  const addressed = cards.filter((card): card is typeof card & { addresseeAgentId: string } =>
    typeof card.addresseeAgentId === "string");
  if (addressed.length === 0) return new Set();
  const rows = await db
    .select({
      agentId: heartbeatRuns.agentId,
      interactionId: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'interactionId'`,
    })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.status, "cancelled"),
      eq(heartbeatRuns.errorCode, ADDRESSEE_CANNOT_RUN_ERROR_CODE),
      sql`(${heartbeatRuns.contextSnapshot} ->> 'issueId') = any(${sql.param([...new Set(addressed.map(card => card.issueId))])}::text[])`,
      sql`(${heartbeatRuns.contextSnapshot} ->> 'interactionId') = any(${sql.param(addressed.map(card => card.id))}::text[])`,
    ));
  const addresseeByCard = new Map(addressed.map((card) => [card.id, card.addresseeAgentId]));
  return new Set(rows
    .filter((row) => row.interactionId !== null && addresseeByCard.get(row.interactionId) === row.agentId)
    .map((row) => row.interactionId as string));
}
