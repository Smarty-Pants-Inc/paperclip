import { and, eq, inArray } from "drizzle-orm";
import { issueThreadInteractions, type Db } from "@paperclipai/db";
import { heldAndNotSettled } from "./question-response-delivery.js";

/** What an agent reads for an answer the person's Stop held, until it arrives (its prompt says the same). */
export const HELD_ANSWER_PLACEHOLDER = "Answered; arrives with the person’s next message.";

/** Cards on the requested tasks whose answer the person's Stop held and that no turn has taken yet, by the custody owner's own
 * test. Agent-facing reads withhold their contents; a person's own reads do not ask. A separate read, so the card
 * and queue reads keep their own shape. */
export async function heldAnswerIds(
  db: Pick<Db, "select">,
  scope: { companyId: string } & ({ issueId: string } | { issueIds: string[] }),
): Promise<Set<string>> {
  const tasks = "issueId" in scope
    ? eq(issueThreadInteractions.issueId, scope.issueId)
    : inArray(issueThreadInteractions.issueId, scope.issueIds);
  const rows = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, scope.companyId), tasks, heldAndNotSettled));
  return new Set(rows.map(row => row.id));
}

/** Stored rows or cards on their way to an agent: a held answer's result is the placeholder, all else stays as it is.
 * Call it after the rows were read, and only for an agent. */
export async function withholdHeldAnswers<T extends { id: string; issueId: string }>(
  db: Pick<Db, "select">, companyId: string, cards: T[],
): Promise<T[]> {
  if (cards.length === 0) return cards;
  const held = await heldAnswerIds(db, { companyId, issueIds: [...new Set(cards.map(card => card.issueId))] });
  return cards.map(card => held.has(card.id) ? { ...card, result: { summaryMarkdown: HELD_ANSWER_PLACEHOLDER } } : card);
}
