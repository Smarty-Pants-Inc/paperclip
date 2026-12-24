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
