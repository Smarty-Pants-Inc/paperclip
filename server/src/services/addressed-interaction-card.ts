import { and, eq, isNull, like, sql } from "drizzle-orm";
import { agentWakeupRequests, issueThreadInteractions } from "@paperclipai/db";

/**
 * A pending card on a task can be addressed to an agent that is not the
 * task's assignee. Creating the card wakes that addressee once with reason
 * `interaction_pending`. These helpers are the one shared definition of that
 * card and its wake: the run-dispatch gate admits the addressee's run on it,
 * and the wake prompt describes it, so the two cannot disagree about which
 * card an addressee was woken for. The card admits one run to answer it; it
 * never grants the assignment, the checkout or the execution lock.
 */

/** The wake key the issue route gives an addressed card's wake. */
export const ADDRESSED_CARD_WAKE_KEY_PREFIX = "interaction-pending:";

/** Recorded on an addressed card's wake that a reassignment revoked. */
export const ADDRESSED_CARD_WAKE_REVOKED_ERROR = "interaction_wake_revoked_by_reassignment";

export function addressedCardWakeKey(interactionId: string): string {
  return `${ADDRESSED_CARD_WAKE_KEY_PREFIX}${interactionId}`;
}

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
 * A reassignment ends the authority of every addressed-card wake asked for
 * under the outgoing assignment, including when the task later returns to the
 * same assignee (A -> B -> A). Unfinished wakes are cancelled, so a deferred
 * one is never promoted, and every such wake is marked so the dispatch gate
 * refuses a run that is already queued for it.
 */
export async function revokeAddressedCardWakesForIssue(
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  tx: any,
  input: { companyId: string; issueId: string; now?: Date },
): Promise<void> {
  const now = input.now ?? new Date();
  await tx
    .update(agentWakeupRequests)
    .set({ status: "cancelled", error: ADDRESSED_CARD_WAKE_REVOKED_ERROR, finishedAt: now, updatedAt: now })
    .where(
      and(
        eq(agentWakeupRequests.companyId, input.companyId),
        like(agentWakeupRequests.idempotencyKey, `${ADDRESSED_CARD_WAKE_KEY_PREFIX}%`),
        isNull(agentWakeupRequests.finishedAt),
        sql`coalesce(${agentWakeupRequests.payload}->>'issueId', ${agentWakeupRequests.payload}->>'taskId') = ${input.issueId}`,
      ),
    );
}
