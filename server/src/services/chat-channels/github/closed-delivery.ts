import { and, eq, inArray, sql } from "drizzle-orm";
import { chatActions, chatEndpoints } from "@paperclipai/db";
import { notifyChatResponseAvailability } from "../../chat-response-availability.js";
import type { DbOrTransaction } from "../runtime-types.js";
import { notifyGitHubReviewChecks } from "./review-check-work.js";
import { joinedDeliveries } from "./response-run-state.js";

/** The sweep and a concurrent acknowledgement commit serialize on the same
 * response row. Whichever commits last sees the other side's result. */
export async function reconcileClosedGitHubResponse(tx: DbOrTransaction, scope: {
  companyId: string; endpointId: string; deliveryId: string;
}) {
  // A missing ID can mean GitHub accepted the POST but the response was lost.
  // Only the acknowledgement worker can check the provider under the lease.
  const [pending] = await tx.update(chatActions).set({ status: "received", updatedAt: new Date(),
    result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || '{"checkClosedPause":true}'::jsonb`,
  }).where(and(
    eq(chatActions.companyId, scope.companyId), eq(chatActions.endpointId, scope.endpointId),
    eq(chatActions.deliveryId, scope.deliveryId), eq(chatActions.kind, "github_response_comment"),
    inArray(chatActions.status, ["received", "processed", "failed"]),
    sql`${chatActions.result}->>'final' is distinct from 'true'`,
    sql`(${chatActions.result}->>'id' is null or ${chatActions.result}->>'pausedVersion' is not null)`,
  )).returning({ id: chatActions.id });
  if (pending) await notifyChatResponseAvailability(tx, { companyId: scope.companyId, deliveryId: scope.deliveryId });
}

export async function revisitClosedGitHubDelivery(tx: DbOrTransaction, scope: { companyId: string; issueId: string; requestId: string },
  outOfTries = false) {
  const [source] = await tx.select({ endpointId: chatActions.endpointId, deliveryId: chatActions.deliveryId })
    .from(chatActions).innerJoin(chatEndpoints, and(eq(chatEndpoints.companyId, chatActions.companyId),
      eq(chatEndpoints.id, chatActions.endpointId), eq(chatEndpoints.provider, "github")))
    .where(and(eq(chatActions.companyId, scope.companyId), eq(chatActions.id, scope.requestId),
      eq(chatActions.kind, "inbound_wakeup"), eq(chatActions.status, "processed"),
      sql`${chatActions.payload}->>'issueId' = ${scope.issueId}`));
  if (!source?.deliveryId) return;
  await notifyGitHubReviewChecks(tx, { companyId: scope.companyId, issueId: scope.issueId });
  await reconcileClosedGitHubResponse(tx, { companyId: scope.companyId, endpointId: source.endpointId, deliveryId: source.deliveryId });
  if (!outOfTries) return;
  // Fork: the messages that joined the request close with it.
  for (const joined of await joinedDeliveries(tx, scope)) if (joined.deliveryId !== source.deliveryId)
    await reconcileClosedGitHubResponse(tx, { companyId: scope.companyId, endpointId: joined.endpointId, deliveryId: joined.deliveryId });
}
