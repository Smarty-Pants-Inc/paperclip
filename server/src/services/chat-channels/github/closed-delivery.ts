import { and, eq, sql } from "drizzle-orm";
import { chatActions, chatEndpoints } from "@paperclipai/db";
import { notifyChatResponseAvailability } from "../../chat-response-availability.js";
import type { DbOrTransaction } from "../runtime-types.js";
import { notifyGitHubReviewChecks } from "./review-check-work.js";

/** Put a published pause back through the normal acknowledgement worker. It
 * rechecks authority and owns the publication lease. Never create a reply. */
export async function revisitClosedGitHubDelivery(tx: DbOrTransaction, scope: { companyId: string; issueId: string; requestId: string }) {
  const [source] = await tx.select({ endpointId: chatActions.endpointId, deliveryId: chatActions.deliveryId })
    .from(chatActions).innerJoin(chatEndpoints, and(eq(chatEndpoints.companyId, chatActions.companyId),
      eq(chatEndpoints.id, chatActions.endpointId), eq(chatEndpoints.provider, "github")))
    .where(and(eq(chatActions.companyId, scope.companyId), eq(chatActions.id, scope.requestId),
      eq(chatActions.kind, "inbound_wakeup"), eq(chatActions.status, "processed"),
      sql`${chatActions.payload}->>'issueId' = ${scope.issueId}`));
  if (!source?.deliveryId) return;
  await notifyGitHubReviewChecks(tx, { companyId: scope.companyId, issueId: scope.issueId });
  const [paused] = await tx.update(chatActions).set({ status: "received", updatedAt: new Date() })
    .where(and(eq(chatActions.companyId, scope.companyId), eq(chatActions.endpointId, source.endpointId),
      eq(chatActions.deliveryId, source.deliveryId), eq(chatActions.kind, "github_response_comment"),
      eq(chatActions.status, "processed"), sql`${chatActions.result}->>'final' = 'false'`,
      sql`${chatActions.result}->>'id' is not null and ${chatActions.result}->>'pausedVersion' is not null`))
    .returning({ id: chatActions.id });
  if (paused) await notifyChatResponseAvailability(tx, { companyId: scope.companyId, deliveryId: source.deliveryId });
}
