import { and, eq, inArray, sql } from "drizzle-orm";
import { chatActions, chatEndpoints, type Db } from "@paperclipai/db";
import { stageGitHubDeliveryReceiptRemoval } from "../../chat-receipt-reactions.js";
import { notifyChatResponseAvailability } from "../../chat-response-availability.js";
import type { DbOrTransaction } from "../runtime-types.js";
import { notifyGitHubReviewChecks } from "./review-check-work.js";

/** The sweep and a concurrent acknowledgement commit serialize on the same
 * response row. Whichever commits last sees the other side's result. */
export async function reconcileClosedGitHubResponse(tx: DbOrTransaction, scope: {
  companyId: string; endpointId: string; deliveryId: string;
}) {
  const [response] = await tx.select().from(chatActions).where(and(
    eq(chatActions.companyId, scope.companyId), eq(chatActions.endpointId, scope.endpointId),
    eq(chatActions.deliveryId, scope.deliveryId), eq(chatActions.kind, "github_response_comment"),
    inArray(chatActions.status, ["received", "processed", "failed"]),
    sql`${chatActions.result}->>'final' is distinct from 'true'`,
  )).for("update");
  if (!response?.conversationId) return;
  if (!response.result?.id) {
    // No placeholder to edit. Retire the eyes receipt, not a new comment.
    await tx.update(chatActions).set({ status: "processed", updatedAt: new Date(),
      result: { final: true, statusNotice: false, code: "task_closed" },
    }).where(eq(chatActions.id, response.id));
    await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, { ...scope, conversationId: response.conversationId });
  } else if (response.result.pausedVersion) {
    // Only the acknowledgement worker may edit a pause under the publication lease.
    await tx.update(chatActions).set({ status: "received", updatedAt: new Date() }).where(eq(chatActions.id, response.id));
  } else return;
  await notifyChatResponseAvailability(tx, { companyId: scope.companyId, deliveryId: scope.deliveryId });
}

export async function revisitClosedGitHubDelivery(tx: DbOrTransaction, scope: { companyId: string; issueId: string; requestId: string }) {
  const [source] = await tx.select({ endpointId: chatActions.endpointId, deliveryId: chatActions.deliveryId })
    .from(chatActions).innerJoin(chatEndpoints, and(eq(chatEndpoints.companyId, chatActions.companyId),
      eq(chatEndpoints.id, chatActions.endpointId), eq(chatEndpoints.provider, "github")))
    .where(and(eq(chatActions.companyId, scope.companyId), eq(chatActions.id, scope.requestId),
      eq(chatActions.kind, "inbound_wakeup"), eq(chatActions.status, "processed"),
      sql`${chatActions.payload}->>'issueId' = ${scope.issueId}`));
  if (!source?.deliveryId) return;
  await notifyGitHubReviewChecks(tx, { companyId: scope.companyId, issueId: scope.issueId });
  await reconcileClosedGitHubResponse(tx, { companyId: scope.companyId, endpointId: source.endpointId, deliveryId: source.deliveryId });
}
