import { notifyGitHubReviewSettlement } from "./chat-channels/github/review-projection-notifications.js";
import { notifyExternalConversationSettlement } from "./external-conversation-settlement-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import type { InboundWakeNoticeScope } from "./chat-channels/inbound/wakeup-notices.js";

export async function notifyChatInboundWakeNotices(tx: object, scope: InboundWakeNoticeScope & { runId?: string },
  options: { notifySettlement?: boolean } = {}) {
  // Shared by run milestones and inbound wake outcomes, including a skip with no run.
  await notifyGitHubReviewSettlement(tx, { companyId: scope.companyId, issueId: scope.issueId, runId: scope.runId });
  if (options.notifySettlement !== false) await notifyExternalConversationSettlement(tx, scope);
  const hint = JSON.stringify({ companyId: scope.companyId, issueId: scope.issueId });
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatInboundWakeNotices, hint);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatFailedRetryNotices, hint);
}
