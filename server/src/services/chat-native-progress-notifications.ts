import { databaseWorkCommitNotification, publishDatabaseWorkSettled, sendCommittedDatabaseWorkHint } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import type { ChatRunProjectionScope } from "./chat-run-publication-policy.js";

export function notifyChatNativeProgress(tx: object, scope: ChatRunProjectionScope) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.chatNativeProgress, JSON.stringify({ companyId: scope.companyId, issueId: scope.issueId }));
}

export function chatNativeProgressCommitNotification(owner: object): string | null {
  return databaseWorkCommitNotification(owner, DELIVERY_QUEUES.chatNativeProgress);
}

/** `notified`: the committed statement carried the notification itself. Otherwise the other servers hear of it now. */
export function publishChatNativeProgressSettled(owner: object, scope: ChatRunProjectionScope, notified = true): void {
  const hint = JSON.stringify({ companyId: scope.companyId, issueId: scope.issueId });
  publishDatabaseWorkSettled(owner, DELIVERY_QUEUES.chatNativeProgress, hint);
  if (!notified) sendCommittedDatabaseWorkHint(owner, DELIVERY_QUEUES.chatNativeProgress, hint);
}
