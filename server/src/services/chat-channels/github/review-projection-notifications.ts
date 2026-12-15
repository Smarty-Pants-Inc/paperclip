import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";

type Endpoint = { companyId: string; endpointId: string };
type Settlement = { companyId: string; issueId?: string; runId?: string } | (Endpoint & { deliveryId: string });
export type ProjectionScope = Endpoint & { settle?: false } | (Settlement & { settle: true });

export function notifyGitHubReviewProjection(tx: object, scope: Endpoint) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify(scope));
}

/** Run and wake producers know the task or run. Check writers know the event, sometimes before admission
 * has inserted the review. Resolve the task only after commit. Never turn a company hint into a scan. */
export function notifyGitHubReviewSettlement(tx: object, scope: Settlement) {
  if ("deliveryId" in scope) {
    return notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify({ ...scope, settle: true }));
  }
  if (!scope.issueId && !scope.runId) return;
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify({ companyId: scope.companyId,
    issueId: scope.issueId, runId: scope.issueId ? undefined : scope.runId, settle: true }));
}
