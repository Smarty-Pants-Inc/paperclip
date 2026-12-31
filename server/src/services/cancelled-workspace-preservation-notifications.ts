import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

export type CancelledWorkspacePreservationScope = { companyId: string; runId?: string };

export async function notifyCancelledWorkspacePreservation(transaction: object, scope?: CancelledWorkspacePreservationScope) {
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.cancelledWorkspacePreservation, scope ? JSON.stringify(scope) : "*");
  // Fork: the same moments end a turn without a save (broken-off-turn-work.fork.ts).
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.brokenOffTurns, scope ? JSON.stringify(scope) : "*");
}
