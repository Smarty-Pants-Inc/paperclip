import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyUnsavedTurn } from "./native-runtime/finished-turn-save-notice.fork.js";

export type CancelledWorkspacePreservationScope = { companyId: string; runId?: string };

export async function notifyCancelledWorkspacePreservation(transaction: object, scope?: CancelledWorkspacePreservationScope) {
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.cancelledWorkspacePreservation, scope ? JSON.stringify(scope) : "*");
  // Fork: the same moments end a turn without a save (broken-off-turn-work.fork.ts).
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.brokenOffTurns, scope ? JSON.stringify(scope) : "*");
  // Fork: a start that fell leaves the turn before it the newest finished one of its conversation.
  if (scope?.runId) await notifyUnsavedTurn(transaction, { companyId: scope.companyId, runId: scope.runId, fell: true });
}
