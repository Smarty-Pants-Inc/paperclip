import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

/** The change-attempts hint: "look at this pull request". Its scope is a string, as every scoped hint is. */
export type ChangeScope = { companyId: string; repositoryId: string; number: number };

export async function notifyChangeAttempts(tx: object, scope: ChangeScope): Promise<void> {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.changeAttempts,
    JSON.stringify({ companyId: scope.companyId, repositoryId: scope.repositoryId, number: scope.number }));
}
