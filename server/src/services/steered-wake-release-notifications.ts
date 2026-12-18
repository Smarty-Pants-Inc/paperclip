import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

/** The one run a signal to the steered-wake release work names; no hint means every run the work can find. */
export type SteeredWakeReleaseScope = { companyId: string; runId: string };

export function decodeSteeredWakeReleaseScope(hint: string): SteeredWakeReleaseScope | undefined {
  if (hint === "*") return undefined;
  const value = JSON.parse(hint) as Partial<SteeredWakeReleaseScope> | null;
  if (!value || typeof value.companyId !== "string" || typeof value.runId !== "string") throw new Error("Invalid steered wake release hint");
  return { companyId: value.companyId, runId: value.runId };
}

/**
 * A run entered (or must be looked at again by) the steered-wake release work: it ended with acknowledged steered messages that no decision has settled, or its release failed.
 * Signalled inside the writing transaction, so the work learns of it when the write commits; without it the work would only see a run that ended before the server started.
 */
export async function notifySteeredWakeRelease(tx: object, scope: SteeredWakeReleaseScope): Promise<void> {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.steeredWakeReleases, JSON.stringify({ companyId: scope.companyId, runId: scope.runId }));
}
