import type { Db } from "@paperclipai/db";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerIdleLocalWorkProbe } from "./idle-local-work.js";
import { getRunLogStore } from "./run-log-store.js";
import { createConnectionContentDeletion } from "./tool-access/connections/content-deletion.js";
import { createContentDeletionCaseDelivery } from "./tool-access/connections/content-deletion-case.js";
import { connectionContentDeletionDisabled } from "./tool-access/connections/content-deletion-policy.js";

// While deletion is switched off (the default), this worker only writes the tasks of owed deletion cases and deletes
// nothing: no deletion service is even created. Switched on, it writes any owed cases and then processes deletions.
export function registerToolConnectionContentDeletionWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
) {
  const cases = createContentDeletionCaseDelivery(db);
  const deletions = connectionContentDeletionDisabled() ? null : createConnectionContentDeletion(db, { runLogStore: getRunLogStore });
  let deadline: number | null | undefined;
  const unregister = registerIdleLocalWorkProbe(() => {
    if (deadline === undefined) return "unknown";
    return deadline === null ? "none" : "present";
  });
  const worker = registerDeadlineWork(coordinator, DELIVERY_QUEUES.toolConnectionContentDeletion, {
    canRun,
    retryMs: 30_000,
    continuationMs: 250,
    onSettled: () => {
      deadline = undefined;
    },
    run: async (signal) => {
      if (signal.aborted) return;
      await cases.deliverPending(signal);
      if (deletions && !signal.aborted) await deletions.processPending(signal);
    },
    next: async () => {
      const owed = await cases.nextDeadline();
      const pending = deletions ? await deletions.nextDeadline() : null;
      deadline = owed === null ? pending : pending === null ? owed : Math.min(owed, pending);
      return deadline;
    },
  });
  return {
    ...worker,
    stop: async () => {
      unregister();
      await worker.stop();
    },
  };
}
