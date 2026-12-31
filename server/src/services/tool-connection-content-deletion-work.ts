import type { Db } from "@paperclipai/db";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerIdleLocalWorkProbe } from "./idle-local-work.js";
import type { AgentComputers } from "./native-runtime/conversation-computers.fork.js";
import { getRunLogStore } from "./run-log-store.js";
import { createConnectionContentDeletion } from "./tool-access/connections/content-deletion.js";
import { createContentDeletionCaseDelivery } from "./tool-access/connections/content-deletion-case.js";
import { createStoredObjectDeletion } from "./tool-access/connections/stored-object-deletion.js";
import { getStorageService } from "../storage/index.js";
import { connectionContentDeletionDisabled } from "./tool-access/connections/content-deletion-policy.js";

// While deletion is switched off (the default), this worker writes the tasks of owed deletion cases and does the
// ordinary storage cleanup of stored assets (a removed attachment's file, a deleted company's files) that are not
// traces. It deletes no run log and no saved response, and creates no connection or task content deletion service.
// Switched on, it writes any owed cases and then processes every deletion, as before.
export function registerToolConnectionContentDeletionWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
  computers?: AgentComputers,
) {
  const cases = createContentDeletionCaseDelivery(db);
  const deletions = connectionContentDeletionDisabled() ? null : createConnectionContentDeletion(db, { runLogStore: getRunLogStore, computers });
  const storedAssets = deletions ? null
    : createStoredObjectDeletion(db, { runLogStore: getRunLogStore, storage: () => getStorageService(), keepTraces: true });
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
      if (storedAssets && !signal.aborted) await storedAssets.drain(signal);
    },
    next: async () => {
      const owed = await cases.nextDeadline();
      const assetsDue = storedAssets ? await storedAssets.nextDeadline() : null;
      const pending = deletions ? await deletions.nextDeadline() : assetsDue === null ? null : Math.max(Date.now(), assetsDue);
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
