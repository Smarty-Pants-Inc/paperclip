// Fork: what a server does at its start so that it and the others on its database hear each other, as in app.ts and index.ts.
// With PAPERCLIP_CROSS_PROCESS_WORK=true it is one of several servers that share the work, and it says that it starts runs.
import type { Db } from "@paperclipai/db";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic, startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { deploymentNotifications } from "../../services/deployment-notifications.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

export async function joinServers(db: Db, directDatabaseUrl: string): Promise<() => Promise<void>> {
  const shared = crossProcessWorkEnabled(), undo: (() => unknown)[] = [];
  const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, crossProcessQueues: shared, onError: error => console.error(error) });
  undo.push(() => work.stop());
  if (shared) {
    undo.push(registerNativeCommandTopics(db), ...[DELIVERY_QUEUES.queuedRunDispatch, DELIVERY_QUEUES.nativeWorkspaceFinalization,
      DELIVERY_QUEUES.nativeResultCommit].map(topic => registerCrossProcessWorkTopic(db, topic, { roles: ["controller"] })));
    undo.push(await startCrossProcessWork(db, directDatabaseUrl));
    // It also sends what is steered into the runs it owns.
    const steering = registerBoardQueuedCommentSteering(db, work);
    undo.push(() => steering.stop());
    await steering.ready;
  }
  const signals = deploymentNotifications(db, work, { directDatabaseUrl });
  undo.push(() => signals.stop());
  await signals.ready();
  if (shared) {
    const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    undo.push(() => starts.stop(), () => registerRunStartHandover(null));
    await starts.ready;
    await starts.begin();
  }
  return async () => { for (const end of undo.reverse()) await end(); };
}
