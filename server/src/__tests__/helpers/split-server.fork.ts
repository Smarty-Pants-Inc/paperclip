// Fork: what a server does at its start when several of them share the work (PAPERCLIP_CROSS_PROCESS_WORK), as in index.ts:
// it hears the others, keeps its own lease, may start runs, and sends what is steered into the runs it owns.
import { provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../../services/controller-instance-lease.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

/** A server has one coordinator. A test that registers more work on it brings its own. Leaving stops it. */
export async function joinSplitServers(db: Db, directDatabaseUrl: string, heartbeat?: ReturnType<typeof heartbeatService>,
  coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(error) })) {
  await provisionProcessWorkClaims(db);
  registerControllerInstanceDb(db);
  registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined });
  const topics = [registerNativeCommandTopics(db), registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.queuedRunDispatch, { roles: ["controller"] })];
  const stopWork = await startCrossProcessWork(db, directDatabaseUrl);
  const cancellation = registerNativeCancellationDelivery(db, coordinator, heartbeat ? { personStopRunCancellation: heartbeat } : {});
  await cancellation.ready;
  const steering = registerBoardQueuedCommentSteering(db, coordinator);
  await steering.ready;
  const handover = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true, onResume: () => undefined });
  registerRunStartHandover(handover);
  await handover.begin();
  return async () => {
    registerRunStartHandover(null);
    await steering.stop();
    await cancellation.stop();
    await stopWork();
    for (const forget of topics) forget();
    await coordinator.stop();
    resetControllerInstanceLeaseForTests();
  };
}
