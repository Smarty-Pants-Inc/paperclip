// Fork: with PAPERCLIP_CROSS_PROCESS_WORK=true only a server that is written down may take a run, and a written-down Stop is carried out by a
// worker. This makes the test's own process such a server, as index.ts and app.ts do it. The test still calls the passes itself.
import type { Db } from "@paperclipai/db";
import { provisionProcessWorkClaims } from "@paperclipai/db";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../../services/controller-instance-lease.js";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic, startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

/** Without the setting it does nothing. Returns how to end it. */
export async function crossProcessServer(db: Db, url: string, heartbeat: ReturnType<typeof heartbeatService>): Promise<() => Promise<void>> {
  if (!crossProcessWorkEnabled()) return async () => undefined;
  const work = createDeliveryWorkCoordinator({ owner: db as object, crossProcessQueues: true, canRun: () => true,
    onError: (error, queue) => process.stdout.write(`work ${String(queue)}: ${String(error).slice(0, 160)}\n`) });
  await provisionProcessWorkClaims(db);
  registerControllerInstanceDb(db);
  await registerControllerInstanceLeaseWork(db, work).ready;
  const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: () => true });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  // A server that starts beside one that has just ended is let in a moment later.
  for (const end = Date.now() + 30_000; !starts.isReady() && Date.now() < end;) await new Promise(resolve => setTimeout(resolve, 100));
  if (!starts.isReady()) throw new Error("This server may not take runs");
  const topics = [registerNativeCommandTopics(db), registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.queuedRunDispatch, { roles: ["controller"] })];
  const deaf = await startCrossProcessWork(db, url);
  const steering = registerBoardQueuedCommentSteering(db, work);
  await steering.ready;
  await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
  return async () => {
    await starts.stop();
    registerRunStartHandover(null);
    await steering.stop();
    await work.stop();
    // Not written down as ended: the next task of the file has the same process, and a process that said so isn't let in again.
    resetControllerInstanceLeaseForTests();
    await deaf();
    for (const forget of topics) forget();
  };
}
