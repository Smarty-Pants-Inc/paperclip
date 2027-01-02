// Fork: what index.ts registers for a server that shares its database with others (PAPERCLIP_CROSS_PROCESS_WORK), for a test's
// own server and for its other server processes.
import { provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../../services/controller-instance-lease.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { readTaskDrain } from "../../services/task-admission.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

/** Returns once this server may start runs. While `takesWork` says no, it leaves them to the others. `more`: what else it registers. */
export async function shareWork(db: Db, databaseUrl: string, heartbeat: ReturnType<typeof heartbeatService>, takesWork = () => true,
  more?: (work: ReturnType<typeof createDeliveryWorkCoordinator>) => Promise<unknown>) {
  const work = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: takesWork, onError: () => undefined });
  await provisionProcessWorkClaims(db);
  registerControllerInstanceDb(db);
  const ends: (() => unknown)[] = [resetControllerInstanceLeaseForTests, () => work.stop(), registerNativeCommandTopics(db),
    ...[DELIVERY_QUEUES.queuedRunDispatch, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.nativeResultCommit]
      .map(topic => registerCrossProcessWorkTopic(db, topic, { roles: ["controller"] })), await startCrossProcessWork(db, databaseUrl, takesWork)];
  await registerControllerInstanceLeaseWork(db, work, { onLost: () => undefined }).ready;
  await more?.(work);
  const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true,
    canDispatch: () => takesWork() && readTaskDrain(new Date()) === null });
  registerRunStartHandover(starts);
  ends.push(() => registerRunStartHandover(null), () => starts.stop());
  await starts.ready;
  await starts.begin();
  while (!starts.isReady()) await new Promise(resolve => setTimeout(resolve, 100));
  await Promise.all([heartbeat.registerRunDispatchWork(work, takesWork), heartbeat.registerDeferredReceiptWork(work, takesWork),
    heartbeat.registerNativeWorkspaceFinalizationWork(work, takesWork), heartbeat.registerNativeResultCommitWork(work, takesWork),
    heartbeat.registerNativeEnvironmentSettlementWork(work, takesWork), heartbeat.registerNativeRunProjectionWork(work, takesWork),
    heartbeat.registerNativeStatusReassessmentWork(work, takesWork), heartbeat.registerNativePendingEffectWork(work, takesWork)].map(pass => pass.ready));
  return async () => { for (const end of ends.reverse()) await end(); };
}
