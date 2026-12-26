// Fork: the background work that index.ts registers when several server processes share one database. A test and its second server run it.
import type { Db } from "@paperclipai/db";
import { startCrossProcessWork, registerCrossProcessWorkTopic } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../../services/environment-cleanup-work.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { registerOwnershipReconciliationWork } from "../../services/native-runtime/native-finalization-reconciler.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { registerWorkspaceRecoveryWork } from "../../services/workspace-recovery-work.js";

/** `shares`: false is a server that does its own work and hears nothing of another's. It has the same passes. */
export async function startSharedServerWork(db: Db, heartbeat: ReturnType<typeof heartbeatService>, pluginWorkerManager: PluginWorkerManager, databaseUrl: string, shares = true) {
  const work = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: shares, canRun: () => true, onError: () => undefined });
  const run = () => true, undo: (() => unknown)[] = [];
  if (shares) undo.push(registerNativeCommandTopics(db), ...[DELIVERY_QUEUES.queuedRunDispatch, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.nativeResultCommit]
    .map(topic => registerCrossProcessWorkTopic(db, topic, { roles: ["controller"] })));
  if (shares) undo.push(await startCrossProcessWork(db, databaseUrl, run));
  await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
  const passes = [
    registerEnvironmentCleanupWork(db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
    registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
    registerOwnershipReconciliationWork(db as never, work, run),
    heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerActiveRunSilenceWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
    heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerProviderLimitResumeWork(work, run), heartbeat.registerRunDispatchWork(work, run),
    heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
    heartbeat.registerRetainedNativeSessionCleanupWork(work, run), heartbeat.registerNativeRecoveryNoticeWork(work, run),
    heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeRunProjectionWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
    heartbeat.registerNativeStatusReassessmentWork(work, run), heartbeat.registerNativePendingEffectWork(work, run),
    heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
  await Promise.all(passes.map(pass => pass.ready));
  return async () => { await work.stop(); for (const end of undo.reverse()) await end(); };
}
