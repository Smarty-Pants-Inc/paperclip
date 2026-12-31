// Fork: a server's own background work beside a test of refusingSandboxTask: every pass that index.ts registers for a task whose
// last run failed. Without it a test stands still where a real server goes on by itself.
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../../services/environment-cleanup-work.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { executionControlSchedule, registerExecutionControlWork } from "../../services/execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { reconcileSafeNativeReplacements } from "../../services/native-runtime/native-safe-replacement.js";
import { verifyStoppedNativeSessionForAutomaticReplacement } from "../../services/native-runtime/native-session-executor.js";
import { registerWorkspaceRecoveryWork } from "../../services/workspace-recovery-work.js";
import type { refusingSandboxTask } from "./cut-line-refusing-sandbox-provider.fork.js";

/** Runs it until `done`, or for `ms`. Waits that the server recorded over at most `skipMs` are over at once. */
export async function serverWorksUntil({ db, heartbeat, pluginWorkerManager, drain }: Awaited<ReturnType<typeof refusingSandboxTask>>,
  done: () => Promise<boolean>, ms: number, skipMs = 5 * 60_000): Promise<void> {
  const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
  const on = () => true, schedule = executionControlSchedule(db);
  registerExecutionControlWork(work, [
    { queue: DELIVERY_QUEUES.executionDisposition, run: () => settleUnrecoverableExecutions(db), next: schedule.disposition },
    { queue: DELIVERY_QUEUES.executionReplacement, run: () => reconcileSafeNativeReplacements(db, new Date(), {
      verifyStoppedSession: run => verifyStoppedNativeSessionForAutomaticReplacement(db, run) }), next: schedule.replacement },
    { queue: DELIVERY_QUEUES.executionContinuation, run: () => deliverReconciledExecutions(db, heartbeat.wakeup), next: schedule.continuation },
  ], on);
  const passes = [registerEnvironmentCleanupWork(db, work, { canRun: on, minimumSpacingMs: 1_000,
    sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
  registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, on),
  heartbeat.registerResidualRecoveryWork(work, on), heartbeat.registerIssueStateRecoveryWork(work, on), heartbeat.registerDeferredReceiptWork(work, on),
  heartbeat.registerRunDispatchWork(work, on), heartbeat.registerScheduledRetryCancellationWork(work, on),
  heartbeat.registerNativeWorkspaceFinalizationWork(work, on), heartbeat.registerNativeEnvironmentSettlementWork(work, on),
  heartbeat.registerNativeResultCommitWork(work, on), heartbeat.registerUnsafeWorkspaceExportWork(work, on)];
  await Promise.all(passes.map(pass => pass.ready));
  try {
    for (const end = Date.now() + ms; Date.now() < end && !await done();) {
      await settleUnrecoverableExecutions(db, new Date(Date.now() + skipMs));
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + skipMs));
      await new Promise(resolve => setTimeout(resolve, 2_000));
    }
  } finally { await work.stop(); }
  await drain();
}
