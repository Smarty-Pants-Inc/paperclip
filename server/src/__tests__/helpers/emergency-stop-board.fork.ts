// Fork: the company's Emergency STOP on the board's own route, the workers that index.ts starts on a server that runs agents, and
// what such a server does at its start when several of them share the work (PAPERCLIP_CROSS_PROCESS_WORK).
import express from "express";
import request from "supertest";
import { provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { agentLifecycleDeliveryTask } from "../../modules/agent-lifecycle/index.js";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { companyRoutes } from "../../routes/companies.js";
import { createLifecycleDriver } from "../../services/agent-lifecycle-driver.js";
import { startAgentLifecycle } from "../../services/agent-lifecycle.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../../services/controller-instance-lease.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../../services/environment-cleanup-work.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { executionControlSchedule, registerExecutionControlWork } from "../../services/execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import type { heartbeatService } from "../../services/heartbeat.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";
import { registerWorkspaceRecoveryWork } from "../../services/workspace-recovery-work.js";

/** The button, pressed by the company's owner. */
export function emergencyButton(db: Db, companyId: string, owner: string) {
  const board = express().use(express.json(), (req, _res, next) => {
    req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: false,
      memberships: [{ companyId, principalId: owner, membershipRole: "owner", status: "active" }] } as never;
    next();
  }).use("/api/companies", companyRoutes(db)).use(errorHandler);
  return async (button: "emergency-stop" | "emergency-resume") =>
    void await request(board).post(`/api/companies/${companyId}/${button}`).send({ reason: "Made-up emergency" }).expect(200);
}

/** The cleanup keeps its own pause of 30 s between two passes. A server stops four agents at a time, so an agent's own stop job can come late. */
export async function startServerWorkers({ db, heartbeat, pluginWorkerManager, settleNativeHolds, startContinuations }: { db: Db; heartbeat: ReturnType<typeof heartbeatService>;
  pluginWorkerManager: PluginWorkerManager; settleNativeHolds?: boolean; startContinuations?: () => boolean }, stopJobsRun = () => true) {
  const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { console.error(error); } }), run = () => true;
  const lifecycle = startAgentLifecycle(db, createLifecycleDriver(db, pluginWorkerManager), stopJobsRun);
  lifecycle.setWake(work.register(DELIVERY_QUEUES.agentLifecycle, agentLifecycleDeliveryTask(lifecycle)).wake);
  await Promise.all([registerEnvironmentCleanupWork(db, work, { canRun: run, sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) }),
    registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
    heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run),
    heartbeat.registerRunDispatchWork(work, run), heartbeat.registerScheduledRetryCancellationWork(work, run),
    heartbeat.registerNativeWorkspaceFinalizationWork(work, run), heartbeat.registerNativeEnvironmentSettlementWork(work, run),
    heartbeat.registerNativeResultCommitWork(work, run), heartbeat.registerUnsafeWorkspaceExportWork(work, run),
    heartbeat.registerCancelledWorkspacePreservationWork(work, run), heartbeat.registerRetainedNativeSessionCleanupWork(work, run),
    heartbeat.registerNativeRunProjectionWork(work, run), heartbeat.registerNativeRecoveryNoticeWork(work, run),
    ...(settleNativeHolds ? [
      heartbeat.registerNativeStatusReassessmentWork(work, run),
      registerExecutionControlWork(work, [{ queue: DELIVERY_QUEUES.executionDisposition, run: () => settleUnrecoverableExecutions(db),
        next: executionControlSchedule(db).disposition }], run),
    ] : []),
    heartbeat.registerActiveRunSilenceWork(work, run), heartbeat.registerNativePendingEffectWork(work, run),
    // It starts the turn that the check of assigned work has only recorded.
    registerExecutionControlWork(work, [{ queue: DELIVERY_QUEUES.executionContinuation, run: async () => startContinuations?.() === false ? undefined : deliverReconciledExecutions(db, heartbeat.wakeup),
      next: executionControlSchedule(db).continuation }], run)].map(pass => pass.ready));
  return async () => { await lifecycle.stop(); await work.stop(); };
}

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
