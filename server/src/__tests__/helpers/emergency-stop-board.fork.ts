// Both board processes exercise the same company and run-control routes,
// with the fixture's owner already authenticated.
import express from "express";
import type { heartbeatService } from "../../services/heartbeat.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { agentLifecycleDeliveryTask } from "../../modules/agent-lifecycle/index.js";
import { createLifecycleDriver } from "../../services/agent-lifecycle-driver.js";
import { startAgentLifecycle } from "../../services/agent-lifecycle.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../services/delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../../services/environment-cleanup-work.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../../services/workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "../../services/native-runtime/native-finalization-reconciler.js";
import type { Db } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { companyRoutes } from "../../routes/companies.js";

export function emergencyStopBoard(db: Db, companyId: string, owner: string) {
  return express().use(express.json(), (req, _res, next) => {
    req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: false,
      memberships: [{ companyId, principalId: owner, membershipRole: "owner", status: "active" }] } as never;
    next();
  }).use("/api/companies", companyRoutes(db)).use("/api", agentRoutes(db)).use(errorHandler);
}

// Both the in-process and the restartable server run the same real workers.
export async function emergencyWorkers(t: {
  db: Db; heartbeat: ReturnType<typeof heartbeatService>; pluginWorkerManager: PluginWorkerManager;
}, work: ReturnType<typeof createDeliveryWorkCoordinator>) {
  const run = () => true, { heartbeat } = t;
  const lifecycle = startAgentLifecycle(t.db, createLifecycleDriver(t.db, t.pluginWorkerManager), run);
  lifecycle.setWake(work.register(DELIVERY_QUEUES.agentLifecycle, agentLifecycleDeliveryTask(lifecycle)).wake);
  const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
    sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) }),
    registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
    registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
    heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
    heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
    heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
    heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
  await Promise.all(passes.map(pass => pass.ready));
  return async () => {
    await lifecycle.stop();
    await Promise.all(passes.map(pass => pass.stop()));
  };
}
