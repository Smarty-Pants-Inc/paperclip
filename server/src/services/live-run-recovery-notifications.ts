import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

export type LiveRunRecoveryScope = { companyId: string; runId?: string; issueId?: string; agentId?: string };

export async function notifyActiveRunSilence(tx: object, scope?: LiveRunRecoveryScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.activeRunSilence, scope
    ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId, issueId: scope.issueId }) : "*");
}

export async function notifyActiveExecutionRecovery(tx: object, scope: { companyId: string; runId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.activeExecutionRecovery,
    JSON.stringify({ companyId: scope.companyId, runId: scope.runId }));
}

export function liveRunRecoveryHints(scope?: LiveRunRecoveryScope) {
  const hint = scope ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId }) : "*";
  return [
    [DELIVERY_QUEUES.nativeProcessSessions, hint],
    [DELIVERY_QUEUES.nativeQuestionCancellations, hint],
    [DELIVERY_QUEUES.activeExecutionRecovery, hint],
    [DELIVERY_QUEUES.settledNativeProcesses, hint],
    [DELIVERY_QUEUES.strandedAgentStatus, scope ? JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId }) : "*"],
    [DELIVERY_QUEUES.activeRunSilence, scope ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId, issueId: scope.issueId }) : "*"],
  ] as const;
}

export async function notifyLiveRunRecovery(tx: object, scope?: LiveRunRecoveryScope) {
  for (const [queue, hint] of liveRunRecoveryHints(scope)) await notifyDeliveryWork(tx, queue, hint);
}

export type LiveResourceRecoveryScope = { companyId: string; runId?: string; leaseId?: string };

export async function notifyLiveResourceRecovery(tx: object, scope?: LiveResourceRecoveryScope) {
  const hint = scope ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId, leaseId: scope.leaseId }) : "*";
  for (const queue of [DELIVERY_QUEUES.orphanActiveLeases, DELIVERY_QUEUES.legacyShutdownSettlement])
    await notifyDeliveryWork(tx, queue, hint);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.settledNativeProcesses, scope
    ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId }) : "*");
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.strandedAgentStatus, scope
    ? JSON.stringify({ companyId: scope.companyId }) : "*");
}

export async function notifyStrandedAgentStatus(tx: object, scope: { companyId: string; agentId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.strandedAgentStatus,
    JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId }));
}
