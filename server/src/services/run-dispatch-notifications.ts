import { notifyAgentRecovery, notifyCompanyRecovery, notifyIssueRecovery, notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { serverRunLimit } from "./heartbeat/server-run-limit.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

export type QueuedRunAgentScope = { companyId: string; agentId?: string };
/** `everyTask` re-checks every task of the company; see IssueRecoveryScope. */
export type RunDispatchScope = QueuedRunAgentScope & { issueId?: string | null; runId?: string | null; leaseId?: string; everyTask?: boolean };

export async function notifyQueuedRunDispatch(transaction: object, scope?: RunDispatchScope) {
  // Release and cleanup can unblock another agent on the same workspace.
  // Merely saving a queued run (agent only) does not open a gate.
  if (scope?.runId || scope?.issueId || scope?.leaseId) {
    const stallGate = { runId: scope.runId ?? undefined, issueId: scope.issueId ?? undefined, leaseId: scope.leaseId };
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.activeRecoveryActions,
      JSON.stringify({ companyId: scope.companyId, stallGate }));
  }
  await signalQueuedDispatch(transaction, scope);
}

async function signalQueuedDispatch(transaction: object, scope?: RunDispatchScope) {
  const unlimited = serverRunLimit() === null;
  if (crossProcessWorkEnabled() && unlimited && scope && !scope.everyTask && (scope.agentId || scope.runId)) {
    const hint = scope.agentId ? { companyId: scope.companyId, agentId: scope.agentId } : { companyId: scope.companyId, runId: scope.runId };
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch, JSON.stringify(hint));
    return;
  }
  // Coalesce company-wide scans; a freed server slot can wake any company.
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch,
    scope && unlimited ? JSON.stringify({ companyId: scope.companyId }) : "*");
}

/**
 * A newly saved queued run names its agent so a controller claims it at once.
 * Saving a run frees no server run slot, so this holds under a server run
 * limit too: the claim still checks the limit, and a run that does not fit
 * waits for the broad wake that a freed slot sends.
 */
export async function notifyQueuedRunCommitted(transaction: object, scope: { companyId: string; agentId: string }) {
  if (!crossProcessWorkEnabled()) return notifyQueuedRunDispatch(transaction, scope);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch,
    JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId }));
}

export async function notifyRunDispatch(transaction: object, scope?: RunDispatchScope) {
  if (scope?.issueId || scope?.runId) await notifyIssueGraphRecovery(transaction, scope);
  else await notifyIssueRecovery(transaction, scope ? { companyId: scope.companyId, everyTask: scope.everyTask } : undefined);
  await notifyDispatchQueues(transaction, scope);
}

export async function notifyAgentConfigurationDispatch(transaction: object, scope: QueuedRunAgentScope) {
  await notifyCompanyRecovery(transaction, scope.companyId, scope.agentId ? { agentId: scope.agentId } : undefined);
  await notifyDispatchQueues(transaction, { companyId: scope.companyId });
}

/** An agent status change re-checks that agent's tasks, not the whole company. */
export async function notifyAgentStatusDispatch(transaction: object, scope: { companyId: string; agentId: string; becameInvokable?: boolean }) {
  await notifyAgentRecovery(transaction, scope);
  await notifyDispatchQueues(transaction, scope);
}

async function notifyDispatchQueues(transaction: object, scope?: RunDispatchScope) {
  const hint = scope ? JSON.stringify({ companyId: scope.companyId }) : "*";
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.nativeProcessSessions, hint);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.executionReplacement, hint);
  await signalQueuedDispatch(transaction, scope);
}

/** Only a retry row or deadline change needs to re-read the saved retry schedule. */
export async function notifyScheduledRetryDispatch(transaction: object, scope?: RunDispatchScope) {
  await notifyRunDispatch(transaction, scope);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.scheduledRetryDispatch);
}
