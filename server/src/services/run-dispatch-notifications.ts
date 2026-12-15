import { notifyAgentRecovery, notifyCompanyRecovery, notifyIssueRecovery, notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { serverRunLimit } from "./heartbeat/run-slot-admission.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

export type QueuedRunAgentScope = { companyId: string; agentId?: string };
/** `everyTask` re-checks every task of the company; see IssueRecoveryScope. */
export type RunDispatchScope = QueuedRunAgentScope & { issueId?: string | null; runId?: string | null; everyTask?: boolean };

export async function notifyQueuedRunDispatch(transaction: object, scope?: RunDispatchScope) {
  const unlimited = serverRunLimit() === null;
  if (crossProcessWorkEnabled() && unlimited && scope && !scope.everyTask && (scope.agentId || scope.runId)) {
    const hint = scope.agentId ? { companyId: scope.companyId, agentId: scope.agentId } : { companyId: scope.companyId, runId: scope.runId };
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch, JSON.stringify(hint));
    return;
  }
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch,
    scope && unlimited ? JSON.stringify({ companyId: scope.companyId }) : "*");
}

/**
 * A run left `running` by a write that does not go through writeRunStatus.
 * Under a server run limit that frees a server slot, and maybe a slot of its
 * company, so it asks for the server-wide pass as writeRunStatus does. Without
 * a server limit nothing changes.
 */
export async function notifyRunSlotFreed(transaction: object, scope: { companyId: string }) {
  if (serverRunLimit() === null) return;
  await notifyQueuedRunDispatch(transaction, scope);
}

/**
 * A newly saved queued run names its agent so a controller claims it at once.
 * Saving a run frees no server run slot, so this holds under a server run
 * limit too: the claim still checks the limit, and a run that does not fit
 * waits for the broad wake that a freed slot sends.
 */
export async function notifyQueuedRunCommitted(transaction: object, scope: { companyId: string; agentId: string }) {
  if (!crossProcessWorkEnabled()) return;
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.queuedRunDispatch,
    JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId }));
}

export async function notifyRunDispatch(transaction: object, scope?: RunDispatchScope) {
  if (scope?.issueId || scope?.runId) await notifyIssueGraphRecovery(transaction, scope);
  else await notifyIssueRecovery(transaction, scope ? { companyId: scope.companyId, everyTask: scope.everyTask } : undefined);
  await notifyDispatchQueues(transaction, scope);
}

export async function notifyAgentConfigurationDispatch(transaction: object, scope: { companyId: string }) {
  await notifyCompanyRecovery(transaction, scope.companyId);
  await notifyDispatchQueues(transaction, scope);
}

/** An agent status change re-checks that agent's tasks, not the whole company. */
export async function notifyAgentStatusDispatch(transaction: object, scope: { companyId: string; agentId: string }) {
  await notifyAgentRecovery(transaction, scope);
  await notifyDispatchQueues(transaction, scope);
}

async function notifyDispatchQueues(transaction: object, scope?: RunDispatchScope) {
  const hint = scope ? JSON.stringify({ companyId: scope.companyId }) : "*";
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.nativeProcessSessions, hint);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.executionReplacement, hint);
  await notifyQueuedRunDispatch(transaction, scope);
}

/** Only a retry row or deadline change needs to re-read the saved retry schedule. */
export async function notifyScheduledRetryDispatch(transaction: object, scope?: RunDispatchScope) {
  await notifyRunDispatch(transaction, scope);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.scheduledRetryDispatch);
}
