import { notifyAgentRecovery, notifyCompanyRecovery, notifyIssueRecovery, notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { serverRunLimit } from "./heartbeat/server-run-limit.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

export type QueuedRunAgentScope = { companyId: string; agentId?: string };
/** `everyTask` re-checks every task of the company; see IssueRecoveryScope. */
export type RunDispatchScope = QueuedRunAgentScope & { issueId?: string | null; runId?: string | null; everyTask?: boolean };

export async function notifyQueuedRunDispatch(transaction: object, scope?: RunDispatchScope) {
  // Fork: the server-wide running-runs limit is read at runtime from instance settings (server-run-limit.ts), with the environment value as its default.
  const unlimited = (await serverRunLimit(transaction)) === null;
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
  await notifyQueuedRunDispatch(transaction, scope);
}

/** Only a retry row or deadline change needs to re-read the saved retry schedule. */
export async function notifyScheduledRetryDispatch(transaction: object, scope?: RunDispatchScope) {
  await notifyRunDispatch(transaction, scope);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.scheduledRetryDispatch);
}
