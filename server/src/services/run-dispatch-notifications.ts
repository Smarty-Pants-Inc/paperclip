import type { Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { notifyAgentRecovery, notifyCompanyRecovery, notifyIssueRecovery, notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { serverRunLimit } from "./heartbeat/server-run-limit.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

export type QueuedRunAgentScope = { companyId: string; agentId?: string };
/** `everyTask` re-checks every task of the company; see IssueRecoveryScope. */
export type RunDispatchScope = QueuedRunAgentScope & { issueId?: string | null; runId?: string | null; everyTask?: boolean };

// A new waiter can shorten a sleeping cleanup worker's deadline. Probe just its task or predecessor,
// not every pending stop in the company, before waking the shared worker.
export async function notifyWaitingSandboxStop(tx: object, scope: {
  companyId: string; issueId?: string | null; runId?: string | null; requestId?: string;
}) {
  const match = isUuidLike(scope.issueId) ? sql`issue_id = ${scope.issueId}::uuid`
    : isUuidLike(scope.runId) ? sql`heartbeat_run_id = ${scope.runId}::uuid`
    : isUuidLike(scope.requestId) ? sql`issue_id = (select ${canonicalExecutionUuid(sql`payload->>'issueId'`)}
        from agent_wakeup_requests where id = ${scope.requestId}::uuid and company_id = ${scope.companyId}::uuid
          and requested_by_actor_type = 'user' and status = 'deferred_issue_execution')` : null;
  if (!match) return;
  const [waiting] = await (tx as Pick<Db, "execute">).execute(sql`select 1 from environment_leases
    where company_id = ${scope.companyId}::uuid and ${match} and status = 'pending_cleanup'
      and metadata#>>'{sandboxStopAndRetain,schema}' = 'paperclip.sandbox-stop-and-retain.v1'
      and not (metadata ? 'nativeWorkspaceExportResume') and metadata->>'pendingCleanupInFlight' = 'false'
      and metadata->>'pendingCleanupRetryCapWarned' = 'false' limit 1`);
  if (waiting) await notifyDeliveryWork(tx, DELIVERY_QUEUES.environmentCleanup);
}

export async function notifyQueuedRunDispatch(transaction: object, scope?: RunDispatchScope) {
  if (scope?.agentId && scope.issueId) await notifyWaitingSandboxStop(transaction, scope);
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
export async function notifyQueuedRunCommitted(transaction: object, scope: { companyId: string; agentId: string; issueId?: string | null }) {
  if (!crossProcessWorkEnabled()) return notifyQueuedRunDispatch(transaction, scope);
  await notifyWaitingSandboxStop(transaction, scope);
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
  if (scope && !(scope.agentId && scope.issueId)) await notifyWaitingSandboxStop(transaction, scope);
  await notifyRunDispatch(transaction, scope);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.scheduledRetryDispatch);
}
