import { notifyLiveRunRecovery, notifyLiveResourceRecovery } from "./live-run-recovery-notifications.js";
import { notifyAttentionRetentionWork, notifyIssueAttentionRetentionWork } from "./retention-work-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { notifyRunDispatch } from "./run-dispatch-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { agentWakeupRequests, issueRecoveryActions, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { executionBlockerPredicate } from "./execution-blocker.js";
import { isPersonOwnWake } from "./person-own-wake.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, type DeliveryQueue } from "./delivery-work-notifications.js";

export type ExecutionWorkScope = { companyId: string; agentId?: string; runId?: string; issueId?: string };

async function notifyExecutionAttentionRetention(transaction: object, scope: ExecutionWorkScope) {
  if (scope.issueId || scope.runId) await notifyIssueAttentionRetentionWork(transaction, { companyId: scope.companyId, issueId: scope.issueId, runId: scope.runId });
  else await notifyAttentionRetentionWork(transaction, scope);
}

export async function notifyExecutionRunWork(transaction: object, scope?: ExecutionWorkScope) {
  if (scope) {
    await notifyExecutionAttentionRetention(transaction, scope);
    await notifyRunDispatch(transaction, scope);
    await notifyStatusCardIssueChange(transaction, scope.companyId);
    await notifyDeferredExecutionEligibility(transaction, scope);
    await notifyLiveRunRecovery(transaction, scope);
    await notifyLiveResourceRecovery(transaction, scope);
    await notifyRoutineExecutionStatus(transaction, scope.issueId, scope.companyId);
  }
  for (const queue of [DELIVERY_QUEUES.executionStatus, DELIVERY_QUEUES.executionFinalization,
    DELIVERY_QUEUES.executionReplacement, DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.issueMonitors,
    DELIVERY_QUEUES.remoteWorkspaceSnapshots]) {
    await notifyDeliveryWork(transaction, queue);
  }
}

/** Register with the saved person receipt, under the issue lock. A saved
 * Retry/message can make a held execution eligible for the disposition owner;
 * receipt re-admission does not run that pass. Re-arm only this task's effective
 * blockers: a prior not_applicable check with no deadline otherwise stays
 * excluded even after a signal. This grants no eligibility, hold-clearance or
 * replay authority. Do not call on receipt rechecks. */
export async function notifySavedPersonExecutionDisposition(transaction: object, scope: {
  companyId: string; issueId: string; actorType?: string | null;
  wake?: Pick<typeof agentWakeupRequests.$inferSelect, "id" | "companyId" | "requestedByActorType" | "payload" | "idempotencyKey">;
}) {
  if ((scope.wake?.requestedByActorType ?? scope.actorType) !== "user") return;
  const db = transaction as Pick<Db, "select">;
  const held = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
    executionBlockerPredicate(),
  ));
  // Receipt ownership is task-wide even when the later producer has no hold,
  // or its hold has already settled. One indexed lookup covers every blocker.
  if (!held.length || scope.wake && !await isPersonOwnWake(scope.wake, db)) return;
  // Lazy import avoids adding this producer to the recovery owner's module
  // initialization cycle. Its existing make-due road owns the deadline write.
  const { expediteFreshContinuationChecks } = await import("./fresh-continuation-fallback.js");
  await expediteFreshContinuationChecks(transaction as Db, {
    companyId: scope.companyId, issueId: scope.issueId, actionIds: held.map(action => action.id),
  });
}

export function writeExecutionControl<T>(
  db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  queue: DeliveryQueue | readonly DeliveryQueue[],
  write: (tx: Db) => PromiseLike<T>,
  scope: ExecutionWorkScope | undefined,
): Promise<T> {
  return db.transaction(async transaction => {
    await notifyRunDispatch(transaction, scope);
    if (scope) {
      await notifyStatusCardIssueChange(transaction, scope.companyId);
      await notifyExecutionAttentionRetention(transaction, scope);
      await notifyRoutineExecutionStatus(transaction, scope.issueId, scope.companyId);
      await notifyDeferredExecutionEligibility(transaction, scope);
      await notifyLiveRunRecovery(transaction, scope);
      await notifyLiveResourceRecovery(transaction, scope);
    }
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.issueMonitors);
    for (const topic of typeof queue === "string" ? [queue] : queue) await notifyDeliveryWork(transaction, topic);
    return write(transaction as unknown as Db);
  });
}
