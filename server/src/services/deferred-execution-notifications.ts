import { agents, agentWakeupRequests, companies, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

export type DeferredExecutionScope = { companyId: string; requestId?: string };
export type DeferredReceiptRecoveryOptions = {
  companyId?: string;
  requestId?: string;
  onError?: (error: unknown) => void;
  onDeferredDeadline?: (at: number) => void;
};

const ASSIGNMENT_WAKE_REASON = "issue_assigned";
/** A person's request the dispatch gate parked behind another agent's recovery hold (its hold id). Such a receipt is
 * re-admitted only through ordinary admission by the resolved-hold resumer, whatever its later wait reason. */
export const PARKED_BEHIND_RECOVERY_HOLD_KEY = "parkedBehindRecoveryHoldId";

export const assignmentWakePayloadSql =
  sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' = ${ASSIGNMENT_WAKE_REASON}`;

export function isAssignmentWakePayload(payload: Record<string, unknown> | null | undefined): boolean {
  const context = payload?._paperclipWakeContext;
  return context !== null && typeof context === "object" && !Array.isArray(context)
    && (context as Record<string, unknown>).wakeReason === ASSIGNMENT_WAKE_REASON;
}

const NATIVE_REVIEW_REPAIR_KEY_PREFIX = "native-review:";
const NATIVE_REVIEW_REPAIR_KEY_SUFFIX = ":repair";
export const nativeReviewRepairKey = (interactionId: string) =>
  `${NATIVE_REVIEW_REPAIR_KEY_PREFIX}${interactionId}${NATIVE_REVIEW_REPAIR_KEY_SUFFIX}`;

const nativeReviewInteractionIdSql = sql`${agentWakeupRequests.payload}->>'nativeReviewInteractionId'`;
export const nativeReviewRepairIntentSql = sql<boolean>`coalesce(
  ${agentWakeupRequests.requestedByActorType} = 'system'
  and ${agentWakeupRequests.requestedByActorId} = 'native-status-committer'
  and ${agentWakeupRequests.source} = 'automation'
  and ${agentWakeupRequests.triggerDetail} = 'system'
  and ${agentWakeupRequests.reason} = 'native_completion_review'
  and ${nativeReviewInteractionIdSql} = ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeReviewInteractionId}'
  and ${agentWakeupRequests.idempotencyKey} = ${NATIVE_REVIEW_REPAIR_KEY_PREFIX} || (${nativeReviewInteractionIdSql}) || ${NATIVE_REVIEW_REPAIR_KEY_SUFFIX}, false)`;

/** The repair waits out the company pause, and its tail: a resumed company flips active before
 * the reviewer's own lifecycle is ready again (paused while pausing, paused or resuming). */
export const nativeStatusWakeNotHeldByCompanyPauseSql = sql`not (${nativeReviewRepairIntentSql} and (exists (
  select 1 from ${companies} where ${companies.id} = ${agentWakeupRequests.companyId} and ${companies.status} = 'paused'
) or exists (select 1 from ${agents} where ${agents.id} = ${agentWakeupRequests.agentId} and ${agents.status} = 'paused')))`;

function hint(scope: DeferredExecutionScope) {
  return JSON.stringify({ companyId: scope.companyId, requestId: scope.requestId });
}

export async function notifyDeferredExecutionWork(tx: object, scope: DeferredExecutionScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.deferredExecutionReceipts, hint(scope));
}

/** The last gate holding one issue's saved wakes cleared (its run reached a
 * terminal status or released its environment). Hint each saved wake by id: a
 * company hint can wait out the worker's reconstruction interval, which left
 * a delivered-looking task with an unread message. */
export async function notifyDeferredWakesForIssue(tx: object, scope: { companyId: string; issueId: string }) {
  const wakes = await (tx as Pick<Db, "select">).select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
  )).limit(25);
  for (const wake of wakes) await notifyDeferredExecutionWork(tx, { companyId: scope.companyId, requestId: wake.id });
}

export async function notifyNativeStatusWakeWork(tx: object, scope: DeferredExecutionScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeStatusWakeIntents, hint(scope));
}

export async function notifyTaskRetrySettlement(tx: object, scope: DeferredExecutionScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.taskRetryReceiptSettlement, hint(scope));
}

export async function notifyDeferredExecutionEligibility(tx: object, scope?: { companyId: string }) {
  // Only an actual continuation obligation may wake this passive worker.
  // Empty eligibility hints during idle drain must not keep maintenance active.
  const pending = await (tx as Pick<Db, "execute">).execute<{ pendingPreparationContinuation: boolean }>(sql`
    select exists (select 1 from issue_recovery_actions
      where evidence ? 'systemRecovery' and evidence#>>'{systemRecovery,state}' = 'complete'
        and evidence->>'bootstrapPreparationSettledAt' is not null
        and coalesce(evidence->>'bootstrapPreparationContinuation', 'pending') in ('pending', 'deferred')
        ${scope ? sql`and company_id = ${scope.companyId}::uuid` : sql``}
    ) as "pendingPreparationContinuation"`);
  if (pending[0]?.pendingPreparationContinuation === true)
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery, scope ? JSON.stringify({ companyId: scope.companyId }) : "*");
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeProcessSessions, scope ? JSON.stringify({ companyId: scope.companyId }) : "*");
  if (scope) {
    await notifyDeferredExecutionWork(tx, scope);
    await notifyNativeStatusWakeWork(tx, scope);
  } else {
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.deferredExecutionReceipts, "*");
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeStatusWakeIntents, "*");
  }
}
