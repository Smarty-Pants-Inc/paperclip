import { agents, agentWakeupRequests, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { preDispatchResourceWaitSql } from "./pre-dispatch-execution-evidence.js";

export type DeferredExecutionScope = { companyId: string; requestId?: string; immediate?: boolean };
export type DeferredReceiptRecoveryOptions = {
  companyId?: string;
  requestId?: string;
  onError?: (error: unknown) => void;
  onDeferredDeadline?: (at: number) => void;
};

const ASSIGNMENT_WAKE_REASON = "issue_assigned";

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

/** The child relay also writes a native status outbox, but keeps its own
 * actor. Do not pick up ordinary comment wakes (including old route sends). */
const relayContext = sql`${agentWakeupRequests.payload}->'_paperclipWakeContext'`;
export const nativeStatusWakeSourceSql = sql`(${agentWakeupRequests.requestedByActorId} = 'native-status-committer' or (
  ${agentWakeupRequests.requestedByActorType} = 'system' and ${agentWakeupRequests.requestedByActorId} = 'issue_stop_relay'
  and ${agentWakeupRequests.source} = 'automation' and ${agentWakeupRequests.triggerDetail} = 'system'
  and ${agentWakeupRequests.reason} = 'issue_commented'
  and ${relayContext}->>'source' = 'native_status_decision' and ${relayContext}->'stopRelay' = 'true'::jsonb
  and ${relayContext}->>'issueId' = ${agentWakeupRequests.payload}->>'issueId'
  and ${relayContext}->>'wakeCommentId' = ${agentWakeupRequests.payload}->>'commentId'
  and ${agentWakeupRequests.idempotencyKey} = 'issue-stop-relay:' || case
    when ${relayContext}->'dependencyStop' = 'true'::jsonb then 'comment:' || (${agentWakeupRequests.payload}->>'commentId')
    when ${relayContext}->>'childStatus' in ('blocked', 'cancelled') then (${relayContext}->>'childIssueId') || ':' || (${relayContext}->>'childStatus')
  end || ':parent:' || (${agentWakeupRequests.payload}->>'issueId')
))`;

/** A pure notice cannot lift a board block. Re-read the actual run and its
 * dispatch: neither a supplied intent id nor a mixed comment turn suffices. */
export async function isStopRelayDelivery(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string;
}) {
  const context = heartbeatRuns.contextSnapshot;
  const w = agentWakeupRequests;
  const read = (id: string) => db.select({ id: heartbeatRuns.id, wakeId: heartbeatRuns.wakeupRequestId,
    intentId: sql<string>`${context}->>'nativeStatusWakeIntentId'`, commentId: sql<string>`${context}->>'wakeCommentId'`,
    reason: sql<string>`${context}->>'wakeReason'`, parent: heartbeatRuns.retryOfRunId,
    resourceRetry: sql<boolean>`${w.requestedByActorType} = 'system' and ${w.requestedByActorId} is null
      and ${w.source} = 'automation' and ${w.triggerDetail} = 'system'
      and ${w.payload}->>'issueId' = ${input.issueId} and ${w.payload}->>'retryOfRunId' = ${heartbeatRuns.retryOfRunId}::text
      and ${w.payload}->>'retryReason' = ${heartbeatRuns.scheduledRetryReason}
      and exists (select 1 from heartbeat_runs r where r.id = ${heartbeatRuns.retryOfRunId}
        and ${preDispatchResourceWaitSql("r")}
        and ${heartbeatRuns.scheduledRetryReason} = case r.error_code
          when 'ai_connection_pool_exhausted' then 'ai_connection_pool_wait' else r.error_code end)`,
  }).from(heartbeatRuns).innerJoin(w, and(eq(w.id, heartbeatRuns.wakeupRequestId), eq(w.runId, heartbeatRuns.id),
    eq(w.companyId, input.companyId), eq(w.agentId, input.agentId)))
    .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.issueId, input.issueId),
      sql`${context}->'stopRelay' = 'true'::jsonb`,
      // POST /retry joins the scheduled run, leaving its primary wake untouched.
      // Timer acceleration alone has no such person-owned receipt.
      sql`not exists (select 1 from agent_wakeup_requests click where click.company_id = ${w.companyId}
        and click.agent_id = ${w.agentId} and click.run_id = ${heartbeatRuns.id} and click.status = 'coalesced'
        and click.reason = 'task_retry' and click.requested_by_actor_type = 'user'
        and click.payload->>'issueId' = ${input.issueId} and click.payload#>>'{taskRetry,actorId}' = click.requested_by_actor_id
        and click.payload#>>'{taskRetry,sourceRunId}' = ${heartbeatRuns.id}::text
        and click.payload#>'{taskRetry,initiatedBy}' is null)`,
      sql`coalesce(${context}->'wakeCommentIds', '[]'::jsonb) <@ jsonb_build_array(${context}->>'wakeCommentId')`,
      // A later request can join at the first-turn seal, after checkout.
      sql`(${context}#>>'{firstTurnQueuedInput,runId}' is distinct from ${heartbeatRuns.id}::text
        or coalesce(${context}#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb) = '[]'::jsonb)`));
  // A resource gate replaces the dispatch with a new system receipt. Follow
  // only those proved links, keeping one comment and one intent throughout.
  let [run] = await read(input.runId);
  const seen = new Set<string>();
  while (run?.parent) {
    if (!run.resourceRetry || seen.has(run.parent)) return false;
    seen.add(run.id);
    const [parent] = await read(run.parent);
    if (!parent || parent.intentId !== run.intentId || parent.commentId !== run.commentId) return false;
    run = parent;
  }
  if (!run?.wakeId || run.reason !== "issue_commented" || !run.intentId || !isUuidLike(run.intentId) || !run.commentId) return false;
  const [intent] = await db.select({ id: w.id }).from(w).where(and(
    eq(w.id, run.intentId), eq(w.companyId, input.companyId), eq(w.agentId, input.agentId), eq(w.requestedByActorType, "system"),
    eq(w.reason, "issue_commented"), nativeStatusWakeSourceSql,
    sql`${w.payload}->>'issueId' = ${input.issueId} and ${relayContext}->'stopRelay' = 'true'::jsonb`,
    sql`${w.payload}->>'commentId' = ${run.commentId}`,
    sql`exists (select 1 from agent_wakeup_requests dispatch where dispatch.id = ${run.wakeId}
      and dispatch.company_id = ${w.companyId} and dispatch.agent_id = ${w.agentId} and dispatch.run_id = ${run.id}
      and dispatch.requested_by_actor_type = 'system' and dispatch.requested_by_actor_id = 'native-status-wake-dispatch:' || ${w.id}::text
      and dispatch.payload->>'issueId' = ${input.issueId} and dispatch.payload->>'commentId' = ${w.payload}->>'commentId')`,
  )).limit(1);
  return Boolean(intent);
}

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
  return JSON.stringify({
    companyId: scope.companyId,
    requestId: scope.requestId,
    ...(scope.immediate ? { immediate: true } : {}),
  });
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
  for (const wake of wakes) await notifyDeferredExecutionWork(tx, { companyId: scope.companyId, requestId: wake.id, immediate: true });
}

export async function notifyNativeStatusWakeWork(tx: object, scope: DeferredExecutionScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeStatusWakeIntents, hint(scope));
}

export async function notifyTaskRetrySettlement(tx: object, scope: DeferredExecutionScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.taskRetryReceiptSettlement, hint(scope));
}

const PENDING_PREPARATION_CONTINUATION_NEGATIVE_TTL_MS = 10_000;
const MAX_NEGATIVE_CACHE_ENTRIES = 512;
const emptyPreparationContinuationUntil = new Map<string, number>();

export function invalidatePendingPreparationContinuationCache(companyId?: string) {
  if (!companyId) {
    emptyPreparationContinuationUntil.clear();
    return;
  }
  emptyPreparationContinuationUntil.delete(companyId);
  emptyPreparationContinuationUntil.delete("*");
}

export async function notifyDeferredExecutionEligibility(tx: object, scope?: { companyId: string }) {
  // Only an actual continuation obligation may wake this passive worker.
  // Empty eligibility hints during idle drain must not keep maintenance active.
  // Avoid scanning issue_recovery_actions on every hot write when a company
  // recently had no pending interrupted-preparation continuations.
  const cacheKey = scope?.companyId ?? "*";
  const now = Date.now();
  const cachedEmptyUntil = emptyPreparationContinuationUntil.get(cacheKey);
  if (cachedEmptyUntil === undefined || now >= cachedEmptyUntil) {
    const pending = await (tx as Pick<Db, "execute">).execute<{ pendingPreparationContinuation: boolean }>(sql`
      select exists (select 1 from issue_recovery_actions
        where evidence ? 'systemRecovery' and evidence#>>'{systemRecovery,state}' = 'complete'
          and evidence->>'bootstrapPreparationSettledAt' is not null
          and coalesce(evidence->>'bootstrapPreparationContinuation', 'pending') in ('pending', 'deferred')
          ${scope ? sql`and company_id = ${scope.companyId}::uuid` : sql``}
      ) as "pendingPreparationContinuation"`);
    if (pending[0]?.pendingPreparationContinuation === true) {
      emptyPreparationContinuationUntil.delete(cacheKey);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery, scope ? JSON.stringify({ companyId: scope.companyId }) : "*");
    } else {
      if (emptyPreparationContinuationUntil.size >= MAX_NEGATIVE_CACHE_ENTRIES) {
        emptyPreparationContinuationUntil.clear();
      }
      emptyPreparationContinuationUntil.set(cacheKey, now + PENDING_PREPARATION_CONTINUATION_NEGATIVE_TTL_MS);
    }
  }
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeProcessSessions, scope ? JSON.stringify({ companyId: scope.companyId }) : "*");
  if (scope) {
    await notifyDeferredExecutionWork(tx, scope);
    await notifyNativeStatusWakeWork(tx, scope);
  } else {
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.deferredExecutionReceipts, "*");
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeStatusWakeIntents, "*");
  }
}
