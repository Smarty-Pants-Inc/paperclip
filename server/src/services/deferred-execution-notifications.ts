import { agents, agentWakeupRequests, companies, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { canonicalExecutionUuid } from "./execution-identity.js";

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

/** A retry inherits the original system dispatch, not a reason code. UNION
 * terminates even on a circular link. A different owner, person's wake or
 * mixed turn cannot use the notice's permission to reply through a dependency. */
export async function isStopRelayDelivery(db: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string;
}, ancestorId?: string) {
  const w = agentWakeupRequests;
  const member = sql`r.company_id = ${input.companyId} and r.issue_id = ${input.issueId} and r.agent_id = ${input.agentId}
    and receipt.company_id = r.company_id and receipt.agent_id = r.agent_id and receipt.run_id = r.id
    and receipt.requested_by_actor_type = 'system'`;
  // Deferred promotion reuses the receipt but does not copy the retry FK.
  const parent = sql`coalesce(r.retry_of_run_id, case when receipt.payload->>'deliveryMode' = 'notice_only'
    then ${canonicalExecutionUuid(sql`receipt.payload->>'noticeSourceRunId'`)} end)`;
  const [intent] = await db.execute(sql`
    with recursive lineage(id, retry_of_run_id) as (
      select r.id, ${parent} from heartbeat_runs r join agent_wakeup_requests receipt on receipt.id = r.wakeup_request_id
      where r.id = ${input.runId} and ${member}
      union
      select r.id, ${parent} from lineage child join heartbeat_runs r on r.id = child.retry_of_run_id
      join agent_wakeup_requests receipt on receipt.id = r.wakeup_request_id where ${member}
    )
    select ${w.id} from lineage base join heartbeat_runs root on root.id = base.id
      join agent_wakeup_requests dispatch on dispatch.id = root.wakeup_request_id
      join ${w} on ${w.id} = ${canonicalExecutionUuid(sql`root.context_snapshot->>'nativeStatusWakeIntentId'`)}
        and ${w.companyId} = root.company_id
    where base.retry_of_run_id is null and ${w.agentId} = root.agent_id
      and ${w.requestedByActorType} = 'system' and ${w.reason} = 'issue_commented' and ${nativeStatusWakeSourceSql}
      and ${w.payload}->>'issueId' = ${input.issueId} and ${relayContext}->'stopRelay' = 'true'::jsonb
      and dispatch.requested_by_actor_id = 'native-status-wake-dispatch:' || ${w.id}::text
      and dispatch.payload->>'deliveryMode' = 'notice_only' and dispatch.payload->>'issueId' = ${input.issueId}
      and dispatch.payload->>'commentId' = ${w.payload}->>'commentId'
      and not exists (select 1 from lineage l join heartbeat_runs turn on turn.id = l.id
        where not (coalesce(turn.context_snapshot->'wakeCommentIds', '[]'::jsonb) <@ jsonb_build_array(${w.payload}->>'commentId'))
          -- A later message can join at the first-turn seal, after checkout.
          or (turn.context_snapshot#>>'{firstTurnQueuedInput,runId}' = turn.id::text
            and coalesce(turn.context_snapshot#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb) <> '[]'::jsonb))
      ${ancestorId ? sql`and exists (select 1 from lineage where id = ${ancestorId})` : sql``}
    limit 1`);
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
