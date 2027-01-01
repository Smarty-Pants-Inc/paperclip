// Fork: automatic review requests that wait, on a queued run or as a saved wake (held-github-review.ts settles them).
import { and, eq, isNull, sql, type SQL } from "drizzle-orm";
import { chatActions, chatDeliveries, heartbeatRuns, type Db } from "@paperclipai/db";
import { githubAutomaticReviewEvent } from "../../chat-github-events.js";
import { notifyQueuedRunCommitted } from "../../run-dispatch-notifications.js";
import { DELIVERY_PROCESSING_STALE_MS } from "../inbound/delivery-ledger.js";
import type { DbOrTransaction } from "../runtime-types.js";

/** Whether this wake is GitHub's own request for a review, not a person's message or mention. */
export const automaticReviewWakeSql = (companyId: SQL, wakeId: SQL) => sql`exists (
  select 1 from ${chatActions} original join ${chatDeliveries} delivery
    on delivery.company_id = original.company_id and delivery.id = original.delivery_id
  where original.company_id = ${companyId} and original.id = ${wakeId}
    and original.kind = 'inbound_wakeup' and delivery.normalized_event ? 'githubAutomatic'
    and not (delivery.normalized_event ? 'githubManual'))`;

export async function isAutomaticReviewWake(tx: Db, companyId: string, wakeId: string) {
  const [row] = await tx.execute<{ automatic: boolean }>(sql`select ${automaticReviewWakeSql(sql`${companyId}`, sql`${wakeId}`)} as automatic`);
  return row?.automatic === true;
}

// GitHub can have our 202 before its push has a wake: the event is read, its delivery waits for its
// place in the conversation, and only then is the wake saved. The first claim of a queued automatic review waits for such
// a push. Each step that can end the wait asks for that claim again.

/** A stranded ingress must not hold dispatch past two delivery takeover periods. */
const ACCEPTED_PUSH_HOLD_MS = 2 * DELIVERY_PROCESSING_STALE_MS;

/** What the saved event says about the pull request, so that a claim need not read the event itself. */
export function acceptedPull(eventType: string, payload: unknown, deliveryId: string): { pull?: { repositoryId: string; pullNumber: number } } {
  const event = eventType === "pull_request" ? githubAutomaticReviewEvent(payload, deliveryId) : null;
  return event ? { pull: { repositoryId: event.repositoryId, pullNumber: event.pullNumber } } : {};
}

/** Whether another push to the same pull request has our 202, but no settled wake yet. */
export async function acceptedPushPending(tx: Db, review: { companyId: string; wakeId: string }) {
  const since = sql`${new Date(Date.now() - ACCEPTED_PUSH_HOLD_MS).toISOString()}::timestamptz`;
  const pullOf = (delivery: "own" | "push") => sql.raw(`jsonb_build_object('repositoryId', ${delivery}.normalized_event#>'{githubAutomatic,context,repositoryId}',
    'pullNumber', ${delivery}.normalized_event#>'{githubAutomatic,context,pullNumber}')`);
  const [row] = await tx.execute<{ pending: boolean }>(sql`select exists (
      select 1 from ${chatActions} ingress where ingress.kind = 'github_webhook_ingress' and ingress.created_at > ${since}
        and (ingress.status in ('received', 'processing') or (ingress.status = 'failed' and ingress.result->>'retryable' = 'true'))
        and ingress.company_id = own.company_id and ingress.endpoint_id = own.endpoint_id and ingress.payload->'pull' = ${pullOf("own")}
        and ingress.payload->>'deliveryId' is distinct from own.normalized_event#>>'{githubAutomatic,context,deliveryId}'
    ) or exists (
      select 1 from ${chatDeliveries} push where push.endpoint_id = own.endpoint_id and push.state in ('received', 'processing', 'retry')
        and push.created_at > ${since} and push.company_id = own.company_id and push.id <> own.id and ${pullOf("push")} = ${pullOf("own")}
    ) or exists (
      select 1 from ${chatActions} wake join ${chatDeliveries} push on push.company_id = wake.company_id and push.id = wake.delivery_id
      where wake.company_id = own.company_id and wake.payload->>'issueId' = original.payload->>'issueId' and wake.kind = 'inbound_wakeup'
        and wake.status in ('issued', 'processing') and wake.created_at > ${since} and push.endpoint_id = own.endpoint_id
        and push.id <> own.id and ${pullOf("push")} = ${pullOf("own")}
    ) as pending
    from ${chatActions} original join ${chatDeliveries} own on own.company_id = original.company_id and own.id = original.delivery_id
    where original.company_id = ${review.companyId} and original.id = ${review.wakeId} and original.kind = 'inbound_wakeup'
      and own.normalized_event ? 'githubAutomatic' and not (own.normalized_event ? 'githubManual')`);
  return row?.pending; // No row: not an automatic review.
}

/** Call in the transaction that settles a webhook, a delivery or its wake: a review that waited for it is claimed on commit, not by a timer. */
export async function notifyWaitingReviewClaims(tx: DbOrTransaction, settled: { companyId: string; endpointId: string }) {
  const waiting = await tx.selectDistinct({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
    .innerJoin(chatActions, and(eq(chatActions.companyId, heartbeatRuns.companyId), eq(chatActions.id, heartbeatRuns.wakeupRequestId)))
    .innerJoin(chatDeliveries, and(eq(chatDeliveries.companyId, chatActions.companyId), eq(chatDeliveries.id, chatActions.deliveryId)))
    .where(and(eq(heartbeatRuns.companyId, settled.companyId), eq(heartbeatRuns.status, "queued"), isNull(heartbeatRuns.startedAt),
      eq(chatActions.kind, "inbound_wakeup"), eq(chatActions.endpointId, settled.endpointId),
      sql`${chatDeliveries.normalizedEvent} ? 'githubAutomatic'`));
  for (const { agentId } of waiting) await notifyQueuedRunCommitted(tx, { companyId: settled.companyId, agentId });
}
