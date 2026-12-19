import { and, asc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { githubReviewRequestOrder } from "./review-check-state.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";

type Scope = { companyId: string; endpointId: string };
type Entry = Scope & { id: string; dueAt: number };

export async function notifyGitHubReviewProjection(tx: object, scope: Scope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify(scope));
}

// The check worker follows only the newest review row of a head. An older row of that head, left queued or
// running when its own check action ended without writing it (cancelled, exhausted, or "assessment owns the
// check"), is never advanced again. It is superseded once a newer row exists and no run of its own is live.
function competingReview(compareOrder: boolean) {
  return sql`(
    exists (
      select 1 from ${chatGitHubReviews} newer
      where newer.company_id = ${chatGitHubReviews.companyId}
        and newer.endpoint_id = ${chatGitHubReviews.endpointId}
        and newer.repository_id = ${chatGitHubReviews.repositoryId}
        and newer.pull_number = ${chatGitHubReviews.pullNumber}
        and newer.head_sha = ${chatGitHubReviews.headSha}
        and newer.id <> ${chatGitHubReviews.id}
        ${compareOrder ? sql`and ${githubReviewRequestOrder("newer")} > ${githubReviewRequestOrder("chat_github_reviews")}` : sql``}
    )
    and not exists (
      select 1 from ${heartbeatRuns} own_run
      where own_run.id = ${chatGitHubReviews.runId}
        and own_run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')
    )
  )`;
}

// Only a webhook review row carries its delivery's UUID; manual and retry rows (run:<run>:<head>) never match here.
function cancelledAsStaleHead() {
  return sql`(${chatGitHubReviews.deliveryId} ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' and (
    select action.id from ${chatActions} action
    where action.company_id = ${chatGitHubReviews.companyId}
      and action.endpoint_id = ${chatGitHubReviews.endpointId}
      and action.kind = 'github_review_check' and action.status = 'cancelled'
      and action.result->>'code' = 'stale_head'
      and action.payload->'event'->>'deliveryId' = (
        select delivery.normalized_event->'githubAutomatic'->'context'->>'deliveryId'
        from ${chatDeliveries} delivery
        where delivery.id = case
          when ${chatGitHubReviews.deliveryId} ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
          then ${chatGitHubReviews.deliveryId}::uuid end
          and delivery.endpoint_id = ${chatGitHubReviews.endpointId}
      )
    limit 1
  ) is not null)`;
}

function unsettledReview() {
  return and(sql`${chatGitHubReviews.state} in ('queued', 'running')`, isNull(chatGitHubReviews.assessment));
}

function pendingProjection(compareRequests = true) {
  return and(unsettledReview(), or(cancelledAsStaleHead(), compareRequests ? competingReview(true) : undefined));
}

export async function repairSupersededGitHubReviews(db: Db, entry?: Entry) {
  // Bulk discovery needs only the company keys. A competitor in one company
  // must not turn on request-history lookups for every other company.
  const scopes = entry ? [entry] : await db.selectDistinct({ companyId: chatGitHubReviews.companyId })
    .from(chatGitHubReviews).where(unsettledReview());
  for (const { companyId } of scopes) {
    const company = eq(chatGitHubReviews.companyId, companyId);
    const compareRequests = !!entry || (await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews)
      .where(and(company, unsettledReview(), competingReview(false))).limit(1)).length > 0;
    // Recheck ownership inside the update, including for a scheduled row.
    await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
      .where(and(company, entry ? eq(chatGitHubReviews.id, entry.id) : undefined, pendingProjection(compareRequests)));
  }
}

export function registerGitHubReviewProjectionWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
) {
  return registerScopedDeadlineWork(coordinator, {
    queue: DELIVERY_QUEUES.chatGitHubReviewProjection,
    decodeScope: (hint: string): Scope | undefined => hint === "*" ? undefined : JSON.parse(hint),
    matches: (entry: Entry, scope?: Scope) => !scope ||
      (entry.companyId === scope.companyId && entry.endpointId === scope.endpointId),
    load: async (scope?: Scope, signal?: AbortSignal) => {
      const entries: Entry[] = [];
      let cursor: string | undefined;
      while (canRun() && !signal?.aborted) {
        const rows = await db.select({ id: chatGitHubReviews.id, companyId: chatGitHubReviews.companyId,
          endpointId: chatGitHubReviews.endpointId }).from(chatGitHubReviews).where(and(pendingProjection(),
          scope ? eq(chatGitHubReviews.companyId, scope.companyId) : undefined,
          scope ? eq(chatGitHubReviews.endpointId, scope.endpointId) : undefined,
          cursor ? gt(chatGitHubReviews.id, cursor) : undefined,
        )).orderBy(asc(chatGitHubReviews.id)).limit(100);
        entries.push(...rows.map(row => ({ ...row, dueAt: 0 })));
        if (rows.length < 100) return entries;
        cursor = rows[rows.length - 1].id;
      }
      throw signal?.reason ?? new Error("GitHub review projection recovery stopped");
    },
    check: async (entry: Entry, signal?: AbortSignal) => {
      if (!canRun() || signal?.aborted) return entry;
      await repairSupersededGitHubReviews(db, entry);
      return null;
    },
  }, canRun);
}
