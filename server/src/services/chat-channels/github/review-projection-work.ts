import { and, asc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";
import type { ProjectionScope } from "./review-projection-notifications.js";
import { checkEndedAt, ownRunLive, quietTask, settleEndedGitHubReview, unresolvedReview } from "./review-run-settlement.js";
export { notifyGitHubReviewProjection } from "./review-projection-notifications.js";

type Entry = { id: string; companyId: string; endpointId: string; issueId: string; dueAt: number; repair: boolean };

function scopeCondition(scope: ProjectionScope) {
  if (!scope.settle) return eq(chatGitHubReviews.endpointId, scope.endpointId);
  if ("deliveryId" in scope) {
    return sql`${chatGitHubReviews.issueId} in (select r.issue_id from chat_github_reviews r
      where r.company_id = ${scope.companyId} and r.endpoint_id = ${scope.endpointId}
        and r.event->>'deliveryId' = ${scope.deliveryId})`;
  }
  if (scope.issueId) return eq(chatGitHubReviews.issueId, scope.issueId);
  return sql`(${chatGitHubReviews.runId} = ${scope.runId}::uuid or ${chatGitHubReviews.issueId}::text in (
    select bound.id from heartbeat_runs r cross join lateral (values (r.native_issue_id::text), (r.issue_id::text),
      (r.context_snapshot->>'issueId'), (r.context_snapshot->>'taskId')) bound(id)
    where r.company_id = ${scope.companyId} and r.id = ${scope.runId}::uuid and bound.id is not null))`;
}

// The check worker follows only the newest review row of a head. An older row of that head, left queued or
// running when its own check action ended without writing it (cancelled, exhausted, or "assessment owns the
// check"), is never advanced again. It is superseded once a newer row exists and no run of its own is live.
function supersededByNewerReview() {
  return sql`(
    exists (
      select 1 from ${chatGitHubReviews} newer
      where newer.endpoint_id = ${chatGitHubReviews.endpointId}
        and newer.repository_id = ${chatGitHubReviews.repositoryId}
        and newer.pull_number = ${chatGitHubReviews.pullNumber}
        and newer.head_sha = ${chatGitHubReviews.headSha}
        and (newer.created_at, newer.id) > (${chatGitHubReviews.createdAt}, ${chatGitHubReviews.id})
    )
    and not ${ownRunLive()} and ${quietTask()}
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

function superseded() {
  return or(cancelledAsStaleHead(), supersededByNewerReview())!;
}

async function repairSuperseded(db: Db, id?: string) {
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, unresolvedReview(), superseded()));
}

/** The projection's own repair: the guarded supersede, then the settlement of rows nothing will write again. */
export async function settleGitHubReviewProjection(db: Db, id?: string) {
  await repairSuperseded(db, id);
  let cursor: string | undefined;
  for (;;) {
    const rows = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
      id ? eq(chatGitHubReviews.id, id) : undefined, cursor ? gt(chatGitHubReviews.id, cursor) : undefined,
      unresolvedReview(), sql`${checkEndedAt()} is not null`, quietTask(),
    )).orderBy(asc(chatGitHubReviews.id)).limit(100);
    for (const row of rows) await settleEndedGitHubReview(db, row.id);
    if (rows.length < 100) return;
    cursor = rows[rows.length - 1].id;
  }
}

/* The check service's stale-review repair (its processPending and publication maintenance), unchanged from
 * upstream. The projection work below runs its own guarded repair and settlement instead. */
// The check worker follows only the newest review row of a head. An older row of that head, left queued or
// running when its own check action ended without writing it (cancelled, exhausted, or "assessment owns the
// check"), is never advanced again. It is superseded once a newer row exists and no run of its own is live.
function upstreamSupersededByNewerReview() {
  return sql`(
    exists (
      select 1 from ${chatGitHubReviews} newer
      where newer.endpoint_id = ${chatGitHubReviews.endpointId}
        and newer.repository_id = ${chatGitHubReviews.repositoryId}
        and newer.pull_number = ${chatGitHubReviews.pullNumber}
        and newer.head_sha = ${chatGitHubReviews.headSha}
        and (newer.created_at, newer.id) > (${chatGitHubReviews.createdAt}, ${chatGitHubReviews.id})
    )
    and not exists (
      select 1 from ${heartbeatRuns} own_run
      where own_run.id = ${chatGitHubReviews.runId}
        and own_run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')
    )
  )`;
}

// Only a webhook review row carries its delivery's UUID; manual and retry rows (run:<run>:<head>) never match here.
function upstreamCancelledAsStaleHead() {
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

function upstreamPendingProjection() {
  return and(
    sql`${chatGitHubReviews.state} in ('queued', 'running')`,
    isNull(chatGitHubReviews.assessment),
    or(upstreamCancelledAsStaleHead(), upstreamSupersededByNewerReview()),
  );
}

export async function repairSupersededGitHubReviews(db: Db, id?: string) {
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, upstreamPendingProjection()));
}

// Run completion and wake receipt settlement can be separate commits. Only bridge that gap for a concrete
// held review. Fixed slots from the terminal check preserve both the next deadline and the total budget
// across scope refreshes and restarts. Events can still settle after the last slot.
function nextRecheck(endedAt: number) {
  const elapsed = Math.max(0, Date.now() - endedAt);
  if (elapsed >= 1_800_000) return null;
  return endedAt + (Math.floor(elapsed / 60_000) + 1) * 60_000;
}

export function registerGitHubReviewProjectionWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
) {
  return registerScopedDeadlineWork(coordinator, {
    queue: DELIVERY_QUEUES.chatGitHubReviewProjection,
    decodeScope: (hint: string): ProjectionScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
    // Run and event hints resolve their tasks in SQL. They may refresh returned ids but cannot evict
    // unseen entries: an unrelated run in the same company says nothing about their deadlines.
    matches: (entry: Entry, scope?: ProjectionScope) => !scope || (entry.companyId === scope.companyId &&
      (scope.settle ? !entry.repair && "issueId" in scope && entry.issueId === scope.issueId : entry.endpointId === scope.endpointId)),
    mergeEntry: (pending, loaded) => ({ ...loaded, repair: pending.repair || loaded.repair,
      dueAt: Math.min(pending.dueAt, loaded.dueAt) }),
    load: async (scope?: ProjectionScope, signal?: AbortSignal) => {
      const entries: Entry[] = [];
      let cursor: string | undefined;
      while (canRun() && !signal?.aborted) {
        const rows = await db.select({ id: chatGitHubReviews.id, companyId: chatGitHubReviews.companyId,
          endpointId: chatGitHubReviews.endpointId, issueId: chatGitHubReviews.issueId,
          repair: scope?.settle ? sql<boolean>`false` : superseded(), endedAt: checkEndedAt(),
          // Keep outer review columns qualified inside the correlated subqueries. Drizzle strips the
          // qualifiers on top-level column chunks in a single-table SELECT list.
          quiet: sql<boolean>`(${quietTask()})`,
        }).from(chatGitHubReviews).where(and(unresolvedReview(),
          scope ? eq(chatGitHubReviews.companyId, scope.companyId) : undefined,
          scope ? scopeCondition(scope) : undefined, cursor ? gt(chatGitHubReviews.id, cursor) : undefined,
        )).orderBy(asc(chatGitHubReviews.id)).limit(100);
        for (const { endedAt, quiet, repair, ...row } of rows) {
          if (!repair && endedAt === null) continue;
          const dueAt = !repair && !quiet && endedAt !== null ? nextRecheck(endedAt) : 0;
          if (dueAt !== null) entries.push({ ...row, dueAt, repair: Boolean(repair) });
        }
        if (rows.length < 100) return entries;
        cursor = rows[rows.length - 1].id;
      }
      throw signal?.reason ?? new Error("GitHub review projection recovery stopped");
    },
    check: async (entry: Entry, signal?: AbortSignal) => {
      if (!canRun() || signal?.aborted) return entry;
      if (entry.repair) await repairSuperseded(db, entry.id);
      if (!canRun() || signal?.aborted) return entry;
      const heldSince = await settleEndedGitHubReview(db, entry.id);
      const dueAt = heldSince === null ? null : nextRecheck(heldSince);
      return dueAt === null ? null : { ...entry, repair: false, dueAt };
    },
  }, canRun);
}
