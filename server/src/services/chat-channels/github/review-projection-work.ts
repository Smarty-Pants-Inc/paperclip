import { and, asc, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import { GITHUB_REVIEW_TERMINAL_RUN_STATUSES, githubReviewStateForRun } from "./review-check-state.js";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";

type Scope = { companyId: string; endpointId: string };
type Entry = Scope & { id: string; dueAt: number };

export async function notifyGitHubReviewProjection(tx: object, scope: Scope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify(scope));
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

const terminalRunStatuses = sql.join(GITHUB_REVIEW_TERMINAL_RUN_STATUSES.map(status => sql`${status}`), sql`, `);

// A row's own run, by whether it has ended. Only the check action of an automatic delivery ever followed a
// run to its end, and only for the newest row of a head; a row made by begin_review on a mention or a manual
// request, a row whose action has finished, or an older row stayed queued or running for good.
function ownRun(ended: boolean) {
  return sql`exists (
    select 1 from ${heartbeatRuns} own_run
    where own_run.id = ${chatGitHubReviews.runId}
      and own_run.status ${ended ? sql`in` : sql`not in`} (${terminalRunStatuses})
  )`;
}

function unassessedOpenReview() {
  return and(sql`${chatGitHubReviews.state} in ('queued', 'running')`, isNull(chatGitHubReviews.assessment));
}

function supersedable() {
  return and(unassessedOpenReview(), or(cancelledAsStaleHead(), supersededByNewerReview()));
}

// A pending row needs a repair now, or follows a live run until it ends.
function pendingProjection() {
  return and(unassessedOpenReview(), or(cancelledAsStaleHead(), supersededByNewerReview(), ownRun(true), ownRun(false)));
}

/** A review row with no assessment whose run has ended is settled as the check worker settles it: a succeeded run
 * that submitted nothing is `incomplete`, any other end is `error`. */
export async function settleGitHubReviewsOfEndedRuns(db: Db, id?: string) {
  const rows = await db.select({ id: chatGitHubReviews.id, runStatus: heartbeatRuns.status })
    .from(chatGitHubReviews).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, chatGitHubReviews.runId))
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, unassessedOpenReview(),
      inArray(heartbeatRuns.status, [...GITHUB_REVIEW_TERMINAL_RUN_STATUSES])));
  for (const row of rows)
    await db.update(chatGitHubReviews).set({ state: githubReviewStateForRun(row.runStatus), updatedAt: new Date() })
      .where(and(eq(chatGitHubReviews.id, row.id), unassessedOpenReview()));
}

export async function repairSupersededGitHubReviews(db: Db, id?: string) {
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, supersedable()));
  await settleGitHubReviewsOfEndedRuns(db, id);
}

// No event tells this worker that a run ended, so a row whose run is still live is looked at again.
const LIVE_RUN_RECHECK_MS = 30_000;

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
    // A reload must not push back a repair that is already due, or the next look at a live run.
    mergeEntry: (pending: Entry, loaded: Entry) => ({ ...loaded, dueAt: Math.min(pending.dueAt, loaded.dueAt) }),
    load: async (scope?: Scope, signal?: AbortSignal) => {
      const entries: Entry[] = [];
      let cursor: string | undefined;
      while (canRun() && !signal?.aborted) {
        const rows = await db.select({ id: chatGitHubReviews.id, companyId: chatGitHubReviews.companyId,
          endpointId: chatGitHubReviews.endpointId, live: sql<boolean>`${ownRun(false)}` })
          .from(chatGitHubReviews).where(and(pendingProjection(),
          scope ? eq(chatGitHubReviews.companyId, scope.companyId) : undefined,
          scope ? eq(chatGitHubReviews.endpointId, scope.endpointId) : undefined,
          cursor ? gt(chatGitHubReviews.id, cursor) : undefined,
        )).orderBy(asc(chatGitHubReviews.id)).limit(100);
        entries.push(...rows.map(({ live, ...row }) => ({ ...row, dueAt: live ? Date.now() + LIVE_RUN_RECHECK_MS : 0 })));
        if (rows.length < 100) return entries;
        cursor = rows[rows.length - 1].id;
      }
      throw signal?.reason ?? new Error("GitHub review projection recovery stopped");
    },
    check: async (entry: Entry, signal?: AbortSignal) => {
      if (!canRun() || signal?.aborted) return entry;
      await repairSupersededGitHubReviews(db, entry.id);
      const [live] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews)
        .where(and(eq(chatGitHubReviews.id, entry.id), unassessedOpenReview(), ownRun(false)));
      return live ? { ...entry, dueAt: Date.now() + LIVE_RUN_RECHECK_MS } : null;
    },
  }, canRun);
}
