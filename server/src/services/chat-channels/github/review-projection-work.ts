import { and, asc, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { FINISHED_RUN_STATUSES } from "./response-run-state.js";
import { reviewWakeStates } from "./review-sweep.js";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";

type Scope = { companyId: string; endpointId: string };
type Entry = Scope & { id: string; dueAt: number };

// A correction has no lifecycle check to advance its local history row.
// Resolve the status at read time, without changing a receipt or writing to GitHub.
export async function reviewHistory(db: Db, endpoint: { companyId: string; id: string },
  rows: (typeof chatGitHubReviews.$inferSelect)[]) {
  const pending = rows.filter(row => !row.assessment && (row.state === "running" || row.state === "queued")
    && (row.event?.event === "edited" || row.event?.event === "reassess"));
  if (!pending.length) return rows;
  const wake = await reviewWakeStates(db, endpoint,
    pending.filter(row => !row.runId && isUuidLike(row.deliveryId)).map(row => row.deliveryId));
  const runIds = pending.flatMap(row => row.runId ? [row.runId] : []);
  const bound = runIds.length ? await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, endpoint.companyId), inArray(heartbeatRuns.id, runIds))) : [];
  const statuses = new Map(bound.map(run => [run.id, run.status]));
  const history = new Map(pending.map(row => {
    const state = wake(row.deliveryId);
    const status = row.runId ? statuses.get(row.runId) : state.run?.status;
    if (status && (FINISHED_RUN_STATUSES as readonly string[]).includes(status))
      return [row.id, status === "succeeded" ? "incomplete" : "error"] as const;
    return [row.id, !row.runId && state.endedWithoutRun ? "error" : row.state] as const;
  }));
  return rows.map(row => ({ ...row, state: history.get(row.id) ?? row.state }));
}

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

function pendingProjection() {
  return and(
    sql`${chatGitHubReviews.state} in ('queued', 'running')`,
    isNull(chatGitHubReviews.assessment),
    or(cancelledAsStaleHead(), supersededByNewerReview()),
  );
}

export async function repairSupersededGitHubReviews(db: Db, id?: string) {
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, pendingProjection()));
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
      await repairSupersededGitHubReviews(db, entry.id);
      return null;
    },
  }, canRun);
}
