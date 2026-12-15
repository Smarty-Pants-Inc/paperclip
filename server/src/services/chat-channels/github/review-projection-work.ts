import { and, asc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../../scoped-deadline-work.js";
import { endedGitHubReviewAwaitingTask, endedGitHubReviewCondition, settleEndedGitHubReviews } from "./review-run-settlement.js";

/** How long, and how often, a settleable row held only by live work on its task is re-checked. */
const SETTLE_RECHECK_MS = 60_000;
const SETTLE_RECHECK_FOR_MS = 30 * 60_000;

/** `settle` scopes only settle rows that nothing will write again (review-run-settlement.ts), for one endpoint, one
 * task or one run's task; they never run the supersede repair. */
type Scope = { companyId: string; endpointId?: string; issueId?: string; runId?: string; settle?: true };
type Entry = { companyId: string; endpointId: string; issueId: string; id: string; dueAt: number; settleOnly: boolean; firstSeenAt: number };

export async function notifyGitHubReviewProjection(tx: object, scope: { companyId: string; endpointId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify(scope));
}

/** A review whose check already ended is settled once its own run, or the last live work on its task, ends. */
export async function notifyGitHubReviewSettlement(tx: object,
  scope: { companyId: string; endpointId?: string; issueId?: string | null; runId?: string | null }) {
  if (!scope.endpointId && !scope.issueId && !scope.runId) return;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewProjection, JSON.stringify({ companyId: scope.companyId,
    ...(scope.endpointId ? { endpointId: scope.endpointId } : {}), ...(scope.issueId ? { issueId: scope.issueId } : {}),
    ...(!scope.issueId && scope.runId ? { runId: scope.runId } : {}), settle: true }));
}

function runTask(runId: string) {
  return sql`${chatGitHubReviews.issueId}::text in (select bound.id from heartbeat_runs scoped_run
    cross join lateral (values (scoped_run.native_issue_id::text), (scoped_run.issue_id::text),
      (scoped_run.context_snapshot->>'issueId'), (scoped_run.context_snapshot->>'taskId')) bound(id)
    where scoped_run.id = ${runId}::uuid and bound.id is not null)`;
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
  return or(and(
    sql`${chatGitHubReviews.state} in ('queued', 'running')`,
    isNull(chatGitHubReviews.assessment),
    or(cancelledAsStaleHead(), supersededByNewerReview()),
  ), endedGitHubReviewCondition());
}

export async function repairSupersededGitHubReviews(db: Db, id?: string) {
  await db.update(chatGitHubReviews).set({ state: "superseded", updatedAt: new Date() })
    .where(and(id ? eq(chatGitHubReviews.id, id) : undefined, sql`${chatGitHubReviews.state} in ('queued', 'running')`,
      isNull(chatGitHubReviews.assessment), or(cancelledAsStaleHead(), supersededByNewerReview())));
  // Then a row nothing will write again (its check ended, its own run ended): settled locally, the person told.
  await settleEndedGitHubReviews(db, id ? { id } : {});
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
      (entry.companyId === scope.companyId && (!scope.endpointId || entry.endpointId === scope.endpointId)
        && (!scope.issueId || entry.issueId === scope.issueId) && (!scope.settle || entry.settleOnly)),
    load: async (scope?: Scope, signal?: AbortSignal) => {
      const entries: Entry[] = [];
      let cursor: string | undefined;
      while (canRun() && !signal?.aborted) {
        const rows = await db.select({ id: chatGitHubReviews.id, companyId: chatGitHubReviews.companyId,
          endpointId: chatGitHubReviews.endpointId, issueId: chatGitHubReviews.issueId }).from(chatGitHubReviews).where(and(
          scope?.settle ? endedGitHubReviewAwaitingTask() : pendingProjection(),
          scope ? eq(chatGitHubReviews.companyId, scope.companyId) : undefined,
          scope?.endpointId ? eq(chatGitHubReviews.endpointId, scope.endpointId) : undefined,
          scope?.issueId ? eq(chatGitHubReviews.issueId, scope.issueId) : undefined,
          scope?.runId ? runTask(scope.runId) : undefined,
          cursor ? gt(chatGitHubReviews.id, cursor) : undefined,
        )).orderBy(asc(chatGitHubReviews.id)).limit(100);
        entries.push(...rows.map(row => ({ ...row, dueAt: 0, settleOnly: scope?.settle === true, firstSeenAt: Date.now() })));
        if (rows.length < 100) return entries;
        cursor = rows[rows.length - 1].id;
      }
      throw signal?.reason ?? new Error("GitHub review projection recovery stopped");
    },
    check: async (entry: Entry, signal?: AbortSignal) => {
      if (!canRun() || signal?.aborted) return entry;
      if (!entry.settleOnly) { await repairSupersededGitHubReviews(db, entry.id); return null; }
      if (await settleEndedGitHubReviews(db, { id: entry.id })) return null;
      // Held only by live work on its task (a run's end and its wake's settlement are separate commits): look again
      // shortly, for a bounded time; a later run or wake milestone of the task wakes it as well.
      const [waiting] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews)
        .where(and(eq(chatGitHubReviews.id, entry.id), endedGitHubReviewAwaitingTask()));
      if (!waiting || Date.now() - entry.firstSeenAt > SETTLE_RECHECK_FOR_MS) return null;
      return { ...entry, dueAt: Date.now() + SETTLE_RECHECK_MS };
    },
  }, canRun);
}
