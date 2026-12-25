import { and, asc, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import {
  agentWakeupRequests,
  chatActions,
  chatDeliveries,
  chatEndpointResources,
  chatEndpoints,
  chatGitHubConfigurations,
  chatGitHubReviews,
  heartbeatRuns,
  type Db,
} from "@paperclipai/db";
import { isUuidLike, type GitHubReviewEventContext } from "@paperclipai/shared";
import { HttpError } from "../../../errors.js";
import { githubBotRepositoryClient, type GitHubBotRepositoryRequest } from "../../chat-github-client.js";
import { githubAutomaticAdmission, githubAutomaticReviewEvent, githubPreviousAssessment } from "../../chat-github-events.js";
import { effectiveGitHubReviewPolicy } from "../../chat-github-review-policy.js";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../delivery-work-notifications.js";
import { canonicalExecutionUuid } from "../../execution-identity.js";
import { FINISHED_RUN_STATUSES } from "./response-run-state.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";

/** One line in the endpoint's activity per review the sweep starts again. */
export const GITHUB_REVIEW_SWEEP_KIND = "github_review_sweep";
/** Set to `true` to turn the review sweep off. It is on by default. */
export const GITHUB_REVIEW_SWEEP_DISABLED_ENV = "PAPERCLIP_GITHUB_REVIEW_SWEEP_DISABLED";
export const GITHUB_REVIEW_SWEEP_INTERVAL_MS = 5 * 60_000;
/**
 * The least time an admitted head with no review waits before the sweep starts
 * one. The sweep starts it on its first visit to the head after that, which a
 * list read over several periods or the endpoint's start limit can make later.
 * Also the least time between two attempts.
 */
export const GITHUB_REVIEW_SWEEP_GRACE_MS = 15 * 60_000;
export const GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS = 3;
/**
 * The result of a claim whose server stopped between the claim and its start's
 * result. Such an attempt counts as one of the three only when its start reached
 * the review request; ids for the rest stay free up to twice the limit.
 */
export const GITHUB_REVIEW_SWEEP_INTERRUPTED = "start_interrupted";
const GITHUB_REVIEW_SWEEP_ATTEMPT_IDS = GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS * 2;
const GRACE_INTERVAL = `${GITHUB_REVIEW_SWEEP_GRACE_MS} milliseconds`;
/**
 * Reviews the sweep starts per endpoint in any five minutes of database time,
 * over every server sharing the database; the rest wait until fewer were
 * started in the five minutes before.
 */
export const GITHUB_REVIEW_SWEEP_MAX_STARTS = 10;
const GITHUB_REVIEW_SWEEP_CAP_WINDOW = "5 minutes";
/** A head pushed longer ago than this is left alone, however long the sweep has been on. */
const GITHUB_REVIEW_SWEEP_HEAD_AGE = "48 hours";
/**
 * One line per review request on the automatic path, from a delivery or from
 * the sweep. A request is skipped while the other path has a live request for
 * the same head, so the two never ask for two reviews of one head.
 */
export const GITHUB_REVIEW_REQUEST_KIND = "github_review_request";
const SWEEP_DELIVERY_PREFIX = "review-sweep:";
/**
 * The endpoint's one line that keeps, by database time, when a sweep first
 * passed over it. Written once: no restart, other server or off switch moves
 * it. It is a request line that names no head, so nothing takes it for a
 * review, and the idle check of a build from before it reads it as settled.
 */
const GITHUB_REVIEW_SWEEP_FIRST_ON = "review-sweep-first-on";
/** Pages of open pull requests one tick reads per repository; the next tick goes on from there. */
const MAX_PAGES = 10;
const LIVE_RUN_STATUSES = ["queued", "running", "scheduled_retry"] as const;
const PENDING_WAKE_STATUSES = ["queued", "deferred_issue_execution", "claimed"] as const;

type OpenPull = {
  number: number;
  title: string;
  body: string | null;
  draft?: boolean;
  updated_at?: string;
  base: { sha: string; ref: string };
  head: { sha: string; ref: string; repo: { full_name: string } | null };
  user: { id: number | string; login: string; type?: string };
  labels?: Array<{ name: string }>;
};

type Start = (endpoint: EndpointRow, event: GitHubReviewEventContext) => Promise<boolean>;

class GitHubReviewSweepWindowFull extends Error {}

export const githubReviewSweepDisabled = () => process.env[GITHUB_REVIEW_SWEEP_DISABLED_ENV] === "true";

const repositoryPath = (repository: string) => `/repos/${repository.split("/").map(encodeURIComponent).join("/")}`;

/** A run of the task that is live or queued, or a wake or retry the task still waits on. */
export async function taskBusy(db: DbOrTransaction, companyId: string, issueId: string) {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, [...LIVE_RUN_STATUSES]),
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
  )).limit(1);
  if (run) return true;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, [...PENDING_WAKE_STATUSES]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  )).limit(1);
  if (wake) return true;
  const [action] = await db.select({ id: chatActions.id }).from(chatActions).where(and(
    eq(chatActions.companyId, companyId), inArray(chatActions.kind, ["inbound_wakeup", "failed_run_retry"]),
    inArray(chatActions.status, ["issued", "processing"]), sql`${chatActions.payload}->>'issueId' = ${issueId}`,
  )).limit(1);
  return Boolean(action);
}

export function isReassessment(event: GitHubReviewEventContext) {
  return event.event === "edited" || event.event === "reassess";
}

/** Ordinary sweeps use only a bound run or a run since admission. */
export async function reviewRunEnded(db: DbOrTransaction, review: typeof chatGitHubReviews.$inferSelect,
  followWake = isReassessment(review.event)) {
  if (followWake && !review.runId && isUuidLike(review.deliveryId)) {
    const { run } = await reviewWakeState(db, { companyId: review.companyId, id: review.endpointId }, review.deliveryId);
    if (run) return (FINISHED_RUN_STATUSES as readonly string[]).includes(run.status);
  }
  const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, review.companyId),
    review.runId ? eq(heartbeatRuns.id, review.runId) : and(
      or(eq(heartbeatRuns.issueId, review.issueId), eq(heartbeatRuns.nativeIssueId, review.issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${review.issueId}`),
      sql`${heartbeatRuns.createdAt} >= ${review.createdAt.toISOString()}::timestamptz`),
  )).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  return Boolean(run && (FINISHED_RUN_STATUSES as readonly string[]).includes(run.status));
}

/** The delivery ids a head's attempts may take. */
const attemptIds = (prefix: string) => Array.from({ length: GITHUB_REVIEW_SWEEP_ATTEMPT_IDS }, (_, n) => `${prefix}${n + 1}`);

/** Whether a delivery id is one of the sweep's attempts. */
export const githubReviewSweepDelivery = (deliveryId: string) => deliveryId.startsWith(SWEEP_DELIVERY_PREFIX);

/**
 * Every wake of an inbound delivery has ended and none has a run: the request
 * can no longer start one. A wake with a receipt waits while the receipt is
 * queued, deferred or claimed; every other receipt status (skipped for any
 * reason, silent or not, cancelled, failed, completed or coalesced) is an end,
 * unless the receipt joined a retry that has not settled. A wake with no receipt ends
 * when its action failed before one was made (its delivery rejected, its work
 * refused or its receipt in conflict); while it is preparing, issued or
 * processing it has not ended. With no wake yet, the request has not ended.
 * The id is an inbound delivery's; callers check that first.
 */
export async function wakeEndedWithoutRun(db: DbOrTransaction, endpoint: EndpointRow, deliveryId: string, followWake: boolean) {
  const wake = await reviewWakeState(db, endpoint, deliveryId);
  return followWake ? wake.endedWithoutRun : wake.ownWakeEndedWithoutRun;
}

/** A rider need not be the run's primary wake comment. Its own durable
 * receipt names the run, not the time the reviewer read the update. */
export async function reviewWakeState(db: DbOrTransaction, endpoint: Pick<EndpointRow, "companyId" | "id">, deliveryId: string) {
  return (await reviewWakeStates(db, endpoint, [deliveryId]))(deliveryId);
}

/** One read for the pending receipts on a history page or a head. */
export async function reviewWakeStates(db: DbOrTransaction, endpoint: Pick<EndpointRow, "companyId" | "id">, ids: string[]) {
  // Read the rider and its current owner in one snapshot. Failed chat retries
  // release their inputs *after* the parent failure commits. Between those
  // writes the child still belongs to that retry, not to an idle task.
  const parent = alias(agentWakeupRequests, "review_parent_wake");
  const retry = alias(chatActions, "review_parent_retry");
  const owner = canonicalExecutionUuid(sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId'`);
  const joined = eq(agentWakeupRequests.status, "coalesced");
  const wakes = ids.length ? await db.select({ deliveryId: chatActions.deliveryId, action: chatActions.status, receiptId: agentWakeupRequests.id,
    receipt: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
    parentStatus: parent.status, parentRunId: parent.runId,
    settling: sql<boolean>`${retry.status} in ('issued', 'processing') or
      (${retry.status} in ('failed', 'cancelled') and ${retry.payload}->>'taskRetryIntentId' is not null
       and ${retry.result}->>'taskRetryInputReconciled' is distinct from 'true')`,
    steering: sql<boolean>`${agentWakeupRequests.payload}->'githubSteering' is not null`,
    run: { id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode, finishedAt: heartbeatRuns.finishedAt } })
    .from(chatActions).leftJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, chatActions.companyId),
      eq(agentWakeupRequests.id, chatActions.id)))
    .leftJoin(parent, and(joined, eq(parent.id, owner), eq(parent.companyId, chatActions.companyId),
      eq(parent.agentId, agentWakeupRequests.agentId)))
    .leftJoin(retry, and(joined, eq(retry.id, owner), eq(retry.kind, "failed_run_retry"),
      eq(retry.companyId, chatActions.companyId), eq(retry.endpointId, chatActions.endpointId)))
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, chatActions.companyId),
      eq(heartbeatRuns.agentId, agentWakeupRequests.agentId), eq(heartbeatRuns.id, sql`coalesce(${agentWakeupRequests.runId}, ${parent.runId})`)))
    .where(and(eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
      inArray(chatActions.deliveryId, ids), eq(chatActions.kind, "inbound_wakeup")))
    .orderBy(desc(chatActions.createdAt), desc(chatActions.id)) : [];
  const byDelivery = new Map<string, typeof wakes>();
  for (const wake of wakes) {
    if (!wake.deliveryId) continue;
    const group = byDelivery.get(wake.deliveryId) ?? [];
    group.push(wake);
    byDelivery.set(wake.deliveryId, group);
  }
  return (deliveryId: string) => {
    const rows = byDelivery.get(deliveryId) ?? [];
    const linked = rows.find(wake => wake.run);
    const retryPending = rows.some(wake => !wake.runId && !wake.parentRunId &&
      (wake.settling || (PENDING_WAKE_STATUSES as readonly string[]).includes(wake.parentStatus!)));
    const ownWakeEndedWithoutRun = rows.length > 0 && rows.every(wake => wake.receiptId
      ? !wake.runId && !(PENDING_WAKE_STATUSES as readonly string[]).includes(wake.receipt!)
      : wake.action === "failed");
    const endedWithoutRun = ownWakeEndedWithoutRun && !retryPending && !rows.some(wake => wake.parentRunId);
    return { ownWakeEndedWithoutRun, endedWithoutRun, retryPending, run: linked?.run ?? undefined,
      steering: rows.some(wake => wake.steering) };
  };
}

/**
 * A request still owns its head: it has no assessment, and its review is
 * still to run, running or waited on. An ordinary claim without a review
 * expires after the grace period even if its delivery is still open.
 * A review keyed by its inbound delivery's id whose wakes all ended with no run
 * can no longer start one, so it holds the head only while its task has other
 * work live or waiting. A review keyed by a run (a retry or manual row,
 * run:<run>:<head>) has no inbound wake: its run decides, as for any review.
 */
async function reviewRequestLive(db: DbOrTransaction, endpoint: EndpointRow,
  request: { payload: Record<string, unknown>; fresh: boolean }, admittingMarker: boolean) {
  const deliveryId = String(request.payload.deliveryId);
  const reviews = await db.select().from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.companyId, endpoint.companyId), eq(chatGitHubReviews.endpointId, endpoint.id),
    sql`${chatGitHubReviews.event}->>'deliveryId' = ${deliveryId}`,
  )).orderBy(asc(chatGitHubReviews.createdAt), asc(chatGitHubReviews.id));
  if (reviews.some(review => review.assessment)) return false;
  const latest = reviews.at(-1);
  if (latest) {
    const followWake = admittingMarker || isReassessment(latest.event);
    if (isUuidLike(latest.deliveryId) && await wakeEndedWithoutRun(db, endpoint, latest.deliveryId, followWake))
      return taskBusy(db, endpoint.companyId, latest.issueId);
    return !await reviewRunEnded(db, latest, followWake) || await taskBusy(db, endpoint.companyId, latest.issueId);
  }
  const [delivery] = await db.select({ state: chatDeliveries.state }).from(chatDeliveries).where(and(
    eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.endpointId, endpoint.id),
    sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${deliveryId}`,
  )).limit(1);
  if (delivery && ["filtered", "failed"].includes(delivery.state)) return false;
  return request.fresh;
}

/** The requests for this head from the other path: deliveries for a sweep attempt, the sweep for a delivery. */
export async function otherPathRequestLive(db: DbOrTransaction, endpoint: EndpointRow, event: GitHubReviewEventContext) {
  // Only a conflict involving an author request outlasts the ordinary grace period.
  const context = sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'`;
  const [open] = await db.select({ id: chatDeliveries.id }).from(chatDeliveries).where(and(
    eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.endpointId, endpoint.id),
    inArray(chatDeliveries.state, ["received", "retry", "processing"]),
    isReassessment(event) ? undefined : sql`${context}->>'event' in ('edited', 'reassess')`,
    sql`${context}->>'repositoryId' = ${event.repositoryId} and ${context}->>'pullNumber' = ${String(event.pullNumber)}
      and ${context}->>'headSha' = ${event.headSha}`,
    sql`(${context}->>'deliveryId' like ${SWEEP_DELIVERY_PREFIX + "%"}) <> ${githubReviewSweepDelivery(event.deliveryId)}`,
  )).limit(1);
  if (open) return true;
  const requests = await db.select({ payload: chatActions.payload,
    // Made within the grace period, by database time.
    fresh: sql<boolean>`${chatActions.createdAt} > clock_timestamp() - ${`${GITHUB_REVIEW_SWEEP_GRACE_MS} milliseconds`}::interval`,
  }).from(chatActions).where(and(
    eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
    eq(chatActions.kind, GITHUB_REVIEW_REQUEST_KIND),
    sql`${chatActions.payload}->>'repositoryId' = ${event.repositoryId}`,
    sql`${chatActions.payload}->>'pullNumber' = ${String(event.pullNumber)}`,
    sql`${chatActions.payload}->>'headSha' = ${event.headSha}`,
    sql`(${chatActions.payload}->>'sweep')::boolean is distinct from ${githubReviewSweepDelivery(event.deliveryId)}`,
  )).orderBy(desc(chatActions.createdAt)).limit(GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS + 10);
  for (const request of requests) if (await reviewRequestLive(db, endpoint, request, event.event === "reassess")) return true;
  return false;
}

/**
 * Takes the head for an admitted review request on the automatic path, the
 * one a `pull_request` delivery and the sweep share. False, with nothing
 * recorded, when the other path holds a live request for the same head: a
 * delivery staged or redelivered while the sweep's review runs, or a sweep
 * attempt while a delivery's review is on its way. One lock per head makes
 * the check and the record one step across servers.
 */
export async function claimGitHubReviewRequest(db: Db, endpoint: EndpointRow, event: GitHubReviewEventContext) {
  return db.transaction(async tx => {
    const head = `github-review-request:${endpoint.id}:${event.repositoryId}:${event.pullNumber}:${event.headSha}`;
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${head}, 0))`);
    if (await otherPathRequestLive(tx, endpoint, event)) return false;
    await tx.insert(chatActions).values({
      companyId: endpoint.companyId, endpointId: endpoint.id, kind: GITHUB_REVIEW_REQUEST_KIND,
      providerActionId: `github-review-request:${event.deliveryId}`, status: "processed",
      payload: { repositoryId: event.repositoryId, pullNumber: event.pullNumber, headSha: event.headSha,
        deliveryId: event.deliveryId, sweep: githubReviewSweepDelivery(event.deliveryId) },
    }).onConflictDoNothing();
    return true;
  });
}

/**
 * A review starts only from a `pull_request` delivery. When a delivery is
 * refused and the pull request becomes eligible with no new event, when a
 * delivery is lost, or when an admitted review's run ends with no assessment,
 * nothing looks at that head again. This sweep reads each enabled repository's
 * open pull requests and sends an admitted head with no review down the path
 * a `synchronize` delivery takes, at most three times per head. It leaves alone
 * every head pushed before its first pass over the endpoint or over 48 hours ago.
 */
export function githubReviewSweep(db: Db, options: {
  fetchImpl: typeof fetch;
  start: Start;
  recoveryPending: (db: Db, endpoint: EndpointRow, review: typeof chatGitHubReviews.$inferSelect) => Promise<boolean>;
}) {
  /** When this process first saw each admitted head. After a restart a head's grace begins again. */
  const firstSeen = new Map<string, number>();
  /**
   * Each repository's pass over its open pull requests: the next page to read,
   * and the heads seen so far in this pass. A tick reads at most MAX_PAGES
   * pages from there, going on from page 1 when a pass ends, so a repository
   * with more pages is read in turn over several ticks and no page is left out.
   */
  const passes = new Map<string, { page: number; heads: Set<string> }>();

  async function listOpenPulls(request: GitHubBotRepositoryRequest, repository: string, scope: string) {
    const path = `${repositoryPath(repository)}/pulls`;
    let pass = passes.get(scope) ?? { page: 1, heads: new Set<string>() };
    passes.set(scope, pass);
    const start = pass.page;
    let wrapped = false;
    const pulls = new Map<number, OpenPull>();
    for (let read = 0; read < MAX_PAGES; read++) {
      // Each page at most once per tick.
      if (wrapped && pass.page >= start) break;
      const batch = await request<OpenPull[]>(`${path}?state=open&per_page=100&page=${pass.page}`);
      for (const pull of batch) {
        pulls.set(pull.number, pull);
        pass.heads.add(`${scope}${pull.number}:${pull.head.sha.toLowerCase()}:`);
      }
      if (batch.length === 100) { pass.page++; continue; }
      // The pass has read every page: forget heads it did not see, so the map
      // stays as small as the open pull requests, and start the next pass.
      const seen = pass.heads;
      for (const key of firstSeen.keys()) if (key.startsWith(scope) && !seen.has(key)) firstSeen.delete(key);
      pass = { page: 1, heads: new Set<string>() };
      passes.set(scope, pass);
      if (start === 1) break;
      wrapped = true;
    }
    return [...pulls.values()];
  }

  /**
   * Only a head pushed after this moment is swept: the later of the sweep's
   * first pass over the endpoint and 48 hours ago, both by database time. The
   * first pass is recorded here, once.
   */
  async function headCutoff(endpoint: EndpointRow) {
    const providerActionId = `github-review-request:${GITHUB_REVIEW_SWEEP_FIRST_ON}`;
    const read = async () => (await db.select({
      at: sql<Date>`greatest(${chatActions.createdAt}, clock_timestamp() - ${GITHUB_REVIEW_SWEEP_HEAD_AGE}::interval)`.mapWith(chatActions.createdAt),
    }).from(chatActions).where(and(eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
      eq(chatActions.providerActionId, providerActionId))))[0]?.at.getTime();
    const known = await read();
    if (known !== undefined) return known;
    await db.insert(chatActions).values({ companyId: endpoint.companyId, endpointId: endpoint.id,
      kind: GITHUB_REVIEW_REQUEST_KIND, providerActionId, status: "processed", payload: { deliveryId: GITHUB_REVIEW_SWEEP_FIRST_ON },
      createdAt: sql`clock_timestamp()`, updatedAt: sql`clock_timestamp()` }).onConflictDoNothing();
    return (await read())!;
  }

  /**
   * When the head was last pushed, by GitHub's clock, from the activity of its
   * branch, newest first. Read on every visit and never remembered: a branch
   * can leave a head and be pushed back to it between two visits, and that push
   * is a new one. A commit's own dates do not say it: they come from the clock
   * of whoever made the commit, whenever that was. The branch is in the
   * repository itself: admission refuses a fork's head. Null when the branch's
   * newest 100 lines do not name the head: its push lies further back.
   */
  async function pushedAt(request: GitHubBotRepositoryRequest, repository: string, head: OpenPull["head"]) {
    const activity = await request<Array<{ after: string; timestamp: string }>>(
      `${repositoryPath(repository)}/activity?ref=${encodeURIComponent(`refs/heads/${head.ref}`)}&per_page=100`);
    const push = activity.find(row => row.after === head.sha);
    if (!push) return null;
    const at = Date.parse(push.timestamp);
    if (!Number.isFinite(at)) throw new Error(`GitHub gives no time for the push of ${repository}@${head.sha}`);
    return at;
  }

  /** The endpoint's first delivery for this head, from its review rows and its review checks. */
  async function firstDeliveryAt(endpoint: EndpointRow, event: GitHubReviewEventContext) {
    const [review] = await db.select({ at: chatGitHubReviews.createdAt }).from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.endpointId, endpoint.id), eq(chatGitHubReviews.repositoryId, event.repositoryId),
      eq(chatGitHubReviews.pullNumber, event.pullNumber), eq(chatGitHubReviews.headSha, event.headSha),
    )).orderBy(asc(chatGitHubReviews.createdAt)).limit(1);
    const [check] = await db.select({ at: chatActions.createdAt }).from(chatActions).where(and(
      eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
      eq(chatActions.kind, "github_review_check"),
      sql`${chatActions.payload}->'event'->>'repositoryId' = ${event.repositoryId}`,
      sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(event.pullNumber)}`,
      sql`${chatActions.payload}->'event'->>'headSha' = ${event.headSha}`,
    )).orderBy(asc(chatActions.createdAt)).limit(1);
    const times = [review?.at, check?.at].flatMap(at => at ? [at.getTime()] : []);
    return times.length ? Math.min(...times) : null;
  }

  /** What the sweep does with one admitted head: why it starts a review, or nothing. */
  async function decide(endpoint: EndpointRow, event: GitHubReviewEventContext, now: number) {
    if (await githubPreviousAssessment(db, endpoint, event.repositoryId, event.pullNumber, event.headSha)) return null;
    const prefix = `${SWEEP_DELIVERY_PREFIX}${event.repositoryId}:${event.pullNumber}:${event.headSha}:`;
    const attempts = await db.select({ providerActionId: chatActions.providerActionId, result: chatActions.result,
      // Claimed less than the grace period ago, by database time.
      recent: sql<boolean>`${chatActions.createdAt} > clock_timestamp() - ${GRACE_INTERVAL}::interval`,
    }).from(chatActions).where(and(
      eq(chatActions.endpointId, endpoint.id), eq(chatActions.companyId, endpoint.companyId),
      inArray(chatActions.providerActionId, attemptIds(prefix)), eq(chatActions.kind, GITHUB_REVIEW_SWEEP_KIND),
    ));
    // The least time between two attempts counts from the last claim, by database time.
    if (attempts.some(row => row.recent)) return null;
    // An attempt a stopped server cut short before its review request is not one of the three.
    const counted = attempts.filter(row =>
      !(row.result?.code === GITHUB_REVIEW_SWEEP_INTERRUPTED && row.result?.started === false)).length;
    if (counted >= GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS || attempts.length >= GITHUB_REVIEW_SWEEP_ATTEMPT_IDS) return null;
    const attempt = { attempt: counted + 1, prefix,
      id: Math.max(0, ...attempts.map(row => Number(row.providerActionId.slice(prefix.length)) || 0)) + 1 };
    const reviews = await db.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.companyId, endpoint.companyId), eq(chatGitHubReviews.endpointId, endpoint.id),
      eq(chatGitHubReviews.repositoryId, event.repositoryId), eq(chatGitHubReviews.pullNumber, event.pullNumber),
      eq(chatGitHubReviews.headSha, event.headSha),
    )).orderBy(asc(chatGitHubReviews.createdAt), asc(chatGitHubReviews.id));
    if (reviews.some(review => review.assessment)) return null;
    for (const issueId of new Set(reviews.map(review => review.issueId)))
      if (await taskBusy(db, endpoint.companyId, issueId)) return null;
    // A delivery's review request for this head is still on its way.
    if (await otherPathRequestLive(db, endpoint, { ...event, deliveryId: prefix })) return null;
    const latest = reviews.at(-1);
    if (latest && isReassessment(latest.event) && await options.recoveryPending(db, endpoint, latest)) return null;
    if (latest && await reviewRunEnded(db, latest)) return { reason: "run_ended" as const, ...attempt };
    const key = `${endpoint.id}:${prefix}`;
    const seen = firstSeen.get(key) ?? Math.min(now, await firstDeliveryAt(endpoint, event) ?? now);
    firstSeen.set(key, seen);
    if (now - seen < GITHUB_REVIEW_SWEEP_GRACE_MS) return null;
    return { reason: "no_review_started" as const, ...attempt };
  }

  /**
   * The attempt's claim, in one transaction with the endpoint's start count:
   * the claims of the five minutes of database time before this one, read
   * when the claim is made. Null when another tick or server holds the
   * attempt, or claimed this head less than the grace period ago; throws
   * GitHubReviewSweepWindowFull, keeping no claim, when the endpoint already
   * started GITHUB_REVIEW_SWEEP_MAX_STARTS in that time.
   */
  async function claimAttempt(endpoint: EndpointRow, event: GitHubReviewEventContext, prefix: string, payload: Record<string, unknown>) {
    return db.transaction(async tx => {
      // One claim at a time per endpoint, so the count and the claim are one step across servers.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`github-review-sweep:${endpoint.id}`}, 0))`);
      // The least time between two attempts of this head, read again under the lock, by database time.
      const [spaced] = await tx.select({ id: chatActions.id }).from(chatActions).where(and(
        eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
        eq(chatActions.kind, GITHUB_REVIEW_SWEEP_KIND), inArray(chatActions.providerActionId, attemptIds(prefix)),
        sql`${chatActions.createdAt} > clock_timestamp() - ${GRACE_INTERVAL}::interval`,
      )).limit(1);
      if (spaced) return null;
      const [claim] = await tx.insert(chatActions).values({
        companyId: endpoint.companyId, endpointId: endpoint.id, kind: GITHUB_REVIEW_SWEEP_KIND,
        providerActionId: event.deliveryId, status: "processed", payload,
        createdAt: sql`clock_timestamp()`, updatedAt: sql`clock_timestamp()`,
      }).onConflictDoNothing().returning({ id: chatActions.id, createdAt: chatActions.createdAt });
      if (!claim) return null;
      const [recent] = await tx.select({ count: sql<number>`count(*)::int` }).from(chatActions).where(and(
        eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
        eq(chatActions.kind, GITHUB_REVIEW_SWEEP_KIND), ne(chatActions.id, claim.id),
        sql`${chatActions.createdAt} > ${claim.createdAt.toISOString()}::timestamptz - ${GITHUB_REVIEW_SWEEP_CAP_WINDOW}::interval`,
      ));
      if ((recent?.count ?? 0) >= GITHUB_REVIEW_SWEEP_MAX_STARTS) throw new GitHubReviewSweepWindowFull();
      return claim;
    });
  }

  async function sweepRepository(endpoint: EndpointRow, resource: typeof chatEndpointResources.$inferSelect,
    repositoryId: string, now: number, cutoff: number, canRun: () => boolean, failures: unknown[]) {
    let request: GitHubBotRepositoryRequest;
    try {
      request = await githubBotRepositoryClient(db, endpoint.companyId, endpoint.id, repositoryId, options.fetchImpl);
    } catch (error) {
      // A connection that cannot mint a token has no reviews to start either.
      if (error instanceof HttpError && error.status === 409) return { started: 0, windowFull: false };
      throw error;
    }
    const pulls = await listOpenPulls(request, resource.providerResourceId, `${endpoint.id}:review-sweep:${repositoryId}:`);
    let started = 0;
    for (const pull of pulls) {
      if (!canRun()) break;
      // Nothing was pushed to a pull request since its last update, so an old one needs no further read.
      if (!(Date.parse(pull.updated_at ?? "") > cutoff)) continue;
      // The event a `synchronize` delivery would carry for the pull request as it is now.
      const event = githubAutomaticReviewEvent({ action: "synchronize", repository: { id: repositoryId,
        full_name: resource.providerResourceId }, sender: pull.user, pull_request: { ...pull, draft: pull.draft ?? false } }, "");
      if (!event) continue;
      const admission = await githubAutomaticAdmission(db, endpoint, event);
      // A head the policy refuses is left alone, with no line for it.
      if (!admission?.allowed) continue;
      const decision = await decide(endpoint, event, now);
      if (!decision) continue;
      try {
        // An old head is left alone, with no claim and no line, whatever the reason to start it.
        const at = await pushedAt(request, event.repository, pull.head);
        if (at === null || at <= cutoff) continue;
        // Pushed again since this process first saw it: the grace counts from that push, whose delivery may be on its way.
        if (decision.reason === "no_review_started" && now - at < GITHUB_REVIEW_SWEEP_GRACE_MS) continue;
      } catch (error) {
        // Its push could not be read: this visit leaves the head alone, and the next one reads it again.
        failures.push(error);
        continue;
      }
      event.deliveryId = `${decision.prefix}${decision.id}`;
      // The attempt's id is its claim: two ticks or two servers cannot both take it.
      let claim: Awaited<ReturnType<typeof claimAttempt>>;
      try {
        claim = await claimAttempt(endpoint, event, decision.prefix, { repositoryId, repository: event.repository,
          pullNumber: event.pullNumber, headSha: event.headSha, attempt: decision.attempt, reason: decision.reason,
          sweptAt: now });
      } catch (error) {
        // The endpoint started its most in the last five minutes: the rest waits.
        if (error instanceof GitHubReviewSweepWindowFull) return { started, windowFull: true };
        throw error;
      }
      if (!claim) continue;
      let accepted = false;
      try {
        accepted = await options.start(endpoint, event);
      } catch (error) {
        failures.push(error);
      }
      await db.update(chatActions).set({ result: { started: accepted }, updatedAt: new Date() })
        .where(eq(chatActions.id, claim.id));
      if (accepted) started++;
    }
    return { started, windowFull: false };
  }

  /**
   * A claim gets its result when its start returns. One whose server stopped in
   * between has none; after the grace period it is closed as interrupted,
   * started only when its start reached the review request.
   */
  async function closeInterruptedClaims() {
    await db.update(chatActions).set({
      result: sql`jsonb_build_object('started', exists (select 1 from chat_actions request
        where request.endpoint_id = chat_actions.endpoint_id and request.kind = ${GITHUB_REVIEW_REQUEST_KIND}
          and request.provider_action_id = 'github-review-request:' || chat_actions.provider_action_id),
        'code', ${GITHUB_REVIEW_SWEEP_INTERRUPTED}::text)`,
      updatedAt: new Date(),
    }).where(and(eq(chatActions.kind, GITHUB_REVIEW_SWEEP_KIND), isNull(chatActions.result),
      sql`${chatActions.createdAt} <= clock_timestamp() - ${GRACE_INTERVAL}::interval`));
  }

  /** One period: every enabled repository of every GitHub endpoint whose review tools are on. */
  async function sweep(now: number, canRun: () => boolean) {
    const endpoints = await db.select({ endpoint: chatEndpoints, configuration: chatGitHubConfigurations.configuration })
      .from(chatEndpoints).innerJoin(chatGitHubConfigurations, and(
        eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
        eq(chatGitHubConfigurations.companyId, chatEndpoints.companyId),
      )).where(and(eq(chatEndpoints.provider, "github"), inArray(chatEndpoints.status, ["active", "verifying"]),
        isNotNull(chatEndpoints.botExternalId)));
    if (endpoints.length) await closeInterruptedClaims();
    let started = 0;
    const failures: unknown[] = [];
    for (const { endpoint, configuration } of endpoints) {
      if (!configuration.toolsEnabled) continue;
      if (!canRun()) break;
      const cutoff = await headCutoff(endpoint);
      const resources = await db.select().from(chatEndpointResources).where(and(
        eq(chatEndpointResources.companyId, endpoint.companyId), eq(chatEndpointResources.endpointId, endpoint.id),
        eq(chatEndpointResources.enabled, true), eq(chatEndpointResources.availability, "available"),
      ));
      for (const resource of resources) {
        if (!canRun()) return { started, endpoints: endpoints.length };
        const repositoryId = String(resource.metadata?.providerRepositoryId ?? "");
        if (!/^[1-9][0-9]*$/.test(repositoryId)) continue;
        if (effectiveGitHubReviewPolicy(configuration, repositoryId).invocation === "mentions_only") continue;
        try {
          const swept = await sweepRepository(endpoint, resource, repositoryId, now, cutoff, canRun, failures);
          started += swept.started;
          // This endpoint started its most in the last five minutes: its other repositories wait too.
          if (swept.windowFull) break;
        } catch (error) {
          failures.push(error);
        }
      }
    }
    if (failures.length) throw new AggregateError(failures, `GitHub review sweep had ${failures.length} failures`);
    return { started, endpoints: endpoints.length };
  }

  async function tick(now = Date.now(), canRun: () => boolean = () => true) {
    if (githubReviewSweepDisabled()) return { started: 0 };
    return { started: (await sweep(now, canRun)).started };
  }

  /** Whether any GitHub endpoint with a review configuration could be swept. */
  async function anyEndpoint() {
    const [row] = await db.select({ id: chatEndpoints.id }).from(chatEndpoints).innerJoin(chatGitHubConfigurations, and(
      eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
      eq(chatGitHubConfigurations.companyId, chatEndpoints.companyId),
    )).where(and(eq(chatEndpoints.provider, "github"), inArray(chatEndpoints.status, ["active", "verifying"]),
      isNotNull(chatEndpoints.botExternalId))).limit(1);
    return Boolean(row);
  }

  /**
   * Periods run only while a GitHub endpoint exists. The first run reads
   * whether one does, and a GitHub endpoint's configuration change, on any
   * server, makes the next run read it again. With none, the sweep sets no
   * timer and reads nothing, so a server with no GitHub channel stays quiet.
   */
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    let armed: boolean | null = null;
    let recheck = false;
    let nextAt: number | null = null;
    return coordinator.register(DELIVERY_QUEUES.chatGitHubReviewSweep, {
      retryMs: GITHUB_REVIEW_SWEEP_INTERVAL_MS,
      pausePassiveMaintenance: true,
      onSettled: () => { recheck = true; },
      run: async (signal) => {
        if (githubReviewSweepDisabled()) return;
        if (armed === null || recheck) {
          recheck = false;
          armed = await anyEndpoint();
          // The first period starts one interval after the sweep finds an endpoint, like every later one.
          nextAt = armed ? nextAt ?? Date.now() + GITHUB_REVIEW_SWEEP_INTERVAL_MS : null;
        }
        if (!armed || nextAt === null || Date.now() < nextAt) return;
        nextAt = Date.now() + GITHUB_REVIEW_SWEEP_INTERVAL_MS;
        const swept = await sweep(Date.now(), () => canRun() && !signal.aborted);
        if (!swept.endpoints) { armed = false; nextAt = null; }
      },
      hasPending: async () => false,
      nextRunAt: () => githubReviewSweepDisabled() || !armed ? null : nextAt,
    });
  }

  return { tick, register };
}
