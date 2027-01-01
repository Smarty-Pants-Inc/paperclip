import { and, asc, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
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
import { githubReviewRun, githubReviewRunState, runsOfReview } from "./review-check-state.js";
import { FINISHED_RUN_STATUSES } from "./response-run-state.js";
import type { DbOrTransaction, DbTransaction, EndpointRow } from "../runtime-types.js";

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
 * the sweep. A request is skipped while another one for the same head is live,
 * whichever path it came by, so no two ask for two reviews of one head.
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
async function taskBusy(db: DbOrTransaction, companyId: string, issueId: string) {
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

/** The review's own run, or the task's first run after the review was admitted, has ended. */
async function reviewRunEnded(db: DbOrTransaction, review: typeof chatGitHubReviews.$inferSelect) {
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
 * and only a run it names keeps the request going. A wake with no receipt ends
 * when its action failed before one was made (its delivery rejected, its work
 * refused or its receipt in conflict); while it is preparing, issued or
 * processing it has not ended. With no wake yet, the request has not ended.
 * The id is an inbound delivery's; callers check that first.
 */
async function wakeEndedWithoutRun(db: DbOrTransaction, endpoint: EndpointRow, deliveryId: string) {
  const wakes = await db.select({ action: chatActions.status, receiptId: agentWakeupRequests.id,
    receipt: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
    .from(chatActions).leftJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, chatActions.companyId),
      eq(agentWakeupRequests.id, chatActions.id)))
    .where(and(eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
      eq(chatActions.deliveryId, deliveryId), eq(chatActions.kind, "inbound_wakeup")));
  return wakes.length > 0 && wakes.every(wake => wake.receiptId
    ? !wake.runId && !(PENDING_WAKE_STATUSES as readonly string[]).includes(wake.receipt!)
    : wake.action === "failed");
}

/** The message id that a review request's delivery has on the pull request's thread. */
export const githubReviewRequestMessageId = (deliveryId: string) => `pr-event:${deliveryId}`;
export const githubReviewThreadId = (event: Pick<GitHubReviewEventContext, "repository" | "pullNumber">) =>
  `github:${event.repository}:${event.pullNumber}`;

type Review = typeof chatGitHubReviews.$inferSelect;

// Match the exact-head lookup in githubPreviousAssessment, including under the claim lock.
const hasStandingAssessment = (review: Review) => review.state !== "superseded" && review.assessment != null;

/**
 * Work that waits on the task goes on with a review whose run has finished: a
 * wake or an asked-for retry that names one of the review's own runs, or the
 * review's own request, waiting for another run.
 */
async function reviewWaits(db: Db, review: Review, run: { id: string }) {
  const { companyId, issueId } = review;
  const wakes = await db.select({ payload: agentWakeupRequests.payload, runId: agentWakeupRequests.runId,
    own: sql<boolean>`exists (select 1 from chat_actions request where request.id = ${agentWakeupRequests.id}
      and request.company_id = ${companyId} and request.kind = 'inbound_wakeup' and request.delivery_id::text = ${review.deliveryId})`,
  }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, [...PENDING_WAKE_STATUSES]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  ));
  const retries = await db.select({ payload: chatActions.payload }).from(chatActions).where(and(
    eq(chatActions.companyId, companyId), eq(chatActions.kind, "failed_run_retry"),
    inArray(chatActions.status, ["issued", "processing"]), sql`${chatActions.payload}->>'issueId' = ${issueId}`,
  ));
  // Dispatch can end the run and return its request at the same instant. A pending
  // request with no run or a different run still owns this review.
  if (wakes.some(wake => wake.own && wake.runId !== run.id)) return true;
  if (!wakes.length && !retries.length) return false;
  const runs = [run.id, ...(await runsOfReview(db, companyId, issueId, run.id)).map(one => one.id)];
  return [...wakes, ...retries].some(({ payload }) => {
    const text = JSON.stringify(payload);
    return runs.some(id => text.includes(id));
  });
}

/**
 * A review can no longer be assessed. Its own run decides, by the rule its
 * check goes by: a live retry, a retry still being decided and a continuation
 * on another model keep it, as does work that waits to go on with it. Other
 * work on the same task, such as a person's message there, does not.
 * A review with no run of its own yet ends when its request's wakes all ended
 * with no run, or a later run of its task ended, and the task has nothing live
 * or waiting. A review keyed by a run (a retry or manual row, run:<run>:<head>)
 * has no inbound wake. The check's worker supersedes the review of a head the
 * pull request has left; if the pull request comes back to it, that is a new request.
 */
async function reviewEnded(db: Db, endpoint: EndpointRow, review: Review) {
  if (review.state === "superseded") return true;
  const { run } = await githubReviewRun(db, { companyId: endpoint.companyId, endpointId: endpoint.id,
    agentId: endpoint.assignedAgentId, deliveryId: review.event.deliveryId }, review);
  if (run) return (await githubReviewRunState(db, endpoint.companyId, review.issueId, run)).ended && !await reviewWaits(db, review, run);
  return (isUuidLike(review.deliveryId) && await wakeEndedWithoutRun(db, endpoint, review.deliveryId)
    || await reviewRunEnded(db, review)) && !await taskBusy(db, endpoint.companyId, review.issueId);
}

/** Every review of one head, oldest first. */
const reviewsOfHead = (db: DbOrTransaction, endpoint: EndpointRow, event: GitHubReviewEventContext) =>
  db.select().from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.companyId, endpoint.companyId), eq(chatGitHubReviews.endpointId, endpoint.id),
    eq(chatGitHubReviews.repositoryId, event.repositoryId), eq(chatGitHubReviews.pullNumber, event.pullNumber),
    eq(chatGitHubReviews.headSha, event.headSha),
  )).orderBy(asc(chatGitHubReviews.createdAt), asc(chatGitHubReviews.id));

/** The ids of these reviews that have ended. An assessed one has. */
async function endedReviews(db: Db, endpoint: EndpointRow, reviews: Review[]) {
  const ended = new Set<string>();
  for (const review of reviews) if (review.assessment || await reviewEnded(db, endpoint, review)) ended.add(review.id);
  return ended;
}

type HeadHold = { reason: "head_already_assessed" } | { reason: "review_in_progress"; deliveryId: string };

/**
 * What keeps a request from starting a review of its head: the head is
 * assessed, a review of it has not ended (`ended` names those that have), or
 * another request for it is on its way to a review. A request is on its way
 * while its delivery waits or is being processed, and before it has a delivery
 * for the grace period after it was made. One whose delivery was refused or
 * failed holds nothing. The deliveries are read before the reviews, so a
 * request that makes its review in between is seen by that review.
 */
async function headHold(db: DbOrTransaction, endpoint: EndpointRow, event: GitHubReviewEventContext, ended: Set<string>) {
  const requestId = sql<string>`(${chatActions.payload}->>'deliveryId')`;
  const requests = await db.select({ deliveryId: requestId, delivery: chatDeliveries.state,
    // Made within the grace period, by database time.
    fresh: sql<boolean>`${chatActions.createdAt} > clock_timestamp() - ${GRACE_INTERVAL}::interval`,
  }).from(chatActions).leftJoin(chatDeliveries, and(
    eq(chatDeliveries.companyId, chatActions.companyId), eq(chatDeliveries.endpointId, chatActions.endpointId),
    eq(chatDeliveries.providerEventId, sql`${`${githubReviewThreadId(event)}:${githubReviewRequestMessageId("")}`}::text || ${requestId}`),
  )).where(and(
    eq(chatActions.companyId, endpoint.companyId), eq(chatActions.endpointId, endpoint.id),
    eq(chatActions.kind, GITHUB_REVIEW_REQUEST_KIND),
    sql`${chatActions.payload}->>'repositoryId' = ${event.repositoryId}`,
    sql`${chatActions.payload}->>'pullNumber' = ${String(event.pullNumber)}`,
    sql`${chatActions.payload}->>'headSha' = ${event.headSha}`,
    sql`${requestId} <> ${event.deliveryId}`,
  )).orderBy(desc(chatActions.createdAt)).limit(GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS + 10);
  const reviews = (await reviewsOfHead(db, endpoint, event)).filter(review => review.event.deliveryId !== event.deliveryId);
  const hold = (): HeadHold | null => {
    if (reviews.some(hasStandingAssessment)) return { reason: "head_already_assessed" };
    const review = reviews.findLast(row => !ended.has(row.id));
    if (review) return { reason: "review_in_progress", deliveryId: review.event.deliveryId };
    const request = requests.find(row => !reviews.some(one => one.event.deliveryId === row.deliveryId) &&
      (row.delivery ? ["received", "processing", "retry"].includes(row.delivery) : row.fresh));
    return request ? { reason: "review_in_progress", deliveryId: request.deliveryId } : null;
  };
  return { hold: hold(), latest: reviews.at(-1) };
}

/**
 * Takes the head for an admitted review request on the automatic path, the
 * one a `pull_request` delivery and the sweep share: null, with the request
 * recorded and its check made by `start`, or the reason why it starts nothing,
 * with nothing recorded and the check of the live request kept by `keep`. One
 * lock per head makes the look, the record and the check one step across
 * servers. It is the first lock taken, and rows are locked only under it.
 *
 * Whether a review has ended is read before the lock: that takes several reads
 * and asks for the retry-decision lock, which a transaction would keep to its
 * end. Under the lock only a review read as ended counts as ended, so a review
 * made since holds the head.
 */
export async function claimGitHubReviewRequest(db: Db, endpoint: EndpointRow, event: GitHubReviewEventContext, check: {
  start: (tx: DbTransaction, replacesReviewId?: string) => Promise<void>;
  keep: (tx: DbTransaction, deliveryId: string) => Promise<void>;
}): Promise<HeadHold["reason"] | null> {
  const ended = await endedReviews(db, endpoint, await reviewsOfHead(db, endpoint, event));
  return db.transaction(async tx => {
    const head = `github-review-request:${endpoint.id}:${event.repositoryId}:${event.pullNumber}:${event.headSha}`;
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${head}, 0))`);
    const { hold, latest } = await headHold(tx, endpoint, event, ended);
    if (hold) {
      if (hold.reason === "review_in_progress") await check.keep(tx, hold.deliveryId);
      return hold.reason;
    }
    await tx.insert(chatActions).values({
      companyId: endpoint.companyId, endpointId: endpoint.id, kind: GITHUB_REVIEW_REQUEST_KIND,
      providerActionId: `github-review-request:${event.deliveryId}`, status: "processed",
      payload: { repositoryId: event.repositoryId, pullNumber: event.pullNumber, headSha: event.headSha,
        deliveryId: event.deliveryId, sweep: githubReviewSweepDelivery(event.deliveryId) },
    }).onConflictDoNothing();
    await check.start(tx, latest?.id);
    return null;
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
export function githubReviewSweep(db: Db, options: { fetchImpl: typeof fetch; start: Start }) {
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
      eq(chatGitHubReviews.companyId, endpoint.companyId), eq(chatGitHubReviews.endpointId, endpoint.id), eq(chatGitHubReviews.repositoryId, event.repositoryId),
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
    const reviews = await reviewsOfHead(db, endpoint, event);
    if (reviews.some(hasStandingAssessment)) return null;
    for (const issueId of new Set(reviews.map(review => review.issueId)))
      if (await taskBusy(db, endpoint.companyId, issueId)) return null;
    // The rule its start goes by, read first: a refused start would cost one of the three tries.
    if ((await headHold(db, endpoint, { ...event, deliveryId: prefix }, await endedReviews(db, endpoint, reviews))).hold) return null;
    const latest = reviews.at(-1);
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
        where request.company_id = chat_actions.company_id and request.endpoint_id = chat_actions.endpoint_id and request.kind = ${GITHUB_REVIEW_REQUEST_KIND}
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
