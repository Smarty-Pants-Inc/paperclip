import { and, asc, desc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  chatActions,
  chatEndpointResources,
  chatEndpoints,
  chatGitHubConfigurations,
  chatGitHubReviews,
  heartbeatRuns,
  type Db,
} from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { HttpError } from "../../../errors.js";
import { githubBotRepositoryClient } from "../../chat-github-client.js";
import { githubAutomaticAdmission, githubAutomaticReviewEvent, githubPreviousAssessment } from "../../chat-github-events.js";
import { effectiveGitHubReviewPolicy } from "../../chat-github-review-policy.js";
import type { createDeliveryWorkCoordinator } from "../../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../delivery-work-notifications.js";
import { FINISHED_RUN_STATUSES } from "./response-run-state.js";
import type { EndpointRow } from "../runtime-types.js";

/** One line in the endpoint's activity per review the sweep starts again. */
export const GITHUB_REVIEW_SWEEP_KIND = "github_review_sweep";
/** Set to `true` to turn the review sweep off. It is on by default. */
export const GITHUB_REVIEW_SWEEP_DISABLED_ENV = "PAPERCLIP_GITHUB_REVIEW_SWEEP_DISABLED";
export const GITHUB_REVIEW_SWEEP_INTERVAL_MS = 5 * 60_000;
/** How long an admitted head waits for its review before the sweep starts one. Also the least time between two attempts. */
export const GITHUB_REVIEW_SWEEP_GRACE_MS = 15 * 60_000;
export const GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS = 3;
/** Reviews one period starts per endpoint at most; the rest wait for the next period. */
export const GITHUB_REVIEW_SWEEP_MAX_STARTS = 10;
const MAX_PAGES = 10;
const LIVE_RUN_STATUSES = ["queued", "running", "scheduled_retry"] as const;
const PENDING_WAKE_STATUSES = ["queued", "deferred_issue_execution", "claimed"] as const;

type OpenPull = {
  number: number;
  title: string;
  body: string | null;
  draft?: boolean;
  base: { sha: string; ref: string };
  head: { sha: string; repo: { full_name: string } | null };
  user: { id: number | string; login: string; type?: string };
  labels?: Array<{ name: string }>;
};

type Start = (endpoint: EndpointRow, event: GitHubReviewEventContext) => Promise<boolean>;

export const githubReviewSweepDisabled = () => process.env[GITHUB_REVIEW_SWEEP_DISABLED_ENV] === "true";

/**
 * A review starts only from a `pull_request` delivery. When a delivery is
 * refused and the pull request becomes eligible with no new event, when a
 * delivery is lost, or when an admitted review's run ends with no assessment,
 * nothing looks at that head again. This sweep reads each enabled repository's
 * open pull requests and sends an admitted head with no review down the path
 * a `synchronize` delivery takes, at most three times per head.
 */
export function githubReviewSweep(db: Db, options: { fetchImpl: typeof fetch; start: Start }) {
  /** When this process first saw each admitted head. A restart only delays a head by one grace period. */
  const firstSeen = new Map<string, number>();

  async function listOpenPulls(request: Awaited<ReturnType<typeof githubBotRepositoryClient>>, repository: string) {
    const path = `/repos/${repository.split("/").map(encodeURIComponent).join("/")}/pulls`;
    const pulls: OpenPull[] = [];
    for (let page = 1; page <= MAX_PAGES; page++) {
      const batch = await request<OpenPull[]>(`${path}?state=open&per_page=100&page=${page}`);
      pulls.push(...batch);
      if (batch.length < 100) break;
    }
    return pulls;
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

  /** A run of the task that is live or queued, or a wake or retry the task still waits on. */
  async function taskBusy(companyId: string, issueId: string) {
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
  async function reviewRunEnded(review: typeof chatGitHubReviews.$inferSelect) {
    const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, review.companyId),
      review.runId ? eq(heartbeatRuns.id, review.runId) : and(
        or(eq(heartbeatRuns.issueId, review.issueId), eq(heartbeatRuns.nativeIssueId, review.issueId),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${review.issueId}`),
        sql`${heartbeatRuns.createdAt} >= ${review.createdAt.toISOString()}::timestamptz`),
    )).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
    return Boolean(run && (FINISHED_RUN_STATUSES as readonly string[]).includes(run.status));
  }

  /** What the sweep does with one admitted head: why it starts a review, or nothing. */
  async function decide(endpoint: EndpointRow, event: GitHubReviewEventContext, now: number) {
    if (await githubPreviousAssessment(db, endpoint, event.repositoryId, event.pullNumber, event.headSha)) return null;
    const prefix = `review-sweep:${event.repositoryId}:${event.pullNumber}:${event.headSha}:`;
    const attempts = await db.select({ payload: chatActions.payload, createdAt: chatActions.createdAt }).from(chatActions).where(and(
      eq(chatActions.endpointId, endpoint.id), eq(chatActions.companyId, endpoint.companyId),
      inArray(chatActions.providerActionId, Array.from({ length: GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS }, (_, n) => `${prefix}${n + 1}`)),
      eq(chatActions.kind, GITHUB_REVIEW_SWEEP_KIND),
    ));
    if (attempts.length >= GITHUB_REVIEW_SWEEP_MAX_ATTEMPTS) return null;
    const lastAttempt = Math.max(0, ...attempts.map(row =>
      typeof row.payload.sweptAt === "number" ? row.payload.sweptAt : row.createdAt.getTime()));
    if (lastAttempt && now - lastAttempt < GITHUB_REVIEW_SWEEP_GRACE_MS) return null;
    const reviews = await db.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.companyId, endpoint.companyId), eq(chatGitHubReviews.endpointId, endpoint.id),
      eq(chatGitHubReviews.repositoryId, event.repositoryId), eq(chatGitHubReviews.pullNumber, event.pullNumber),
      eq(chatGitHubReviews.headSha, event.headSha),
    )).orderBy(asc(chatGitHubReviews.createdAt), asc(chatGitHubReviews.id));
    if (reviews.some(review => review.assessment)) return null;
    for (const issueId of new Set(reviews.map(review => review.issueId)))
      if (await taskBusy(endpoint.companyId, issueId)) return null;
    const latest = reviews.at(-1);
    if (latest && await reviewRunEnded(latest)) return { reason: "run_ended" as const, attempt: attempts.length + 1, prefix };
    const key = `${endpoint.id}:${prefix}`;
    const seen = firstSeen.get(key) ?? Math.min(now, await firstDeliveryAt(endpoint, event) ?? now);
    firstSeen.set(key, seen);
    if (now - seen < GITHUB_REVIEW_SWEEP_GRACE_MS) return null;
    return { reason: "no_review_started" as const, attempt: attempts.length + 1, prefix };
  }

  async function sweepRepository(endpoint: EndpointRow, resource: typeof chatEndpointResources.$inferSelect,
    repositoryId: string, now: number, canRun: () => boolean, failures: unknown[], allowance: number) {
    let request: Awaited<ReturnType<typeof githubBotRepositoryClient>>;
    try {
      request = await githubBotRepositoryClient(db, endpoint.companyId, endpoint.id, repositoryId, options.fetchImpl);
    } catch (error) {
      // A connection that cannot mint a token has no reviews to start either.
      if (error instanceof HttpError && error.status === 409) return 0;
      throw error;
    }
    const pulls = await listOpenPulls(request, resource.providerResourceId);
    // Forget heads that are no longer open here, so the map stays as small as the open pull requests.
    const scope = `${endpoint.id}:review-sweep:${repositoryId}:`;
    const open = new Set(pulls.map(pull => `${scope}${pull.number}:${pull.head.sha.toLowerCase()}:`));
    for (const key of firstSeen.keys()) if (key.startsWith(scope) && !open.has(key)) firstSeen.delete(key);
    let started = 0;
    for (const pull of pulls) {
      if (!canRun() || started >= allowance) break;
      // The event a `synchronize` delivery would carry for the pull request as it is now.
      const event = githubAutomaticReviewEvent({ action: "synchronize", repository: { id: repositoryId,
        full_name: resource.providerResourceId }, sender: pull.user, pull_request: { ...pull, draft: pull.draft ?? false } }, "");
      if (!event) continue;
      const admission = await githubAutomaticAdmission(db, endpoint, event);
      // A head the policy refuses is left alone, with no line for it.
      if (!admission?.allowed) continue;
      const decision = await decide(endpoint, event, now);
      if (!decision) continue;
      event.deliveryId = `${decision.prefix}${decision.attempt}`;
      // The attempt's id is its claim: two ticks or two servers cannot both take it.
      const [claim] = await db.insert(chatActions).values({
        companyId: endpoint.companyId, endpointId: endpoint.id, kind: GITHUB_REVIEW_SWEEP_KIND,
        providerActionId: event.deliveryId, status: "processed",
        payload: { repositoryId, repository: event.repository, pullNumber: event.pullNumber, headSha: event.headSha,
          attempt: decision.attempt, reason: decision.reason, sweptAt: now },
      }).onConflictDoNothing().returning({ id: chatActions.id });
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
    return started;
  }

  /** One period: every enabled repository of every GitHub endpoint whose review tools are on. */
  async function tick(now = Date.now(), canRun: () => boolean = () => true) {
    if (githubReviewSweepDisabled()) return { started: 0 };
    const endpoints = await db.select({ endpoint: chatEndpoints, configuration: chatGitHubConfigurations.configuration })
      .from(chatEndpoints).innerJoin(chatGitHubConfigurations, and(
        eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
        eq(chatGitHubConfigurations.companyId, chatEndpoints.companyId),
      )).where(and(eq(chatEndpoints.provider, "github"), inArray(chatEndpoints.status, ["active", "verifying"]),
        isNotNull(chatEndpoints.botExternalId)));
    let started = 0;
    const failures: unknown[] = [];
    for (const { endpoint, configuration } of endpoints) {
      if (!configuration.toolsEnabled) continue;
      let startedHere = 0;
      const resources = await db.select().from(chatEndpointResources).where(and(
        eq(chatEndpointResources.companyId, endpoint.companyId), eq(chatEndpointResources.endpointId, endpoint.id),
        eq(chatEndpointResources.enabled, true), eq(chatEndpointResources.availability, "available"),
      ));
      for (const resource of resources) {
        if (!canRun()) return { started };
        if (startedHere >= GITHUB_REVIEW_SWEEP_MAX_STARTS) break;
        const repositoryId = String(resource.metadata?.providerRepositoryId ?? "");
        if (!/^[1-9][0-9]*$/.test(repositoryId)) continue;
        if (effectiveGitHubReviewPolicy(configuration, repositoryId).invocation === "mentions_only") continue;
        try {
          const count = await sweepRepository(endpoint, resource, repositoryId, now, canRun, failures,
            GITHUB_REVIEW_SWEEP_MAX_STARTS - startedHere);
          startedHere += count;
          started += count;
        } catch (error) {
          failures.push(error);
        }
      }
    }
    if (failures.length) throw new AggregateError(failures, `GitHub review sweep could not read ${failures.length} repositories`);
    return { started };
  }

  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    // The first period starts one interval after startup, like every later one.
    let nextAt = Date.now() + GITHUB_REVIEW_SWEEP_INTERVAL_MS;
    return coordinator.register(DELIVERY_QUEUES.chatGitHubReviewSweep, {
      retryMs: GITHUB_REVIEW_SWEEP_INTERVAL_MS,
      pausePassiveMaintenance: true,
      run: async (signal) => {
        if (githubReviewSweepDisabled() || Date.now() < nextAt) return;
        nextAt = Date.now() + GITHUB_REVIEW_SWEEP_INTERVAL_MS;
        await tick(Date.now(), () => canRun() && !signal.aborted);
      },
      hasPending: async () => false,
      nextRunAt: () => githubReviewSweepDisabled() ? null : nextAt,
    });
  }

  return { tick, register };
}
