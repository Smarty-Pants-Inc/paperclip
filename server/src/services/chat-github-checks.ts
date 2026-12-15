import { notifyGitHubReviewProjection, repairSupersededGitHubReviews } from "./chat-channels/github/review-projection-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { notifyGitHubReviewChecks, registerGitHubReviewCheckWork } from "./chat-channels/github/review-check-work.js";
import { githubReviewCheckState } from "./chat-channels/github/review-check-state.js";
import {
  GitHubPublicationLeaseLost,
  withGitHubPublicationLease,
} from "./chat-github-publication-lease.js";
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import {
  chatActions,
  chatEndpoints,
  chatGitHubConfigurations,
  chatGitHubReviews,
  type Db,
} from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { runtimePublicOrigin } from "./cloud-runtime-identity.js";
import { HttpError } from "../errors.js";
import { GITHUB_PUBLICATION_MAX_ATTEMPTS } from "./chat-channels/github/retry.js";
import {
  githubBotRepositoryClient,
  githubBotRequest,
} from "./chat-github-client.js";
import {
  githubReviewAllowsBoardMetadata,
  githubReviewCheckTarget,
  type GitHubReviewCheckRun,
  type GitHubReviewPullHead,
} from "./chat-github-review-check-target.js";
import {
  GitHubReleaseHeadOwned,
  githubReleaseHeadGuard,
  githubReleasePcrEdges,
} from "./chat-channels/github/release-ledger.js";

export const GITHUB_REVIEW_CHECK_HEAD_POLL_MS = 5_000;
export const GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS = 300_000;
const UNCHANGED_HEAD_POLL_LIMIT = Math.ceil(Math.log2(GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS / GITHUB_REVIEW_CHECK_HEAD_POLL_MS));
/** Hourly attempts after the fast retries, for a failure that time or a new credential can fix. */
export const GITHUB_REVIEW_CHECK_HOURLY_RETRIES = 24;

/** Settles a check's own unassessed review locally, without publishing. */
async function settleOwnReview(
  tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  action: Pick<typeof chatActions.$inferSelect, "companyId" | "endpointId">,
  review: typeof chatGitHubReviews.$inferSelect,
  state: (typeof chatGitHubReviews.$inferSelect)["state"],
  runId: string | undefined,
) {
  await notifyGitHubReviewProjection(tx, { companyId: action.companyId, endpointId: action.endpointId });
  await tx
    .update(chatGitHubReviews)
    .set({
      state,
      runId: runId ?? review.runId,
      conclusion: review.policySnapshot.ratingThreshold === null ? "neutral" : "action_required",
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(chatGitHubReviews.id, review.id),
        isNull(chatGitHubReviews.assessment),
        inArray(chatGitHubReviews.state, ["queued", "running"]),
      ),
    );
}

/** Check status follows the ordinary chat delivery/task/run. This outbox never
 * schedules an agent. Assessments are published by the governed review tool. */
export function githubReviewCheckService(db: Db, fetchImpl = fetch) {
  async function enqueue(
    endpoint: typeof chatEndpoints.$inferSelect,
    event: GitHubReviewEventContext,
    admitted: boolean,
    reason: string,
  ) {
    const [config] = await db
      .select()
      .from(chatGitHubConfigurations)
      .where(eq(chatGitHubConfigurations.endpointId, endpoint.id));
    if (!config?.configuration.toolsEnabled) return;
    const policy = {
      ...config.configuration.defaults,
      ...config.configuration.repositories[event.repositoryId],
    };
    if (policy.ratingThreshold === null && !admitted) return;
    // GitHub does not merge a draft, and marking it ready sends a new event
    // that is admitted on its own. A refused draft gets no check.
    if (event.draft && !admitted) return;
    await db.transaction(async tx => {
      await notifyGitHubReviewChecks(tx, { companyId: endpoint.companyId, endpointId: endpoint.id,
        repositoryId: event.repositoryId, number: event.pullNumber });
      await tx
        .insert(chatActions)
        .values({
          companyId: endpoint.companyId,
          endpointId: endpoint.id,
          kind: "github_review_check",
          providerActionId: `github-check:${event.deliveryId}`,
          payload: {
            version: 1,
            event,
            admitted,
            reason,
            runtimeGeneration:
              (endpoint.setup as { runtimeGeneration?: number })
                .runtimeGeneration ?? 0,
          },
          status: "received",
        })
        .onConflictDoNothing();
    });
  }
  async function dispatch(id: string, canContinue = () => true) {
    if (!canContinue()) return;
    const [action] = await db
      .select()
      .from(chatActions)
      .where(
        and(
          eq(chatActions.id, id),
          eq(chatActions.kind, "github_review_check"),
        ),
      )
      .limit(1);
    if (!action || ["processed", "cancelled"].includes(action.status)) return;
    const event = action.payload.event as GitHubReviewEventContext;
    const guardedFetch: typeof fetch = (input, init) => {
      if (!canContinue()) throw new GitHubPublicationLeaseLost();
      return fetchImpl(input, init);
    };
    if (!canContinue()) return;
    await withGitHubPublicationLease(
      db,
      {
        companyId: action.companyId,
        endpointId: action.endpointId,
        repositoryId: event.repositoryId,
        number: event.pullNumber,
      },
      guardedFetch,
      async (lease) => {
        const [fresh] = await db
          .select()
          .from(chatActions)
          .where(eq(chatActions.id, id));
        if (!fresh || ["processed", "cancelled"].includes(fresh.status)) return;
        let attempts = Number(fresh.result?.attempts ?? 0);
        // A head claimed by another open PR refuses this PR's check writes.
        const guard = await githubReleaseHeadGuard(db, { companyId: action.companyId, endpointId: action.endpointId,
          repositoryId: event.repositoryId, pullNumber: event.pullNumber, headSha: event.headSha });
        if (!guard.allowed) {
          await lease.commit(async tx => {
            await tx.update(chatActions).set({ status: "processed",
              result: { code: "head_owned_by_other_pr", owner: guard.owner }, updatedAt: new Date() })
              .where(eq(chatActions.id, id));
          });
          return;
        }
        const releaseEdges = githubReleasePcrEdges(db, { companyId: action.companyId, endpointId: action.endpointId,
          repositoryId: event.repositoryId, repository: event.repository, pullNumber: event.pullNumber },
          event.headSha, `check:${id}:${fresh.updatedAt.getTime()}`);
        try {
          const currentState = await githubReviewCheckState(db, fresh);
          if (currentState.disposition !== "publish") {
            await lease.commit(async tx => {
              // The projection worker then supersedes this check's own older review.
              if (currentState.disposition === "superseded")
                await notifyGitHubReviewProjection(tx, { companyId: action.companyId, endpointId: action.endpointId });
              // A check that can no longer publish still settles its own review
              // once that review's run has ended, so the review does not stay queued.
              if (currentState.disposition === "connection_changed" && currentState.review && currentState.terminal)
                await settleOwnReview(tx, action, currentState.review, currentState.state, currentState.run?.id);
              await tx.update(chatActions).set({
                status: currentState.disposition === "connection_changed" || currentState.disposition === "superseded"
                  ? "cancelled" : "processed",
                result: { code: currentState.disposition,
                  ...(currentState.disposition === "assessment_owns_check" || currentState.disposition === "superseded"
                    ? { reviewId: currentState.reviewId } : {}) },
                updatedAt: new Date(),
              }).where(eq(chatActions.id, id));
            });
            return;
          }
          const { source, review, run, terminal, state, status, generation } = currentState;
          if (generation !== fresh.payload.runtimeGeneration)
            await lease.commit(async tx => {
              await tx.update(chatActions).set({ payload: { ...fresh.payload, runtimeGeneration: generation }, updatedAt: new Date() })
                .where(eq(chatActions.id, id));
            });
          const policy = review?.policySnapshot ?? {
            ...source.configuration.defaults,
            ...source.configuration.repositories[event.repositoryId],
          };
          const conclusion = policy.ratingThreshold === null ? "neutral" : "action_required";
          // A fork head starts no work, so no mention can bring a review for it.
          const forkHead = state === "manual_required" && fresh.payload.reason === "fork_head";
          const title = forkHead
            ? "Not reviewed: the head is in another repository"
            : state === "manual_required"
              ? "Authorized manual review required"
              : state === "incomplete"
                ? "Agent finished without a complete assessment"
                : state === "error"
                  ? "Review execution did not complete"
                  : state === "running"
                    ? "Agent is reviewing this commit"
                    : "Waiting for the assigned agent";
          const github = await githubBotRepositoryClient(
            db,
            action.companyId,
            action.endpointId,
            event.repositoryId,
            lease.fetch,
          );
          const prefix = `/repos/${event.repository.split("/").map(encodeURIComponent).join("/")}`;
          const request = <T>(
            path: string,
            options?: Parameters<typeof githubBotRequest>[3],
          ) => github<T>(`${prefix}${path}`, options);
          const current = await request<GitHubReviewPullHead>(
            `/pulls/${event.pullNumber}`,
          );
          if (current.head.sha !== event.headSha) {
            if (review)
              await lease.commit(async (tx) => {
                await tx
                  .update(chatGitHubReviews)
                  .set({ state: "superseded", updatedAt: new Date() })
                  .where(
                    and(
                      eq(chatGitHubReviews.id, review.id),
                      isNull(chatGitHubReviews.assessment),
                    ),
                  );
              });
            await lease.commit(async (tx) => {
              await notifyGitHubReviewProjection(tx, { companyId: action.companyId, endpointId: action.endpointId });
              await tx
                .update(chatActions)
                .set({
                  status: "cancelled",
                  result: { code: "stale_head" },
                  updatedAt: new Date(),
                })
                .where(eq(chatActions.id, id));
            });
            return;
          }
          // A closed or merged pull request gets no more check text. The
          // check settles its own unassessed review here, without publishing.
          // Until its own review's run has ended, the check keeps following that
          // run without publishing: the run can still claim the review.
          const closed = current.state === "closed";
          if (closed && (review ? terminal : status === "completed")) {
            await lease.commit(async (tx) => {
              if (review) await settleOwnReview(tx, action, review, state, run?.id);
              await tx.update(chatActions).set({ status: "processed",
                result: { code: "pull_request_closed", state }, updatedAt: new Date() })
                .where(eq(chatActions.id, id));
            });
            return;
          }
          if (!closed && fresh.result?.state !== state) {
            const checks = await request<{ check_runs: GitHubReviewCheckRun[] }>(
              `/commits/${event.headSha}/check-runs?check_name=Paperclip%20Review&per_page=100`,
            );
            const allowBoardMetadata = githubReviewAllowsBoardMetadata(current, event.repositoryId);
            const { check, externalId, nonPrivateDetailsUrl } = githubReviewCheckTarget({
              repositoryId: event.repositoryId,
              endpointId: action.endpointId,
              number: event.pullNumber,
              headSha: event.headSha,
              appId: source.endpoint.botExternalId,
            }, allowBoardMetadata, checks.check_runs);
            let detailsUrl: string | null = nonPrivateDetailsUrl;
            if (allowBoardMetadata) {
              const origin = runtimePublicOrigin();
              const detailsPath = review
                ? `issues/${review.issueId}`
                : `apps/chat/${source.endpoint.id}/reviews`;
              detailsUrl = origin
                ? `${origin}/${encodeURIComponent(source.companyPrefix)}/${detailsPath}`
                : null;
            }
            // GitHub retains a completed check's conclusion when PATCHed back to
            // queued/in_progress. A fresh attempt needs a new check run with the
            // same stable name; otherwise a prior success still looks passing.
            const updateCheck =
              check &&
              !(check.status === "completed" && status !== "completed");
            await releaseEdges.intent(lease.commit);
            const posted = await request<{ id: number; html_url: string }>(
              updateCheck ? `/check-runs/${check.id}` : "/check-runs",
              {
                method: updateCheck ? "PATCH" : "POST",
                body: {
                  name: "Paperclip Review",
                  head_sha: event.headSha,
                  external_id: externalId,
                  ...(detailsUrl ? { details_url: detailsUrl } : {}),
                  status,
                  ...(status === "completed"
                    ? { conclusion }
                    : {}),
                  output: {
                    title,
                    summary: `${title}. ${forkHead ? "Paperclip starts no work for a pull request whose head is in another repository, and a mention of the bot does not start one either." : state === "manual_required" ? "An authorized person can mention the bot to request a review of this head. Automatic review was not authorized by the bot configuration." : "This check follows the assigned Paperclip agent's task execution. Only a validated assessment can produce a passing score."}\n\nCommit: ${event.headSha}`,
                  },
                },
              },
            );
            await releaseEdges.outcome(lease.commit, status === "completed" ? conclusion : null);
            if (review)
              await lease.commit(async (tx) => {
                await notifyGitHubReviewProjection(tx, { companyId: action.companyId, endpointId: action.endpointId });
                await tx
                  .update(chatGitHubReviews)
                  .set({
                    state,
                    runId: run?.id ?? review.runId,
                    checkId: String(posted.id),
                    checkUrl: posted.html_url,
                    ...(terminal
                      ? { conclusion }
                      : {}),
                    updatedAt: new Date(),
                  })
                  .where(
                    and(
                      eq(chatGitHubReviews.id, review.id),
                      isNull(chatGitHubReviews.assessment),
                    ),
                  );
              });
          }
          const savedPolls = Number(fresh.result?.unchangedPolls);
          const unchangedPolls = fresh.status === "received" && fresh.result?.state === state
            ? Math.min(UNCHANGED_HEAD_POLL_LIMIT, (Number.isSafeInteger(savedPolls) && savedPolls > 0 ? savedPolls : 0) + 1)
            : 0;
          await lease.commit(async (tx) => {
            await tx
              .update(chatActions)
              .set({
                status: status === "completed" ? "processed" : "received",
                result: {
                  state,
                  attempts: 0,
                  retryable: true,
                  unchangedPolls,
                  retryAt: new Date(Date.now() + Math.min(GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS, GITHUB_REVIEW_CHECK_HEAD_POLL_MS * 2 ** unchangedPolls)).toISOString(),
                },
                updatedAt: new Date(),
              })
              .where(eq(chatActions.id, id));
          });
        } catch (error) {
          // A check write that may have landed leaves its intent unresolved.
          await releaseEdges.unknown(lease.commit, error).catch(() => {});
          if (error instanceof GitHubPublicationLeaseLost || !canContinue()) return;
          if (error instanceof GitHubReleaseHeadOwned) {
            await lease.commit(async tx => {
              await tx.update(chatActions).set({ status: "processed",
                result: { code: "head_owned_by_other_pr", owner: error.owner }, updatedAt: new Date() })
                .where(eq(chatActions.id, id));
            });
            return;
          }
          attempts++;
          // A refused App credential (HTTP 401, as during a key rotation) or a
          // temporary GitHub fault can outlast the fast retries. Those retry
          // hourly for about a day; a permanent refusal stops after the fast
          // retries.
          const details = error instanceof HttpError && error.details && typeof error.details === "object"
            ? error.details as { retryable?: unknown; providerStatus?: unknown }
            : undefined;
          const temporary = details?.providerStatus === 401 || details?.retryable !== false;
          const retryable = attempts < GITHUB_PUBLICATION_MAX_ATTEMPTS ||
            (temporary && attempts < GITHUB_PUBLICATION_MAX_ATTEMPTS + GITHUB_REVIEW_CHECK_HOURLY_RETRIES);
          // This action is the review's last writer once its run has stopped
          // using the review tools. When it stops retrying, it settles the
          // unassessed review so the review does not stay queued or running.
          const settled = retryable ? null : await githubReviewCheckState(db, fresh);
          await lease.commit(async (tx) => {
            if ((settled?.disposition === "publish" || settled?.disposition === "connection_changed") && settled.review)
              await settleOwnReview(tx, action, settled.review, settled.terminal ? settled.state : "error", settled.run?.id);
            await tx
              .update(chatActions)
              .set({
                status: "failed",
                result: {
                  attempts,
                  retryable,
                  retryAt: new Date(
                    Date.now() + (attempts < GITHUB_PUBLICATION_MAX_ATTEMPTS
                      ? Math.min(300000, 1000 * 2 ** attempts) : 3_600_000),
                  ).toISOString(),
                  code: retryable ? "check_publication_failed" : "check_publication_exhausted",
                },
                updatedAt: new Date(),
              })
              .where(eq(chatActions.id, id));
          });
        }
      },
    );
  }
  const repairSupersededReviews = () => repairSupersededGitHubReviews(db);
  async function processPending(limit = 10) {
    await repairSupersededReviews();
    const rows = await db
      .select({ id: chatActions.id })
      .from(chatActions)
      .where(
        and(
          eq(chatActions.kind, "github_review_check"),
          or(
            and(
              eq(chatActions.status, "received"),
              sql`(${chatActions.result}->>'retryAt' is null or (${chatActions.result}->>'retryAt')::timestamptz <= now())`,
            ),
            and(
              eq(chatActions.status, "failed"),
              sql`${chatActions.result}->>'retryable' = 'true'`,
              sql`(${chatActions.result}->>'retryAt')::timestamptz <= now()`,
            ),
          ),
        ),
      )
      .orderBy(chatActions.updatedAt)
      .limit(limit);
    for (const row of rows) await dispatch(row.id);
  }
  return { enqueue, processPending, repairSupersededReviews,
    registerCheckWork: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) =>
      registerGitHubReviewCheckWork(db, coordinator, dispatch, canRun),
  };
}
