import { notifyGitHubReviewProjection, repairSupersededGitHubReviews } from "./chat-channels/github/review-projection-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { notifyGitHubReviewChecks, registerGitHubReviewCheckWork } from "./chat-channels/github/review-check-work.js";
import { githubReviewCheckState } from "./chat-channels/github/review-check-state.js";
import {
  GitHubPublicationLeaseLost,
  withGitHubPublicationLease,
} from "./chat-github-publication-lease.js";
import { and, eq, isNull, or, sql } from "drizzle-orm";
import {
  chatActions,
  chatEndpoints,
  chatGitHubConfigurations,
  chatGitHubReviews,
  type Db,
} from "@paperclipai/db";
import {
  resolveGitHubReviewCheckName,
  type GitHubReviewEventContext,
} from "@paperclipai/shared";
import { runtimePublicOrigin } from "./cloud-runtime-identity.js";
import {
  githubBotRepositoryClient,
  githubBotRequest,
} from "./chat-github-client.js";
import {
  githubReviewAllowsBoardMetadata,
  githubReviewCheckAttempt,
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
      .where(and(eq(chatGitHubConfigurations.companyId, endpoint.companyId), eq(chatGitHubConfigurations.endpointId, endpoint.id)));
    if (!config?.configuration.toolsEnabled) return;
    const policy = {
      ...config.configuration.defaults,
      ...config.configuration.repositories[event.repositoryId],
    };
    if (policy.ratingThreshold === null && !admitted) return;
    // GitHub does not merge a draft, and marking it ready sends a new event
    // that is admitted on its own. A refused draft gets no check.
    if (event.draft && !admitted) return;
    const checkName = resolveGitHubReviewCheckName(policy.checkName);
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
            checkName,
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
        const actionScope = and(eq(chatActions.companyId, action.companyId), eq(chatActions.id, id));
        const [fresh] = await db
          .select()
          .from(chatActions)
          .where(actionScope);
        if (!fresh || ["processed", "cancelled"].includes(fresh.status)) return;
        let attempts = Number(fresh.result?.attempts ?? 0);
        // Kept through failed dispatches until a later write is confirmed.
        let unconfirmed = fresh.result?.unconfirmedWrite;
        // A head claimed by another open PR refuses this PR's check writes.
        const guard = await githubReleaseHeadGuard(db, { companyId: action.companyId, endpointId: action.endpointId,
          repositoryId: event.repositoryId, pullNumber: event.pullNumber, headSha: event.headSha });
        if (!guard.allowed) {
          await lease.commit(async tx => {
            await tx.update(chatActions).set({ status: "processed",
              result: { code: "head_owned_by_other_pr", owner: guard.owner }, updatedAt: new Date() })
              .where(actionScope);
          });
          return;
        }
        const releaseAttempt = `check:${id}:${fresh.updatedAt.getTime()}`;
        const releaseEdges = githubReleasePcrEdges(db, { companyId: action.companyId, endpointId: action.endpointId,
          repositoryId: event.repositoryId, repository: event.repository, pullNumber: event.pullNumber },
          event.headSha, releaseAttempt);
        try {
          const currentState = await githubReviewCheckState(db, fresh);
          if (currentState.disposition !== "publish") {
            await lease.commit(async tx => {
              await tx.update(chatActions).set({
                status: currentState.disposition === "connection_changed" ? "cancelled" : "processed",
                result: { code: currentState.disposition,
                  ...(currentState.disposition === "assessment_owns_check" ? { reviewId: currentState.reviewId } : {}) },
                updatedAt: new Date(),
              }).where(actionScope);
            });
            return;
          }
          const { source, review, run, terminal, state, status } = currentState;
          const policy = review?.policySnapshot ?? {
            ...source.configuration.defaults,
            ...source.configuration.repositories[event.repositoryId],
          };
          const conclusion = policy.ratingThreshold === null ? "neutral" : "action_required";
          // Keep the check name pinned from admission/first publication so a
          // mid-review config rename never strands an in_progress check run.
          const checkName = resolveGitHubReviewCheckName(
            (typeof fresh.result?.checkName === "string" ? fresh.result.checkName : undefined) ??
              (typeof fresh.payload.checkName === "string" ? fresh.payload.checkName : undefined) ??
              policy.checkName,
          );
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
                    : "Queued for agent";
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
                      eq(chatGitHubReviews.companyId, action.companyId), eq(chatGitHubReviews.id, review.id),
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
                .where(actionScope);
            });
            return;
          }
          let postedCheckId = typeof fresh.result?.checkId === "string" ? fresh.result.checkId : undefined;
          // Until task preparation commits, keep the queued deadline below
          // without publishing for a different delivery or recording a check ID.
          if ((review || state === "manual_required") && (fresh.result?.state !== state || !postedCheckId)) {
            const checks = await request<{ check_runs: GitHubReviewCheckRun[] }>(
              `/commits/${event.headSha}/check-runs?check_name=${encodeURIComponent(checkName)}&per_page=100`,
            );
            const allowBoardMetadata = githubReviewAllowsBoardMetadata(current, event.repositoryId);
            const { check: listed, externalId, nonPrivateDetailsUrl, runs } = githubReviewCheckTarget({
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
            const output = {
              title,
              summary: `${title}. ${forkHead ? "Paperclip starts no work for a pull request whose head is in another repository, and a mention of the bot does not start one either." : state === "manual_required" ? "An authorized person can mention the bot to request a review of this head. Automatic review was not authorized by the bot configuration." : "This check follows the assigned Paperclip agent's task execution. Only a validated assessment can produce a passing score."}\n\nCommit: ${event.headSha}`,
            };
            const body = {
              name: checkName,
              head_sha: event.headSha,
              external_id: externalId,
              ...(detailsUrl ? { details_url: detailsUrl } : {}),
              status,
              ...(status === "completed" ? { conclusion } : {}),
              output,
            };
            // This action writes only for the head's newest review, or for a refusal while no review exists.
            const { check, write, receipt, landed } = githubReviewCheckAttempt(runs, listed, review, unconfirmed, body);
            // An earlier attempt's write is read back, not sent again.
            if (landed) await releaseEdges.readBack(lease.commit, landed.attempt, landed.conclusion);
            let posted = receipt;
            if (!posted) {
              // Keep every write's binding, and its ledger attempt, even if the reply never arrives.
              // A review claims the run before it PATCHes it, so an older review leaves that run alone.
              const recorded = { ...write, attempt: releaseAttempt };
              await lease.commit(async (tx) => {
                if (review && check && review.checkId !== String(check.id))
                  await tx.update(chatGitHubReviews).set({ checkId: String(check.id), updatedAt: new Date() })
                    .where(and(eq(chatGitHubReviews.companyId, action.companyId), eq(chatGitHubReviews.id, review.id),
                      isNull(chatGitHubReviews.assessment)));
                await tx.update(chatActions).set({ result: { ...fresh.result, unconfirmedWrite: recorded } })
                  .where(actionScope);
              });
              unconfirmed = recorded;
              await releaseEdges.intent(lease.commit);
              posted = await request<{ id: number; html_url: string }>(
                check ? `/check-runs/${check.id}` : "/check-runs",
                { method: write.method, body },
              );
              await releaseEdges.outcome(lease.commit, status === "completed" ? conclusion : null);
            }
            postedCheckId = String(posted.id);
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
                      eq(chatGitHubReviews.companyId, action.companyId), eq(chatGitHubReviews.id, review.id),
                      isNull(chatGitHubReviews.assessment),
                    ),
                  );
              });
          } else if (review && !review.checkId && postedCheckId) {
            await lease.commit(async (tx) => {
              await tx
                .update(chatGitHubReviews)
                .set({ checkId: postedCheckId, updatedAt: new Date() })
                .where(
                  and(
                    eq(chatGitHubReviews.companyId, action.companyId), eq(chatGitHubReviews.id, review.id),
                    isNull(chatGitHubReviews.checkId),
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
                  checkName,
                  ...(postedCheckId ? { checkId: postedCheckId } : {}),
                  ...(!review && state === "queued" ? { waitingForReview: true } : {}),
                  attempts: 0,
                  retryable: true,
                  unchangedPolls,
                  retryAt: new Date(Date.now() + Math.min(GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS, GITHUB_REVIEW_CHECK_HEAD_POLL_MS * 2 ** unchangedPolls)).toISOString(),
                },
                updatedAt: new Date(),
              })
              .where(actionScope);
          });
        } catch (error) {
          // A check write that may have landed leaves its intent unresolved.
          await releaseEdges.unknown(lease.commit, error).catch(() => {});
          if (error instanceof GitHubPublicationLeaseLost || !canContinue()) return;
          if (error instanceof GitHubReleaseHeadOwned) {
            await lease.commit(async tx => {
              await tx.update(chatActions).set({ status: "processed",
                result: { code: "head_owned_by_other_pr", owner: error.owner }, updatedAt: new Date() })
                .where(actionScope);
            });
            return;
          }
          attempts++;
          await lease.commit(async (tx) => {
            await tx
              .update(chatActions)
              .set({
                status: "failed",
                result: {
                  attempts,
                  retryable: attempts < 8,
                  retryAt: new Date(
                    Date.now() + Math.min(300000, 1000 * 2 ** attempts),
                  ).toISOString(),
                  code: "check_publication_failed",
                  ...(unconfirmed ? { unconfirmedWrite: unconfirmed } : {}),
                },
                updatedAt: new Date(),
              })
              .where(actionScope);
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
