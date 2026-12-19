import { notifyGitHubReviewProjection, repairSupersededGitHubReviews } from "./chat-channels/github/review-projection-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { notifyGitHubReviewChecks, registerGitHubReviewCheckWork } from "./chat-channels/github/review-check-work.js";
import { githubReviewCheckState } from "./chat-channels/github/review-check-state.js";
import { githubPublicationRetry } from "./chat-channels/github/retry.js";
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
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { runtimePublicOrigin } from "./cloud-runtime-identity.js";
import {
  githubBotRepositoryClient,
  githubBotRequest,
} from "./chat-github-client.js";
import {
  githubReviewAllowsBoardMetadata,
  githubReviewCheckCandidates,
  githubReviewCheckTarget,
  githubReviewCheckReceiptMissing,
  githubReviewLegacyCheckResult,
  type GitHubReviewPullHead,
} from "./chat-github-review-check-target.js";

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
        let checkReceipt = typeof fresh.result?.checkReceipt === "string" ? fresh.result.checkReceipt : null;
        // A check write by the pre-change code lets this attempt adopt its head-only check.
        // Keep that evidence until the attempt has a receipt, whatever this pass writes.
        const legacyCheck = githubReviewLegacyCheckResult(fresh.result);
        const receiptResult = () => ({ checkReceipt, ...(legacyCheck && checkReceipt === null ? { legacyCheck: true } : {}) });
        try {
          const currentState = await githubReviewCheckState(db, fresh);
          if (currentState.disposition !== "publish") {
            if (currentState.disposition === "superseded_attempt" && checkReceipt !== null) {
              // A newer same-head attempt owns the review. Retire only this attempt's own
              // confirmed check, so no check of a settled attempt stays open.
              const github = await githubBotRepositoryClient(db, action.companyId, action.endpointId,
                event.repositoryId, lease.fetch);
              const prefix = `/repos/${event.repository.split("/").map(encodeURIComponent).join("/")}`;
              const request = <T>(path: string, options?: Parameters<typeof githubBotRequest>[3]) =>
                github<T>(`${prefix}${path}`, options);
              const [own] = await githubReviewCheckCandidates(request, event.headSha, checkReceipt).catch(error => {
                if (githubReviewCheckReceiptMissing(error)) return [];
                throw error;
              });
              if (own && own.status !== "completed") await request(`/check-runs/${own.id}`, {
                method: "PATCH",
                body: { status: "completed", conclusion: "cancelled", output: {
                  title: "Superseded by a newer review request",
                  summary: `A newer review request for this commit replaced this one.\n\nCommit: ${event.headSha}`,
                } },
              });
            }
            await lease.commit(async tx => {
              await tx.update(chatActions).set({
                status: currentState.disposition === "connection_changed" ? "cancelled" : "processed",
                result: { code: currentState.disposition, ...receiptResult(),
                  ...(currentState.disposition === "assessment_owns_check" ? { reviewId: currentState.reviewId } : {}) },
                updatedAt: new Date(),
              }).where(eq(chatActions.id, id));
            });
            return;
          }
          const { source, review, run, terminal, state, status } = currentState;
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
                  result: { code: "stale_head", ...receiptResult() },
                  updatedAt: new Date(),
                })
                .where(eq(chatActions.id, id));
            });
            return;
          }
          let posted: { id: number; html_url: string } | undefined;
          if (fresh.result?.state !== state) {
            const attempt = { repositoryId: event.repositoryId, endpointId: action.endpointId,
              number: event.pullNumber, headSha: event.headSha, deliveryId: event.deliveryId,
              runtimeGeneration: Number(fresh.payload.runtimeGeneration) };
            checkReceipt ??= review?.checkId ?? null;
            const candidates = await githubReviewCheckCandidates(request, attempt.headSha, checkReceipt);
            const legacyOwner = checkReceipt === null && legacyCheck;
            const allowBoardMetadata = githubReviewAllowsBoardMetadata(current, event.repositoryId);
            const { check, externalId, nonPrivateDetailsUrl } = githubReviewCheckTarget({
              ...attempt, appId: source.endpoint.botExternalId,
            }, candidates, checkReceipt, legacyOwner);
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
            // Do not reopen a completed run for the same attempt. A new attempt
            // has a different marker and creates a new run with the stable name.
            const updateCheck = check && !(check.status === "completed" && status !== "completed");
            if (updateCheck || !check) posted = await request<{ id: number; html_url: string }>(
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
            if (posted) checkReceipt = String(posted.id);
          }
          const savedPolls = Number(fresh.result?.unchangedPolls);
          const unchangedPolls = fresh.status === "received" && fresh.result?.state === state
            ? Math.min(UNCHANGED_HEAD_POLL_LIMIT, (Number.isSafeInteger(savedPolls) && savedPolls > 0 ? savedPolls : 0) + 1)
            : 0;
          await lease.commit(async (tx) => {
            if (review && posted) {
              await notifyGitHubReviewProjection(tx, { companyId: action.companyId, endpointId: action.endpointId });
              await tx.update(chatGitHubReviews).set({
                state, runId: run?.id ?? review.runId, checkId: checkReceipt, checkUrl: posted.html_url,
                ...(terminal ? { conclusion } : {}), updatedAt: new Date(),
              }).where(and(eq(chatGitHubReviews.id, review.id), isNull(chatGitHubReviews.assessment)));
            }
            await tx
              .update(chatActions)
              .set({
                status: status === "completed" ? "processed" : "received",
                result: {
                  state,
                  ...receiptResult(),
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
          if (error instanceof GitHubPublicationLeaseLost || !canContinue()) return;
          attempts++;
          const { providerStatus } = githubPublicationRetry(error, attempts);
          await lease.commit(async (tx) => {
            await tx
              .update(chatActions)
              .set({
                status: "failed",
                result: {
                  attempts,
                  ...receiptResult(),
                  ...(providerStatus ? { providerStatus } : {}),
                  // Only a missing confirmed check is final; any other 404 is retried, as before.
                  retryable: attempts < 8 && !githubReviewCheckReceiptMissing(error),
                  retryAt: new Date(
                    Date.now() + Math.min(300000, 1000 * 2 ** attempts),
                  ).toISOString(),
                  code: "check_publication_failed",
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
