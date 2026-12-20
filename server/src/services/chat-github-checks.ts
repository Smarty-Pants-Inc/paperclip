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
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { runtimePublicOrigin } from "./cloud-runtime-identity.js";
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

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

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
    transaction?: Transaction,
    replacement?: { reviewId: string; checkId?: string },
  ) {
    const [config] = await (transaction ?? db)
      .select()
      .from(chatGitHubConfigurations)
      .where(and(
        eq(chatGitHubConfigurations.companyId, endpoint.companyId),
        eq(chatGitHubConfigurations.endpointId, endpoint.id),
      ));
    if (!config?.configuration.toolsEnabled) return;
    const policy = {
      ...config.configuration.defaults,
      ...config.configuration.repositories[event.repositoryId],
    };
    if (policy.ratingThreshold === null && !admitted) return;
    // GitHub does not merge a draft, and marking it ready sends a new event
    // that is admitted on its own. A refused draft gets no check.
    if (event.draft && !admitted) return;
    const insert = async (tx: Transaction) => {
      await notifyGitHubReviewChecks(tx, { companyId: endpoint.companyId, endpointId: endpoint.id,
        repositoryId: event.repositoryId, number: event.pullNumber });
      const [inserted] = await tx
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
            ...(admitted && replacement ? { replacesReviewId: replacement.reviewId } : {}),
            runtimeGeneration:
              (endpoint.setup as { runtimeGeneration?: number })
                .runtimeGeneration ?? 0,
          },
          status: "received",
        })
        .onConflictDoNothing()
        .returning({ id: chatActions.id });
      // The admission transaction still holds the prior action's row lock.
      // A rejected event or a duplicate insert must not orphan its check.
      if (inserted && admitted && replacement?.checkId) {
        await tx.update(chatActions).set({
          status: "cancelled",
          result: { code: "review_replaced", replacedBy: inserted.id },
          updatedAt: new Date(),
        }).where(and(
          eq(chatActions.companyId, endpoint.companyId),
          eq(chatActions.endpointId, endpoint.id),
          eq(chatActions.kind, "github_review_check"),
          eq(chatActions.id, replacement.checkId),
        ));
      }
    };
    return transaction ? insert(transaction) : db.transaction(insert);
  }
  async function dispatch({ companyId, id }: { companyId: string; id: string }, canContinue = () => true) {
    if (!canContinue()) return;
    const pendingAction = and(
      eq(chatActions.companyId, companyId),
      eq(chatActions.id, id),
      eq(chatActions.kind, "github_review_check"),
      or(eq(chatActions.status, "received"),
        and(eq(chatActions.status, "failed"), sql`${chatActions.result}->>'retryable' = 'true'`)),
    );
    const [action] = await db.select().from(chatActions).where(pendingAction);
    if (!action) return;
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
        const [snapshot] = await db
          .select({ action: chatActions, revision: sql<string>`${chatActions}.xmin::text` })
          .from(chatActions)
          .where(pendingAction);
        const fresh = snapshot?.action;
        if (!fresh) return;
        // Admission can retire this action while the provider request is in
        // flight. Fence review receipts as well as action updates, so a late
        // response cannot restore a superseded review or re-arm its worker.
        const commitReview = (write: (tx: Transaction) => Promise<void>) =>
          lease.commit(async tx => {
            const [active] = await tx.select({ id: chatActions.id }).from(chatActions).where(pendingAction).for("update");
            if (active) await write(tx);
          });
        let attempts = Number(fresh.result?.attempts ?? 0);
        try {
          const currentState = await githubReviewCheckState(db, fresh);
          if (currentState.disposition !== "publish") {
            await lease.commit(async tx => {
              await tx.update(chatActions).set({
                status: currentState.disposition === "connection_changed" ? "cancelled" : "processed",
                result: { code: currentState.disposition,
                  ...(currentState.disposition === "assessment_owns_check" ? { reviewId: currentState.reviewId } : {}) },
                updatedAt: new Date(),
              }).where(pendingAction);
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
          // Read the pull last: it can close while we look up the check.
          // A failed lookup must not prevent settling a stale or closed pull.
          const checks = fresh.result?.state !== state
            ? await request<{ check_runs: GitHubReviewCheckRun[] }>(
                `/commits/${event.headSha}/check-runs?check_name=Paperclip%20Review&per_page=100`,
              ).then(({ check_runs }) => ({ runs: check_runs })).catch((error: unknown) => {
                if (error instanceof GitHubPublicationLeaseLost) throw error;
                return { error };
              })
            : null;
          const current = await request<GitHubReviewPullHead>(
            `/pulls/${event.pullNumber}`,
          );
          if (current.head.sha !== event.headSha) {
            if (review)
              await commitReview(async (tx) => {
                await tx
                  .update(chatGitHubReviews)
                  .set({ state: "superseded", updatedAt: new Date() })
                  .where(
                    and(
                      eq(chatGitHubReviews.companyId, companyId),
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
                .where(pendingAction);
            });
            return;
          }
          if (current.state === "closed" || current.merged) {
            // Only cancel this check. An unchanged head can still receive an assessment.
            // A reopen during the provider read advances the action revision:
            // leave it pending so the worker reads the open pull next time.
            await lease.commit(async (tx) => {
              await tx.update(chatActions).set({
                status: "cancelled",
                result: { code: "pull_closed" },
                updatedAt: new Date(),
              }).where(and(pendingAction, sql`${chatActions}.xmin::text = ${snapshot.revision}`));
            });
            return;
          }
          if (checks) {
            if ("error" in checks) throw checks.error;
            const allowBoardMetadata = githubReviewAllowsBoardMetadata(current, event.repositoryId);
            const { check, externalId, nonPrivateDetailsUrl } = githubReviewCheckTarget({
              repositoryId: event.repositoryId,
              endpointId: action.endpointId,
              number: event.pullNumber,
              headSha: event.headSha,
              appId: source.endpoint.botExternalId,
            }, allowBoardMetadata, checks.runs);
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
            // Recheck after the provider reads. The per-pull publication lease
            // keeps any write already sent ahead of the replacement's write.
            const [active] = await db.select({ id: chatActions.id }).from(chatActions).where(pendingAction);
            if (!active) return;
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
            if (review)
              await commitReview(async (tx) => {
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
                      eq(chatGitHubReviews.companyId, companyId),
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
              .where(pendingAction);
          });
        } catch (error) {
          if (error instanceof GitHubPublicationLeaseLost || !canContinue()) return;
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
                },
                updatedAt: new Date(),
              })
              .where(pendingAction);
          });
        }
      },
    );
  }
  const repairSupersededReviews = () => repairSupersededGitHubReviews(db);
  async function processPending(limit = 10) {
    await repairSupersededReviews();
    const rows = await db
      .select({ id: chatActions.id, companyId: chatActions.companyId })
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
    for (const row of rows) await dispatch(row);
  }
  return { enqueue, processPending, repairSupersededReviews,
    registerCheckWork: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) =>
      registerGitHubReviewCheckWork(db, coordinator, dispatch, canRun),
  };
}
