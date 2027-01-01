import { notifyGitHubReviewProjection, repairSupersededGitHubReviews } from "./chat-channels/github/review-projection-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { notifyGitHubReviewChecks, registerGitHubReviewCheckWork } from "./chat-channels/github/review-check-work.js";
import { githubReviewCheckState } from "./chat-channels/github/review-check-state.js";
import {
  GitHubPublicationLeaseLost,
  withGitHubPublicationLease,
} from "./chat-github-publication-lease.js";
import { and, eq, isNull, ne, or, sql } from "drizzle-orm";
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
import type { DbTransaction } from "./chat-channels/runtime-types.js";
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

export const GITHUB_REVIEW_CHECK_HEAD_POLL_MS = 5_000;
export const GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS = 300_000;
const UNCHANGED_HEAD_POLL_LIMIT = Math.ceil(Math.log2(GITHUB_REVIEW_CHECK_MAX_HEAD_POLL_MS / GITHUB_REVIEW_CHECK_HEAD_POLL_MS));

/** A check that a worker may still publish. */
const openCheck = sql`(${chatActions.status} = 'received' or (${chatActions.status} = 'failed' and ${chatActions.result}->>'retryable' = 'true'))`;
const runtimeGeneration = (endpoint: Pick<typeof chatEndpoints.$inferSelect, "setup">) =>
  (endpoint.setup as { runtimeGeneration?: number }).runtimeGeneration ?? 0;

/** Check status follows the ordinary chat delivery/task/run. This outbox never
 * schedules an agent. Assessments are published by the governed review tool. */
export function githubReviewCheckService(db: Db, fetchImpl = fetch) {
  async function enqueue(
    endpoint: typeof chatEndpoints.$inferSelect,
    event: GitHubReviewEventContext,
    admitted: boolean,
    reason: string,
    // The transaction that claimed the head for this request, and the ended review it replaces.
    request?: { tx: DbTransaction; replacesReviewId?: string },
  ) {
    const [config] = await (request?.tx ?? db)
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
    // The label rules say which pull requests this bot reviews at all. One
    // outside them gets no check, which GitHub would show as not passing,
    // whichever reason refused it: an earlier rule can give the reason.
    if (!admitted && (policy.requiredLabels.some(label => !event.labels.includes(label)) ||
      policy.excludedLabels.some(label => event.labels.includes(label)))) return;
    // GitHub does not merge a draft, and marking it ready sends a new event
    // that is admitted on its own. A refused draft gets no check.
    if (event.draft && !admitted) return;
    const checkName = resolveGitHubReviewCheckName(policy.checkName);
    const insert = async (tx: DbTransaction) => {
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
            checkName,
            ...(request?.replacesReviewId ? { replacesReviewId: request.replacesReviewId } : {}),
            runtimeGeneration: runtimeGeneration(endpoint),
          },
          status: "received",
        })
        .onConflictDoNothing()
        .returning({ id: chatActions.id });
      // The request that holds the head has its only live check. The checks
      // before it are retired with it, so no worker writes for them again.
      if (request && inserted) await tx.update(chatActions).set({
        status: "cancelled",
        result: { code: "review_replaced", replacedBy: inserted.id },
        updatedAt: new Date(),
      }).where(and(
        eq(chatActions.companyId, endpoint.companyId),
        eq(chatActions.endpointId, endpoint.id),
        sql`${chatActions.kind} = 'github_review_check'`,
        openCheck,
        sql`${chatActions.payload}->'event'->>'repositoryId' = ${event.repositoryId}`,
        sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(event.pullNumber)}`,
        sql`${chatActions.payload}->'event'->>'headSha' = ${event.headSha}`,
        ne(chatActions.id, inserted.id),
      ));
    };
    await (request ? insert(request.tx) : db.transaction(insert));
  }
  /**
   * An event that finds a live request for its head leaves that request's check
   * live too. A closed pull request ends only the check, so an event after the
   * reopen takes it up again. A worker that read the pull request as closed and
   * has not cancelled the check yet finds the row changed and leaves it.
   */
  async function keep(tx: DbTransaction, endpoint: typeof chatEndpoints.$inferSelect, event: GitHubReviewEventContext, deliveryId: string) {
    const check = and(
      eq(chatActions.companyId, endpoint.companyId),
      eq(chatActions.endpointId, endpoint.id),
      eq(chatActions.kind, "github_review_check"),
      eq(chatActions.providerActionId, `github-check:${deliveryId}`),
    );
    const [resumed] = await tx.update(chatActions).set({ status: "received", result: null, updatedAt: new Date() }).where(and(
      check,
      eq(chatActions.status, "cancelled"),
      sql`${chatActions.result}->>'code' = 'pull_closed'`,
      sql`${chatActions.payload}->>'runtimeGeneration' = ${String(runtimeGeneration(endpoint))}`,
    )).returning({ id: chatActions.id });
    if (resumed) await notifyGitHubReviewChecks(tx, { companyId: endpoint.companyId, endpointId: endpoint.id,
      repositoryId: event.repositoryId, number: event.pullNumber });
    else await tx.update(chatActions).set({ updatedAt: new Date() }).where(and(check, openCheck));
  }
  async function dispatch({ companyId, id }: { companyId: string; id: string }, canContinue = () => true) {
    if (!canContinue()) return;
    const pendingAction = and(
      eq(chatActions.companyId, companyId),
      eq(chatActions.id, id),
      eq(chatActions.kind, "github_review_check"),
      openCheck,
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
        // A new request can retire this check while a call to GitHub is on its
        // way. Its review is written only while the check is still open, so a
        // late answer cannot bring a replaced review back.
        const commitReview = (write: (tx: DbTransaction) => Promise<void>) =>
          lease.commit(async (tx) => {
            const [open] = await tx.select({ id: chatActions.id }).from(chatActions).where(pendingAction).for("update");
            if (open) await write(tx);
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
          const { source, review, run, terminal, state, status, refused } = currentState;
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
                  ? refused ? "The model refused this review" : "Review execution did not complete" // Fork: the refusal in plain words.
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
          // Read the pull last: it can close while we look up the check.
          // A failed lookup must not prevent settling a stale or closed pull.
          const checks = fresh.result?.state !== state
            ? await request<{ check_runs: GitHubReviewCheckRun[] }>(
                `/commits/${event.headSha}/check-runs?check_name=${encodeURIComponent(checkName)}&per_page=100`,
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
            // An event since the read keeps the check: the worker then reads the pull request again.
            await lease.commit(async (tx) => {
              await tx.update(chatActions).set({
                status: "cancelled",
                result: { code: "pull_closed" },
                updatedAt: new Date(),
              }).where(and(pendingAction, sql`${chatActions}.xmin::text = ${snapshot.revision}`));
            });
            return;
          }
          let postedCheckId = typeof fresh.result?.checkId === "string" ? fresh.result.checkId : undefined;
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
            // Asked again after the reads. The pull request's publication lease keeps
            // a write already sent ahead of the write of the check that replaces this one.
            const [open] = await db.select({ id: chatActions.id }).from(chatActions).where(pendingAction);
            if (!open) return;
            const posted = await request<{ id: number; html_url: string }>(
              updateCheck ? `/check-runs/${check.id}` : "/check-runs",
              {
                method: updateCheck ? "PATCH" : "POST",
                body: {
                  name: checkName,
                  head_sha: event.headSha,
                  external_id: externalId,
                  ...(detailsUrl ? { details_url: detailsUrl } : {}),
                  status,
                  ...(status === "completed"
                    ? { conclusion }
                    : {}),
                  output: {
                    title,
                    summary: `${title}. ${forkHead ? "Paperclip starts no work for a pull request whose head is in another repository, and a mention of the bot does not start one either." : state === "manual_required" ? "An authorized person can mention the bot to request a review of this head. Automatic review was not authorized by the bot configuration." : refused ? "The model's provider refused the text of this review, so nothing was said about the pull request. The task in Paperclip names the model and the next step." : "This check follows the assigned Paperclip agent's task execution. Only a validated assessment can produce a passing score."}\n\nCommit: ${event.headSha}`,
                  },
                },
              },
            );
            postedCheckId = String(posted.id);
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
          } else if (review && !review.checkId && postedCheckId) {
            await commitReview(async (tx) => {
              await tx
                .update(chatGitHubReviews)
                .set({ checkId: postedCheckId, updatedAt: new Date() })
                .where(
                  and(
                    eq(chatGitHubReviews.companyId, companyId),
                    eq(chatGitHubReviews.id, review.id),
                    isNull(chatGitHubReviews.checkId),
                    isNull(chatGitHubReviews.assessment),
                  ),
                );
            });
          }
          const savedPolls = Number(fresh.result?.unchangedPolls);
          // Fork: a missing successor must not inherit the five-minute head backoff.
          const unchangedPolls = !currentState.retryDecisionPending && fresh.status === "received" && fresh.result?.state === state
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
                  attempts: 0,
                  retryable: true,
                  unchangedPolls,
                  ...(currentState.retryDecisionPending ? { retryDecisionPending: true } : {}),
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
  return { enqueue, keep, processPending, repairSupersededReviews,
    registerCheckWork: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) =>
      registerGitHubReviewCheckWork(db, coordinator, (id, canContinue, companyId) => dispatch({ companyId, id }, canContinue), canRun),
  };
}
