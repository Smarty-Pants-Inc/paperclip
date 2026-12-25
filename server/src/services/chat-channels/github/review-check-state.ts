import { githubRetryDecisionPending } from "./retry-decision.fork.js";
import { createHash } from "node:crypto";
import { and, asc, desc, eq, exists, isNotNull, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, chatDeliveries, chatEndpoints, chatEndpointResources,
  chatGitHubConfigurations, chatGitHubReviews, chatMessageLinks, companies,
  heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike, type GitHubReviewEventContext } from "@paperclipai/shared";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";
import { PROVIDER_POLICY_REFUSAL } from "../../native-runtime/native-provider-failure.js";
import { GITHUB_REVIEW_SWEEP_GRACE_MS, isReassessment, reviewWakeState } from "./review-sweep.js";
import { closedBeforeRun, closedInboundWakeQuery } from "./response-run-state.js";
import { preparedStatement, preparedStatements } from "../../prepared-statements.js";

type PublishedAssessmentShape = "base" | "issue" | "exclude" | "issue_exclude";

// Fork: a previous server in a rolling restart does not signal its decision.
// Its grace runs from the durable finish time, never from a worker restart.
const LOSS_GRACE_MS = 10_000;
const RETRY_CHAIN_LIMIT = 16;
/** Fork: how many of the task's runs since the review's first are read for the review's own. What goes on from it comes soon after it. */
const TASK_RUNS_LIMIT = 200;

const publishedAssessmentCandidatesStatements = preparedStatements((db: DbOrTransaction, shape: PublishedAssessmentShape) =>
  db
    .select()
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.companyId, sql.placeholder("companyId")),
        eq(chatGitHubReviews.endpointId, sql.placeholder("endpointId")),
        eq(chatGitHubReviews.repositoryId, sql.placeholder("repositoryId")),
        eq(chatGitHubReviews.pullNumber, sql.placeholder("pullNumber")),
        eq(chatGitHubReviews.headSha, sql.placeholder("headSha")),
        sql`${chatGitHubReviews.state} = 'completed'`,
        isNotNull(chatGitHubReviews.assessment),
        isNotNull(chatGitHubReviews.checkId),
        ...(shape === "issue" || shape === "issue_exclude"
          ? [eq(chatGitHubReviews.issueId, sql.placeholder("issueId"))]
          : []),
        ...(shape === "exclude" || shape === "issue_exclude"
          ? [sql`${chatGitHubReviews.runId} is distinct from ${sql.placeholder("excludeRunId")}`]
          : []),
      ),
    )
    .orderBy(desc(chatGitHubReviews.createdAt))
    .limit(10)
    .prepare(`github_review_check_published_candidates_${shape}`),
);

const assessmentPublicationStatement = preparedStatement((db: DbOrTransaction) =>
  db
    .select({ id: chatActions.id })
    .from(chatActions)
    .where(
      and(
        eq(chatActions.companyId, sql.placeholder("companyId")),
        eq(chatActions.endpointId, sql.placeholder("endpointId")),
        sql`${chatActions.kind} = 'github_review_publication'`,
        eq(chatActions.providerActionId, sql.placeholder("providerActionId")),
        sql`${chatActions.status} = 'processed'`,
      ),
    )
    .limit(1)
    .prepare("github_review_check_assessment_publication"),
);

const reviewCheckSourceStatement = preparedStatement((db) =>
  db
    .select({
      endpoint: chatEndpoints,
      resource: chatEndpointResources,
      configuration: chatGitHubConfigurations.configuration,
      companyPrefix: companies.issuePrefix,
      withinClaimGrace: sql<boolean>`${sql.placeholder("actionCreatedAt")}::timestamptz >
        clock_timestamp() - ${`${GITHUB_REVIEW_SWEEP_GRACE_MS} milliseconds`}::interval`,
    })
    .from(chatEndpoints)
    .innerJoin(companies, eq(companies.id, chatEndpoints.companyId))
    .innerJoin(
      chatGitHubConfigurations,
      eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
    )
    .innerJoin(
      chatEndpointResources,
      eq(chatEndpointResources.endpointId, chatEndpoints.id),
    )
    .where(
      and(
        eq(chatEndpoints.id, sql.placeholder("endpointId")),
        eq(chatEndpoints.companyId, sql.placeholder("companyId")),
        eq(chatEndpointResources.providerResourceId, sql.placeholder("repository")),
      ),
    )
    .prepare("github_review_check_source"),
);

export const latestReviewStatement = preparedStatement((db) =>
  db
    .select()
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.companyId, sql.placeholder("companyId")),
        eq(chatGitHubReviews.endpointId, sql.placeholder("endpointId")),
        eq(chatGitHubReviews.repositoryId, sql.placeholder("repositoryId")),
        eq(chatGitHubReviews.pullNumber, sql.placeholder("pullNumber")),
        eq(chatGitHubReviews.headSha, sql.placeholder("headSha")),
      ),
    )
    .orderBy(desc(chatGitHubReviews.createdAt), desc(chatGitHubReviews.id))
    .limit(1)
    .prepare("github_review_check_latest_review"),
);

const runByIdStatement = preparedStatement((db) =>
  db
    .select({
      id: heartbeatRuns.id,
      createdAt: heartbeatRuns.createdAt,
      status: heartbeatRuns.status,
      errorCode: heartbeatRuns.errorCode,
      finishedAt: heartbeatRuns.finishedAt,
      hasClosedWake: exists(closedInboundWakeQuery(db, {
        companyId: sql.placeholder("companyId"), endpointId: sql.placeholder("endpointId"),
        issueId: sql.placeholder("issueId"), agentId: sql.placeholder("agentId"),
      })),
    })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, sql.placeholder("runId")), eq(heartbeatRuns.companyId, sql.placeholder("companyId"))))
    .prepare("github_review_check_run_by_id"),
);

// Fork: a run goes on with an earlier one as its retry, or as the server's own continuation after a failed or refused turn.
const earlierRunId = sql<string | null>`coalesce(${heartbeatRuns.retryOfRunId}::text, ${heartbeatRuns.contextSnapshot} #>> '{nativeStatusRetry,sourceRunId}')`;

/** Fork: that continuation is saved with the decision, before its run exists. It names the run that it goes on with. */
const owedContinuationsStatement = preparedStatement((db) =>
  db.select({ sourceRunId: sql<string | null>`${agentWakeupRequests.payload} #>> '{_paperclipWakeContext,nativeStatusRetry,sourceRunId}'` }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, sql.placeholder("companyId")), sql`${agentWakeupRequests.requestedByActorId} = 'native-status-committer'`,
    sql`${agentWakeupRequests.status} in ('queued', 'claimed')`, sql`${agentWakeupRequests.payload}->>'issueId' = ${sql.placeholder("issueId")}`,
    sql`${agentWakeupRequests.payload}->>'retryCause' = 'native_run_failed'`)).prepare("github_review_check_owed_continuations"),
);

// By the task's own column: only a native run has a typed refusal, and heartbeat_runs_company_native_issue_created_idx finds these
// few rows, from the review's run on. A read by the task in the context depends on a much larger index, and walks the whole table without it.
const taskRunsStatement = preparedStatement((db) =>
  db.select({ id: heartbeatRuns.id, earlierRunId, reason: sql<string | null>`${heartbeatRuns.resultJson}->>'finalizationReasonCode'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, sql.placeholder("companyId")), eq(heartbeatRuns.nativeIssueId, sql.placeholder("issueId")),
      sql`${heartbeatRuns.createdAt} >= (select review_run.created_at from heartbeat_runs review_run where review_run.id = ${sql.placeholder("runId")} and review_run.company_id = ${sql.placeholder("companyId")})`))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id)).limit(TASK_RUNS_LIMIT)
    .prepare("github_review_check_task_runs"),
);

/** Fork: the review's own run and what goes on from it, newest first. Other work on the same task, such as a person's message
 * there, is not the review. */
export async function runsOfReview(db: Db, companyId: string, issueId: string, runId: string) {
  const runs = await taskRunsStatement(db).execute({ companyId, issueId, runId }), read = new Set(runs.map(run => run.id)), own = new Set([runId]);
  for (const run of runs) {
    // A run between them that was not a native one is not among these: it is looked up by its id.
    let earlier = run.earlierRunId;
    for (let hop = 0; earlier && !own.has(earlier) && !read.has(earlier) && hop < RETRY_CHAIN_LIMIT; hop++)
      earlier = (await runRetryOfStatement(db).execute({ runId: earlier, companyId }))[0]?.retryOfRunId ?? null;
    if (earlier && own.has(earlier)) own.add(run.id);
  }
  return runs.filter(run => own.has(run.id)).reverse();
}

// The live runs of the review's task that retry an earlier run. Their status
// list and task expression match `heartbeat_runs_company_live_ctx_issue_idx`.
const liveRetryAttemptsStatement = preparedStatement((db) =>
  db
    .select({ id: heartbeatRuns.id, status: heartbeatRuns.status, retryOfRunId: earlierRunId }) // Fork: or continue it.
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, sql.placeholder("companyId")),
        sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`,
        sql`coalesce(${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId') = ${sql.placeholder("issueId")}`,
        sql`${earlierRunId} is not null`, // Fork: a retry or a continuation.
      ),
    )
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
    .limit(RETRY_CHAIN_LIMIT)
    .prepare("github_review_check_live_retry_attempts"),
);

const runRetryOfStatement = preparedStatement((db) =>
  db
    .select({ retryOfRunId: earlierRunId }) // Fork: or the run it continues.
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, sql.placeholder("runId")), eq(heartbeatRuns.companyId, sql.placeholder("companyId"))))
    .prepare("github_review_check_run_retry_of"),
);

/** A review run that ended without success can have an automatic retry
 * (`retryOfRunId`, perhaps through earlier retries that also failed), for
 * example after the run was lost at a server restart. While that retry is
 * queued, scheduled or running, the review is not over: the check follows the
 * live attempt, so it stays in progress and the retry's verdict completes it.
 * A retry runs for the same task, so the task's live runs are read through the
 * live-task index and each one is traced back to the review's run by id. */
async function liveRetryOfReviewRun(
  db: Db,
  companyId: string,
  issueId: string,
  run: { id: string; status: string; errorCode: string | null; finishedAt: Date | null },
) {
  if (!["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) return;
  const lost = run.errorCode === "process_lost" || run.errorCode === "server_shutdown_interrupted";
  const pending = lost && ((run.finishedAt && run.finishedAt.getTime() + LOSS_GRACE_MS > Date.now())
    || await githubRetryDecisionPending(db, companyId, issueId));
  const attempts = await liveRetryAttemptsStatement(db).execute({ companyId, issueId });
  for (const attempt of attempts) {
    let parentId = attempt.retryOfRunId;
    for (let hop = 0; parentId && hop < RETRY_CHAIN_LIMIT; hop++) {
      if (parentId === run.id) return attempt.status;
      parentId = (await runRetryOfStatement(db).execute({ runId: parentId, companyId }))[0]?.retryOfRunId ?? null;
    }
  }
  if (pending) return "deciding";
  // Fork: a continuation that the review's own runs are owed.
  const owed = await owedContinuationsStatement(db).execute({ companyId, issueId });
  if (!owed.length) return undefined;
  const own = new Set([run.id, ...(await runsOfReview(db, companyId, issueId, run.id)).map(one => one.id)]);
  return owed.some(({ sourceRunId }) => sourceRunId && own.has(sourceRunId)) ? "deciding" : undefined;
}

const deliveryCommentsStatement = preparedStatement((db) =>
  db
    .select({ commentId: chatMessageLinks.commentId })
    .from(chatDeliveries)
    .innerJoin(
      chatMessageLinks,
      eq(chatMessageLinks.deliveryId, chatDeliveries.id),
    )
    .where(
      and(
        eq(chatDeliveries.companyId, sql.placeholder("companyId")),
        eq(chatDeliveries.endpointId, sql.placeholder("endpointId")),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${sql.placeholder("deliveryId")}`,
        isNotNull(chatMessageLinks.commentId),
      ),
    )
    .prepare("github_review_check_delivery_comments"),
);

const wakeCommentRunStatement = preparedStatement((db) =>
  db
    .select({ id: heartbeatRuns.id, status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt,
      errorCode: heartbeatRuns.errorCode, finishedAt: heartbeatRuns.finishedAt })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, sql.placeholder("companyId")),
        eq(heartbeatRuns.agentId, sql.placeholder("agentId")),
        sql`(${heartbeatRuns.contextSnapshot}->>'wakeCommentId') = any(${sql.placeholder("commentIds")}::text[])`,
      ),
    )
    .orderBy(desc(heartbeatRuns.createdAt))
    .limit(1)
    .prepare("github_review_check_wake_comment_run"),
);

const deliveryStateStatement = preparedStatement((db) =>
  db
    .select({ id: chatDeliveries.id, state: chatDeliveries.state })
    .from(chatDeliveries)
    .where(
      and(
        eq(chatDeliveries.companyId, sql.placeholder("companyId")),
        eq(chatDeliveries.endpointId, sql.placeholder("endpointId")),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${sql.placeholder("deliveryId")}`,
      ),
    )
    .limit(1)
    .prepare("github_review_check_delivery_state"),
);

export function githubPublicationActionKey(issueId: string, operation: string, key: string) {
  const digest = createHash("sha256").update(JSON.stringify(key)).digest("hex");
  return `github_publication:${issueId}:${operation}:${digest}`;
}

export async function publishedGitHubAssessmentForHead(
  db: DbOrTransaction,
  target: {
    companyId: string;
    endpointId: string;
    repositoryId: string;
    pullNumber: number;
    headSha: string;
    issueId?: string;
    excludeRunId?: string;
  },
) {
  const shape: PublishedAssessmentShape =
    target.issueId && target.excludeRunId
      ? "issue_exclude"
      : target.issueId
        ? "issue"
        : target.excludeRunId
          ? "exclude"
          : "base";
  const candidates = await publishedAssessmentCandidatesStatements(db, shape).execute({
    companyId: target.companyId,
    endpointId: target.endpointId,
    repositoryId: target.repositoryId,
    pullNumber: target.pullNumber,
    headSha: target.headSha,
    ...(target.issueId ? { issueId: target.issueId } : {}),
    ...(target.excludeRunId ? { excludeRunId: target.excludeRunId } : {}),
  });
  for (const candidate of candidates) {
    if (!candidate.assessment?.complete || !candidate.checkId) continue;
    // A check ID alone may refer to a lifecycle check published before the
    // assessment. Use the durable receipt of the completed assessment write.
    const [publication] = await assessmentPublicationStatement(db).execute({
      companyId: target.companyId,
      endpointId: target.endpointId,
      providerActionId: githubPublicationActionKey(candidate.issueId, "assessment", candidate.id),
    });
    if (publication) return candidate;
  }
  return null;
}

/** A rider can lack a primary comment match. Conversely, a later retry
 * can carry the same comment under a different wake before it binds. */
export async function githubReviewWakeRun(db: Db, target: {
  companyId: string; endpointId: string; agentId: string; deliveryId: string;
}, linked: Awaited<ReturnType<typeof reviewWakeState>>["run"]) {
  const commentIds = [...new Set((await deliveryCommentsStatement(db).execute(target)).map(link => link.commentId!))];
  if (!commentIds.length) return linked;
  const [run] = await wakeCommentRunStatement(db).execute({
    companyId: target.companyId, agentId: target.agentId, commentIds,
  });
  return run && (!linked || run.createdAt > linked.createdAt) ? run : linked;
}

/** Marker admission and the sweep of an author request share the check's decision gap.
 * Look only at this receipt's run, not a later run on the task. */
export async function reviewRecoveryPending(db: Db, endpoint: EndpointRow, review: typeof chatGitHubReviews.$inferSelect) {
  const { companyId, issueId } = review;
  const target = { companyId, issueId, endpointId: endpoint.id, agentId: endpoint.assignedAgentId };
  const wake = !review.runId && isUuidLike(review.deliveryId)
    ? await reviewWakeState(db, endpoint, review.deliveryId) : undefined;
  if (wake?.retryPending) return true;
  const run = review.runId
    ? (await runByIdStatement(db).execute({ ...target, runId: review.runId }))[0]
    : await githubReviewWakeRun(db, { ...target, deliveryId: review.event.deliveryId }, wake?.run);
  return !!run && (["running", "queued", "scheduled_retry"].includes(run.status) ||
    !!await liveRetryOfReviewRun(db, companyId, issueId, run));
}

export async function githubReviewCheckState(db: Db, action: typeof chatActions.$inferSelect) {
  const event = action.payload.event as GitHubReviewEventContext;
  const [source] = await reviewCheckSourceStatement(db).execute({
    endpointId: action.endpointId,
    companyId: action.companyId,
    repository: event.repository,
    actionCreatedAt: action.createdAt.toISOString(),
  });
  if (
    !source ||
    !source.configuration.toolsEnabled ||
    !["active", "verifying"].includes(source.endpoint.status) ||
    !source.resource.enabled ||
    source.resource.availability !== "available" ||
    String(source.resource.metadata?.providerRepositoryId) !==
      event.repositoryId ||
    ((source.endpoint.setup as { runtimeGeneration?: number })
      .runtimeGeneration ?? 0) !== action.payload.runtimeGeneration
  ) {
    return { disposition: "connection_changed" as const };
  }
  const head = {
    companyId: action.companyId,
    endpointId: action.endpointId,
    repositoryId: event.repositoryId,
    pullNumber: event.pullNumber,
    headSha: event.headSha,
  };
  const [review] = await latestReviewStatement(db).execute(head);
  if (review?.assessment) return { disposition: "assessment_owns_check" as const, reviewId: review.id };
  const authorRequest = review && isReassessment(review.event);
  const isDiscussionCorrection =
    review && (review.event.event === "mention" || review.event.event === "comment");
  if (review && (authorRequest || isDiscussionCorrection)) {
    const published = await publishedGitHubAssessmentForHead(db, {
      companyId: action.companyId,
      endpointId: action.endpointId,
      repositoryId: event.repositoryId,
      pullNumber: event.pullNumber,
      headSha: event.headSha,
      issueId: review.issueId,
      // A steer can share the published turn. Keep the existing exclusion
      // for ordinary discussion, not for the author's proof request.
      excludeRunId: authorRequest ? undefined : review.runId ?? undefined,
    });
    if (published) return { disposition: "assessment_owns_check" as const, reviewId: published.id };
  }
  // An older or refused action must not publish or bind a run on behalf
  // of a restart. Likewise a marker action cannot bind a later reopen.
  if (review && review.event.deliveryId !== event.deliveryId) {
    if (event.event === "reassess") return { disposition: "superseded" as const };
    if (authorRequest) {
      if (!action.payload.admitted) return { disposition: "superseded" as const };
      // An ordinary check can precede even its delivery. Read that delivery
      // before its receipt, then compare owners after seeing the receipt:
      // it may have committed since we read the marker above.
      const [delivery] = await deliveryStateStatement(db).execute({ ...head, deliveryId: event.deliveryId });
      if (delivery) {
        const [receipt] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
          eq(chatGitHubReviews.companyId, action.companyId), eq(chatGitHubReviews.endpointId, action.endpointId),
          eq(chatGitHubReviews.deliveryId, delivery.id),
        )).limit(1);
        if (receipt) {
          const [newest] = await latestReviewStatement(db).execute(head);
          if (newest?.event.deliveryId !== event.deliveryId) return { disposition: "superseded" as const };
        } else if (["processed", "filtered", "failed"].includes(delivery.state)) {
          return { disposition: "superseded" as const };
        }
      } else if (!source.withinClaimGrace) {
        // Admission can stop between saving the check and saving its delivery.
        // Only a missing delivery expires; an open one can still take ownership.
        return { disposition: "superseded" as const };
      }
      return { disposition: "awaiting_receipt" as const };
    }
  }
  const boundRun = review?.runId
    ? (await runByIdStatement(db).execute({
        runId: review.runId, companyId: action.companyId, endpointId: action.endpointId,
        issueId: review.issueId, agentId: source.endpoint.assignedAgentId,
      }))[0]
    : undefined;
  const wake = authorRequest && review && !boundRun && isUuidLike(review.deliveryId)
    ? await reviewWakeState(db, source.endpoint, review.deliveryId) : undefined;
  const owner = review?.event.deliveryId;
  const sweptAgain = typeof owner === "string" && owner.startsWith("review-sweep:");
  const run = boundRun ?? (review ? await githubReviewWakeRun(db, {
    companyId: action.companyId, endpointId: action.endpointId, agentId: source.endpoint.assignedAgentId,
    deliveryId: sweptAgain ? owner : event.deliveryId,
  }, wake?.run) : undefined);
  // Fork: follow the retry for display only. The worker saves run.id on the
  // review; only the review tools may bind a new attempt to its own verdict.
  const retry = review && run ? await liveRetryOfReviewRun(db, action.companyId, review.issueId, run) : undefined;
  // A bound run already supplies the state unless an older closed request might
  // supersede this check. An unadmitted action without a review is always manual.
  const needsDelivery = review ? !boundRun || boundRun.hasClosedWake : action.payload.admitted;
  const delivery = needsDelivery
    ? (await deliveryStateStatement(db).execute({
        companyId: action.companyId,
        endpointId: action.endpointId,
        deliveryId: event.deliveryId,
      }))[0]
    : undefined;
  // The newest review owns the head's single check. An older skipped delivery
  // finishes its own action without publishing over that check, even when the
  // newest review already has a run. Match the projection worker's tie-break.
  const currentDelivery = review?.deliveryId === delivery?.id;
  const skipped = review && delivery && (!run || !currentDelivery) && source.endpoint.assignedAgentId
    && await closedBeforeRun(db, { companyId: action.companyId, endpointId: action.endpointId,
      issueId: review.issueId, deliveryId: delivery.id, agentId: source.endpoint.assignedAgentId });
  if (skipped && !currentDelivery) return { disposition: "superseded" as const };
  // A denied reopen has no inbound wake of its own. It cannot restart the
  // completed check of the last admitted delivery on this same head.
  if (action.payload.admitted === false && review && !currentDelivery && !run &&
      isUuidLike(review.deliveryId) && source.endpoint.assignedAgentId &&
      await closedBeforeRun(db, { companyId: action.companyId, endpointId: action.endpointId,
        issueId: review.issueId, deliveryId: review.deliveryId, agentId: source.endpoint.assignedAgentId }))
    return { disposition: "superseded" as const };
  const admissionEnded =
    !review &&
    (delivery?.state === "filtered" || delivery?.state === "failed");
  const terminal = Boolean(skipped) || (!run && !!wake?.endedWithoutRun) ||
    !retry && !!run &&
    [
      "succeeded",
      "failed",
      "cancelled",
      "timed_out",
      "interrupted",
    ].includes(run.status);
  const state: (typeof chatGitHubReviews.$inferSelect)["state"] =
    (!action.payload.admitted && !review) || admissionEnded
      ? "manual_required"
      : terminal
        ? run?.status === "succeeded"
          ? "incomplete"
          : "error"
        : (retry ?? run?.status) === "running"
          ? "running"
          : "queued";
  // Report both queued and running reviews as `in_progress` on GitHub so the
  // check appears in "In progress checks" with a live timer rather than
  // looking stalled in "Pending checks" alongside unstarted required statuses.
  // Internal `state` still distinguishes `"queued"` from `"running"`.
  const status =
    state === "running" || state === "queued"
      ? "in_progress"
      : "completed";
  // Fork: the provider refused the review's text, and no other model could take it.
  const refused = state === "error" && !!review && !!run
    && (await runsOfReview(db, action.companyId, review.issueId, run.id))[0]?.reason === PROVIDER_POLICY_REFUSAL;
  return { disposition: "publish" as const, source, review, run, terminal, state, status, refused,
    retryDecisionPending: retry === "deciding" || !!wake?.retryPending };
}
