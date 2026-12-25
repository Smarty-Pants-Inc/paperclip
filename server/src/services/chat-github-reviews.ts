import { maskFileKeys } from "./masked-patches.fork.js";
import { notifyGitHubReviewProjection } from "./chat-channels/github/review-projection-work.js";
import { notifyGitHubReviewChecks } from "./chat-channels/github/review-check-work.js";
import { githubPublicationActionKey, publishedGitHubAssessmentForHead } from "./chat-channels/github/review-check-state.js";
import { notifyChatResponseAvailability } from "./chat-response-availability.js";
import { githubRunReplyState } from "./chat-run-publications.js";
import { stageReceiptReactionRemovals } from "./chat-receipt-reactions.js";
import { chatRunSourceMessageId } from "./chat-channels/run-origin.js";
import { boundRunIssueId } from "./run-task-binding.js";
import {
  GitHubPublicationLeaseLost,
  withGitHubPublicationLease,
} from "./chat-github-publication-lease.js";
import { runtimePublicOrigin } from "./cloud-runtime-identity.js";
import { projectSafeChatPublicationText } from "./chat-publication-projection.js";
import { githubReviewCheckService } from "./chat-github-checks.js";
import {
  githubReviewAllowsBoardMetadata,
  githubReviewCheckTarget,
  type GitHubReviewCheckRun,
  type GitHubReviewPullHead,
} from "./chat-github-review-check-target.js";
import { emitChatChannelMessageAfterCommit } from "./chat-channels/telemetry.js";
import { githubReviewSummary } from "./chat-channels/github/review-heading.js";
import {
  parsePublishGitHubArtifactInput,
  parseReadGitHubArtifactsInput,
  publishGitHubPullRequestArtifact,
  readGitHubPullRequestArtifacts,
  resolveGitHubArtifactBodyFromAttachment,
} from "./chat-channels/github/pr-artifacts.js";
import { readCurrentGitHubWakeLabels } from "./chat-channels/github/wake-authority.js";
import { githubPublicationRetry, GITHUB_INLINE_RETRY_WINDOW_MS, GITHUB_INLINE_MAX_ATTEMPTS } from "./chat-channels/github/retry.js";
import { createHash } from "node:crypto";
import { githubResponseCommentService, writeGitHubResponseComment } from "./chat-github-response-comments.js";
import { and, desc, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { z } from "zod";
import {
  toolInvocations,
  agents,
  chatActions,
  chatConversations,
  chatDeliveries,
  chatEndpointResources,
  chatEndpoints,
  chatGitHubConfigurations,
  chatGitHubReviews,
  chatMessageLinks,
  companies,
  heartbeatRuns,
  issues,
  projects,
  type Db,
} from "@paperclipai/db";
import {
  githubCommitSchema,
  resolveGitHubReviewCheckName,
  type GitHubAutomaticEventContext,
  type GitHubReviewEventContext,
  type GitHubReviewPolicy,
} from "@paperclipai/shared";
import { HttpError, conflict, forbidden, notFound } from "../errors.js";
import {
  githubBotRepositoryClient,
  githubBotRequest,
} from "./chat-github-client.js";
import { githubChatPrincipalAccess } from "./chat-github-access.js";
import {
  effectiveGitHubReviewPolicy,
  githubCompleteCoverageGap,
  githubReviewConclusion,
  githubReviewPathIsExcluded,
  githubReviewLineIsInPatch,
  githubReviewFindingIsEnabled,
  githubReviewSummaryWithFindings,
  validateGitHubReviewAssessment,
} from "./chat-github-review-policy.js";
import {
  isIssueWithinLowTrustBoundary,
  resolveCoreTrustPreset,
} from "./trust-preset-resolver.js";
import {
  GITHUB_DURABLE_PUBLICATION_TOOLS,
  githubBotToolsForSession,
} from "./chat-github-tools.js";
import { toolAccessPolicyService } from "./tool-access-policy.js";
import {
  githubAutomaticAdmission,
  githubPreviousAssessment,
} from "./chat-github-events.js";
import { logActivity } from "./activity-log.js";
import { githubReleaseHeadGuard, githubReleasePcrEdges } from "./chat-channels/github/release-ledger.js";
import { deferredChatWakeDeclineForError, findIndependentInboundChatWake, recordDeferredChatWakeDecline, resumeDeferredChatWake } from "./durable-chat-wakeup.js";
import { PersistedExecutionWaitRefusal } from "./deferred-execution-wait.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { logger } from "../middleware/logger.js";
import {
  traceGitHubProviderRetryWait,
  traceGitHubPublication,
  traceGitHubPublicationFetch,
  type GitHubPublicationPreflight,
} from "./chat-github-publication-tracing.js";

type Session = {
  companyId: string;
  agentId: string | null;
  issueId: string | null;
  runId: string | null;
};
type Pull = GitHubReviewPullHead & {
  number: number;
  title: string;
  body: string | null;
  state: string;
  merged?: boolean;
  draft: boolean;
  base: { sha: string; ref: string };
  user: { id: number; login: string; type: string };
  labels: Array<{ name: string }>;
};
type File = {
  filename: string;
  previous_filename?: string;
  patch?: string;
  status: string;
  additions: number;
  deletions: number;
};
const hash = (value: unknown) =>
  createHash("sha256")
    .update(
      JSON.stringify(value, (_key, entry) =>
        entry && typeof entry === "object" && !Array.isArray(entry)
          ? Object.fromEntries(
              Object.keys(entry)
                .sort()
                .map((key) => [key, entry[key]]),
            )
          : entry,
      ),
    )
    .digest("hex");
const marker = (kind: string, key: string) =>
  `<!-- paperclip-${kind}:${hash(key)} -->`;

// Order of a PR's assessments. One assessment counts after
// another by publication, not by submission: `publication_sequence` is
// stamped once, in the commit that marks the assessment's publication
// `processed`. The submit, processed and failed/cancelled commits take the
// PR's order lock exclusively; readers that act on the order take it shared.
type OrderWriter = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];
export type GitHubReviewOrderScope = {
  companyId: string;
  endpointId: string;
  repositoryId: string;
  pullNumber: number;
};
export async function lockGitHubReviewOrder(
  tx: OrderWriter,
  scope: GitHubReviewOrderScope,
  mode: "exclusive" | "shared" = "exclusive",
) {
  const key = `github-review-order:${scope.endpointId}:${scope.repositoryId}:${scope.pullNumber}`;
  await tx.execute(
    mode === "shared"
      ? sql`select pg_advisory_xact_lock_shared(hashtextextended(${key}, 0))`
      : sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`,
  );
}
const assessmentActionKey = (review: { issueId: string; id: string }) =>
  `github_publication:${review.issueId}:assessment:${hash(review.id)}`;
/** Takes the PR's order lock for an assessment publication; null for other operations. */
async function lockAssessmentOrder(
  tx: OrderWriter,
  action: { companyId: string; endpointId: string; payload: Record<string, unknown> },
) {
  if (action.payload.operation !== "assessment" || typeof action.payload.reviewId !== "string") return null;
  const [review] = await tx
    .select({
      id: chatGitHubReviews.id,
      companyId: chatGitHubReviews.companyId,
      endpointId: chatGitHubReviews.endpointId,
      repositoryId: chatGitHubReviews.repositoryId,
      pullNumber: chatGitHubReviews.pullNumber,
    })
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.id, action.payload.reviewId),
        eq(chatGitHubReviews.companyId, action.companyId),
        eq(chatGitHubReviews.endpointId, action.endpointId),
      ),
    );
  if (!review) return null;
  await lockGitHubReviewOrder(tx, review);
  return review;
}
/**
 * Call only while holding the PR's order lock exclusively. Allocates once and
 * returns the review's sequence (the existing one on a repeated commit).
 */
async function allocatePublicationSequence(
  tx: OrderWriter,
  review: GitHubReviewOrderScope & { id: string },
): Promise<number | null> {
  await tx
    .update(chatGitHubReviews)
    .set({
      publicationSequence: sql`(select coalesce(max(peer.publication_sequence), 0) + 1 from chat_github_reviews peer
        where peer.company_id = ${review.companyId} and peer.endpoint_id = ${review.endpointId}
          and peer.repository_id = ${review.repositoryId} and peer.pull_number = ${review.pullNumber})`,
    })
    .where(
      and(
        eq(chatGitHubReviews.id, review.id),
        eq(chatGitHubReviews.companyId, review.companyId),
        isNull(chatGitHubReviews.publicationSequence),
      ),
    );
  const [stamped] = await tx
    .select({ sequence: chatGitHubReviews.publicationSequence })
    .from(chatGitHubReviews)
    .where(eq(chatGitHubReviews.id, review.id));
  return stamped?.sequence ?? null;
}

export const GITHUB_REVIEW_WRITER_RETURN_KIND = "github_review_writer_return";
/**
 * Return states in which the writer's run already accepted a turn carrying the
 * return. Only `delivered_full` counts as full delivery; all three decide
 * `retired_by` versus `superseded`.
 */
export const GITHUB_REVIEW_RETURN_ACCEPTED_STATES: readonly string[] = [
  "delivered_full",
  "delivered_partial",
  "notice_only",
];
export type GitHubReviewOrderSettlement = "effective" | "unsettled" | "void";
export type GitHubReviewReturnOrder = {
  reviewId: string | null;
  sequence: number | null;
  /** Assessments on the PR published after this one, or not published: how each settled. */
  peers: Array<{ reviewId: string; sequence: number | null; settlement: GitHubReviewOrderSettlement }>;
} & (
  | { decision: "current" }
  | { decision: "unsettled"; pendingReviewIds: string[] }
  | { decision: "superseded" | "retired_by"; byReviewId: string; bySequence: number }
  | { decision: "void"; reason: "return_missing" | "review_missing" | "not_published" }
);

/**
 * Where a return's assessment stands in its PR's order. The return row's
 * `payload.reviewId` names the assessment; `result.state` says whether a turn
 * already accepted it.
 *
 * At a gate (admission, claim, seal, or a continuation), call it inside the
 * gate's transaction with the default `lock: "shared"`, after the task, run,
 * return, work-product, endpoint, resource and config locks, and before the
 * non-blocking registration lock. The writers stamp a sequence in the same
 * commit that makes an assessment effective, so `lock: "none"` gives a
 * consistent snapshot for read-only surfaces.
 *
 * Retirement after delivery is derived, never written: a delivered return has
 * no later gate, and the commit that publishes a newer assessment does not
 * touch lower return rows (that would invert the gates' lock order). So a
 * delivered return reads `retired_by` the highest later sequence on its PR
 * whenever one exists, and any continuation the ledger admits for it ends at
 * its gate.
 *
 * - `superseded` / `retired_by`: an assessment published later on the same PR
 *   (higher `publication_sequence`). `retired_by` when this return was already
 *   delivered. Terminal; no wake.
 * - `unsettled`: another assessment on the PR is stored but its publication is
 *   still `received` or retryable `failed`. Hold the return.
 * - `void`: this return's own assessment was never published. Terminal.
 * - `current`: deliverable as far as order goes.
 *
 * Cancelled and non-retryable failed publications are void: they neither hold
 * nor supersede. A processed assessment with no sequence (published before the
 * column existed) sorts before every stamped one.
 */
export async function readReturnOrder(
  tx: OrderWriter,
  returnId: string,
  options: { lock?: "shared" | "none" } = {},
): Promise<GitHubReviewReturnOrder> {
  const [row] = await tx
    .select({ companyId: chatActions.companyId, endpointId: chatActions.endpointId, payload: chatActions.payload, result: chatActions.result })
    .from(chatActions)
    .where(and(eq(chatActions.id, returnId), eq(chatActions.kind, GITHUB_REVIEW_WRITER_RETURN_KIND)));
  const reviewId = typeof row?.payload.reviewId === "string" ? row.payload.reviewId : null;
  if (!row || !reviewId) return { reviewId, sequence: null, peers: [], decision: "void", reason: "return_missing" };
  const [review] = await tx
    .select({
      id: chatGitHubReviews.id,
      companyId: chatGitHubReviews.companyId,
      endpointId: chatGitHubReviews.endpointId,
      repositoryId: chatGitHubReviews.repositoryId,
      pullNumber: chatGitHubReviews.pullNumber,
    })
    .from(chatGitHubReviews)
    .where(and(
      eq(chatGitHubReviews.id, reviewId),
      eq(chatGitHubReviews.companyId, row.companyId),
      eq(chatGitHubReviews.endpointId, row.endpointId),
    ));
  if (!review) return { reviewId, sequence: null, peers: [], decision: "void", reason: "review_missing" };
  if (options.lock !== "none") await lockGitHubReviewOrder(tx, review, "shared");
  const [own] = await tx
    .select({ sequence: chatGitHubReviews.publicationSequence })
    .from(chatGitHubReviews)
    .where(eq(chatGitHubReviews.id, review.id));
  const sequence = own?.sequence ?? null;
  if (sequence === null) return { reviewId, sequence, peers: [], decision: "void", reason: "not_published" };
  // Only later-published or not-yet-published assessments can bear on this one.
  const candidates = await tx
    .select({
      id: chatGitHubReviews.id,
      issueId: chatGitHubReviews.issueId,
      sequence: chatGitHubReviews.publicationSequence,
    })
    .from(chatGitHubReviews)
    .where(and(
      eq(chatGitHubReviews.companyId, review.companyId),
      eq(chatGitHubReviews.endpointId, review.endpointId),
      eq(chatGitHubReviews.repositoryId, review.repositoryId),
      eq(chatGitHubReviews.pullNumber, review.pullNumber),
      sql`${chatGitHubReviews.id} <> ${review.id}`,
      sql`${chatGitHubReviews.assessment} is not null`,
      or(isNull(chatGitHubReviews.publicationSequence), gt(chatGitHubReviews.publicationSequence, sequence)),
    ));
  const unstamped = candidates.filter(candidate => candidate.sequence === null);
  const actions = unstamped.length
    ? await tx
        .select({ providerActionId: chatActions.providerActionId, status: chatActions.status, result: chatActions.result })
        .from(chatActions)
        .where(and(
          eq(chatActions.companyId, review.companyId),
          eq(chatActions.endpointId, review.endpointId),
          eq(chatActions.kind, "github_review_publication"),
          inArray(chatActions.providerActionId, unstamped.map(assessmentActionKey)),
        ))
    : [];
  const byKey = new Map(actions.map(action => [action.providerActionId, action]));
  const peers = candidates.map(candidate => {
    if (candidate.sequence !== null)
      return { reviewId: candidate.id, sequence: candidate.sequence, settlement: "effective" as const };
    const action = byKey.get(assessmentActionKey(candidate));
    // No publication intent means the assessment can never publish: void.
    const settlement: GitHubReviewOrderSettlement = !action
      ? "void"
      : action.status === "processed"
        ? "effective"
        : action.status === "received" || (action.status === "failed" && action.result?.retryable === true)
          ? "unsettled"
          : "void";
    return { reviewId: candidate.id, sequence: null, settlement };
  });
  const later = peers
    .filter((peer): peer is typeof peer & { sequence: number } => peer.sequence !== null)
    .sort((a, b) => b.sequence - a.sequence)[0];
  if (later) {
    const delivered = GITHUB_REVIEW_RETURN_ACCEPTED_STATES.includes(String(row.result?.state ?? ""));
    return {
      reviewId, sequence, peers,
      decision: delivered ? "retired_by" : "superseded",
      byReviewId: later.reviewId,
      bySequence: later.sequence,
    };
  }
  const pendingReviewIds = peers.filter(peer => peer.settlement === "unsettled").map(peer => peer.reviewId);
  if (pendingReviewIds.length) return { reviewId, sequence, peers, decision: "unsettled", pendingReviewIds };
  return { reviewId, sequence, peers, decision: "current" };
}
const readSchema = z
  .object({
    section: z.enum([
      "metadata",
      "files",
      "comments",
      "reviews",
      "changes_since_review",
    ]),
    page: z.number().int().min(1).max(100).default(1),
  })
  .strict();
const commentSchema = z
  .object({
    body: z.string().trim().min(1).max(24000),
    idempotencyKey: z.string().min(1).max(160),
  })
  .strict();
const formalSchema = commentSchema
  .extend({
    event: z.enum(["APPROVE", "REQUEST_CHANGES"]),
    reviewedCommit: githubCommitSchema,
  })
  .strict();

// Only automatic scheduling filters can retire a review. A lost identity,
// sponsor, repository or tool grant still needs the normal authority refusal.
const automaticReviewFilters = new Set([
  "mentions_only", "guest_automatic_reviews_disabled", "event_disabled", "draft", "bot_author",
  "author_not_included", "author_excluded", "branch_excluded", "required_label_missing", "label_excluded",
]);
const reviewNotAdmitted = "github_review_no_longer_admitted";

export type StopSupersededGitHubReviewRun = (runId: string) => Promise<{ status: string } | null>;

export function githubChatReviewService(
  db: Db,
  fetchImpl = fetch,
  stopSupersededRun?: StopSupersededGitHubReviewRun,
) {
  async function scope(session: Session, publishing = false, requestFetch = fetchImpl) {
    if (!session.agentId || !session.issueId || !session.runId)
      throw forbidden(
        "GitHub bot tools require an active assigned-agent task run",
      );
    const [run] = await db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, session.runId),
          eq(heartbeatRuns.companyId, session.companyId),
          eq(heartbeatRuns.agentId, session.agentId),
        ),
      );
    const taskId = run ? boundRunIssueId(run) : null;
    if (
      !run ||
      taskId !== session.issueId ||
      (!publishing && run.status !== "running") ||
      (publishing && !["running", "succeeded"].includes(run.status))
    )
      throw forbidden("This task run is no longer authorized");
    const commentId = await chatRunSourceMessageId(db, run, { allowLegacyWakeComment: true, provider: "github" });
    const [source] =
      typeof commentId === "string"
        ? await db
            .select({
              conversation: chatConversations,
              delivery: chatDeliveries,
              endpoint: chatEndpoints,
              resource: chatEndpointResources,
              config: chatGitHubConfigurations,
            })
            .from(chatMessageLinks)
            .innerJoin(
              chatDeliveries,
              eq(chatDeliveries.id, chatMessageLinks.deliveryId),
            )
            .innerJoin(
              chatConversations,
              eq(chatConversations.id, chatMessageLinks.conversationId),
            )
            .innerJoin(
              chatEndpoints,
              eq(chatEndpoints.id, chatConversations.endpointId),
            )
            .innerJoin(
              chatEndpointResources,
              eq(chatEndpointResources.id, chatConversations.resourceId),
            )
            .innerJoin(
              chatGitHubConfigurations,
              eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
            )
            .where(
              and(
                eq(chatMessageLinks.companyId, session.companyId),
                eq(chatMessageLinks.commentId, commentId),
                eq(chatConversations.issueId, session.issueId),
                eq(chatEndpoints.assignedAgentId, session.agentId),
                eq(chatEndpoints.provider, "github"),
              ),
            )
        : [];
    if (
      !source ||
      !source.delivery.principalId ||
      !source.config.configuration.toolsEnabled ||
      !["active", "verifying"].includes(source.endpoint.status) ||
      !source.resource.enabled ||
      source.resource.availability !== "available"
    )
      throw forbidden(
        "This run has no active GitHub bot capability for its conversation",
      );
    const access = await githubChatPrincipalAccess(
      db,
      source.endpoint,
      source.delivery.principalId,
    );
    if (!access?.allowed)
      throw forbidden("The initiating GitHub person is no longer authorized");
    const automatic = (source.delivery.normalizedEvent.githubAutomatic ?? source.delivery.normalizedEvent.githubIssue) as
      { context: GitHubAutomaticEventContext } | undefined;
    if (automatic) {
      const { context } = automatic;
      const automaticReview = source.delivery.normalizedEvent.githubAutomatic && !source.delivery.normalizedEvent.githubManual
        && "pullNumber" in context && source.delivery.state === "processed";
      let admission = await githubAutomaticAdmission(db, source.endpoint, context);
      // A delayed wake can be admitted on refreshed labels without rewriting
      // the webhook. Recheck the same open head before retiring that review.
      if (automaticReview && (admission?.reason === "required_label_missing" || admission?.reason === "label_excluded")) {
        const { labels } = await readCurrentGitHubWakeLabels(db, requestFetch, {
          companyId: session.companyId, endpointId: source.endpoint.id, deliveryId: source.delivery.id,
          repositoryId: context.repositoryId, repository: context.repository, pullNumber: context.pullNumber, headSha: context.headSha,
        });
        admission = await githubAutomaticAdmission(db, source.endpoint, { ...context, labels });
      }
      if (!admission?.allowed) {
        if (!publishing && automaticReview && admission && automaticReviewFilters.has(admission.reason)) {
          throw forbidden(
            `The current reviewer settings exclude this automatic review (${admission.reason}). ` +
            "Stop this review and finish the task as done. Do not block the task, retry the review tools, " +
            "post a review as a comment, or ask anyone to request a review.",
            { reasonCode: reviewNotAdmitted, admissionReason: admission.reason, retryable: false },
          );
        }
        throw forbidden("Automatic GitHub task authority is no longer available");
      }
    }
    const repositoryId = String(
      source.resource.metadata?.providerRepositoryId ?? "",
    );
    const repository = source.resource.providerResourceId;
    if (
      !/^[1-9][0-9]*$/.test(repositoryId) ||
      !/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repository)
    )
      throw conflict(
        "Refresh the bot's repository access before using its tools",
      );
    const match =
      /^github:([^:]+):(?:(issue):)?([1-9][0-9]*)(?::rc:([1-9][0-9]*))?$/.exec(
        source.conversation.externalThreadId,
      );
    if (!match || match[1]!.toLowerCase() !== repository.toLowerCase())
      throw forbidden("Invalid task repository binding");
    const [agent] = await db
      .select()
      .from(agents)
      .where(
        and(
          eq(agents.companyId, session.companyId),
          eq(agents.id, session.agentId),
        ),
      );
    const [issue] = await db
      .select()
      .from(issues)
      .where(
        and(
          eq(issues.companyId, session.companyId),
          eq(issues.id, session.issueId),
        ),
      );
    if (!agent || !issue || issue.assigneeAgentId !== agent.id)
      throw forbidden("The assigned agent changed");
    const [project] = issue.projectId
      ? await db
          .select()
          .from(projects)
          .where(
            and(
              eq(projects.companyId, session.companyId),
              eq(projects.id, issue.projectId),
            ),
          )
      : [];
    const trust = resolveCoreTrustPreset({
      companyId: session.companyId,
      agent,
      issue,
      project,
      run: {
        companyId: session.companyId,
        executionPolicy: run.contextSnapshot?.executionPolicy,
      },
    });
    if (trust.kind === "denied")
      throw forbidden("The agent's trust policy is incomplete");
    // The caller's task/run binding is fixed; never export credentials. Review
    // submissions are governed output, not authority to mutate other tasks.
    if (
      trust.kind === "low_trust_review" &&
      (!(trust.boundary.allowedToolClasses ?? []).includes("github.pr.read") ||
        !isIssueWithinLowTrustBoundary(trust.boundary, issue))
    )
      throw forbidden(
        "The low-trust boundary does not permit GitHub review tools",
      );
    return {
      ...source,
      run,
      agent,
      issue,
      access,
      repositoryId,
      repository,
      number: Number(match[3]),
      isIssue: !!match[2],
      replyId: match[4] ?? null,
      policy: effectiveGitHubReviewPolicy(
        source.config.configuration,
        repositoryId,
      ),
    };
  }
  async function client(
    // Fork: held recovery uses the same repository client and bounded pull read as begin_review.
    source: { endpoint: { companyId: string; id: string }; repositoryId: string; repository: string },
    requestFetch = fetchImpl,
    traceRetryWait?: typeof traceGitHubProviderRetryWait,
  ) {
    const github = await githubBotRepositoryClient(
      db,
      source.endpoint.companyId,
      source.endpoint.id,
      source.repositoryId,
      requestFetch,
      traceRetryWait,
    );
    const prefix = `/repos/${source.repository.split("/").map(encodeURIComponent).join("/")}`;
    return {
      prefix,
      request: <T>(
        path: string,
        options?: Parameters<typeof githubBotRequest>[3],
      ) =>
        github<T>(`${prefix}${path}`, options),
    };
  }
  // Fork: a second push may arrive while Stop is in flight. Never use the
  // previous observation to choose the next run after a recovery hold.
  async function heldReviewHead(target: { companyId: string; endpointId: string; repositoryId: string; repository: string; number: number }) {
    const api = await client({ ...target, endpoint: { companyId: target.companyId, id: target.endpointId } });
    const pull = await api.request<Pull>(`/pulls/${target.number}`);
    return pull.number === target.number && pull.state === "open" ? pull.head.sha : null;
  }
  async function supersededAutomaticReview(
    source: Awaited<ReturnType<typeof scope>>,
    requestedCommit: string,
    pull: Pull,
  ) {
    const currentCommit = pull.head.sha;
    const closed = pull.state === "closed";
    // A webhook in flight is useful context. Stopping the current run
    // requires a separate wake that has passed inbound admission.
    const deliveries = closed || requestedCommit === currentCommit ? [] : await db
      .select({ id: chatDeliveries.id }).from(chatDeliveries).where(and(
        eq(chatDeliveries.companyId, source.endpoint.companyId),
        eq(chatDeliveries.endpointId, source.endpoint.id),
        or(eq(chatDeliveries.conversationId, source.conversation.id), isNull(chatDeliveries.conversationId)),
        gt(chatDeliveries.createdAt, source.delivery.createdAt),
        inArray(chatDeliveries.state, ["received", "processing", "processed", "retry"]),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'repositoryId' = ${source.repositoryId}`,
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'pullNumber' = ${String(source.number)}`,
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'headSha' = ${currentCommit}`,
      ));
    const wakeScope = {
      companyId: source.run.companyId, agentId: source.run.agentId, issueId: source.issue.id, runId: source.run.id,
      endpointId: source.endpoint.id, conversationId: source.conversation.id,
      sessionGeneration: source.conversation.sessionGeneration,
    };
    const deliveryIds = deliveries.map(delivery => delivery.id);
    // Fork: remember the exact wake for the live head before issuing Stop. A
    // withdrawal must not make an earlier, unrelated push its replacement.
    const wakeId = !stopSupersededRun || !deliveryIds.length ? await findIndependentInboundChatWake(db, wakeScope, deliveryIds)
      : await db.transaction(async tx => {
        const [owner] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, wakeScope.companyId),
          eq(issues.id, wakeScope.issueId), eq(issues.executionRunId, wakeScope.runId))).for("update");
        if (!owner) return null;
        const selected = await findIndependentInboundChatWake(tx as unknown as Db, wakeScope, deliveryIds);
        if (!selected) return null;
        const [bound] = await tx.update(heartbeatRuns).set({
          resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('supersedingReviewWakeId', ${selected}::text)`,
        }).where(and(eq(heartbeatRuns.id, wakeScope.runId), eq(heartbeatRuns.companyId, wakeScope.companyId),
          eq(heartbeatRuns.agentId, wakeScope.agentId), eq(heartbeatRuns.status, "running"),
          sql`coalesce(${heartbeatRuns.resultJson}->>'supersedingReviewWakeId', ${selected}) = ${selected}`))
          .returning({ id: heartbeatRuns.id });
        return bound ? selected : null;
      });
    const newer = deliveries.length > 0;
    if (wakeId && stopSupersededRun) {
      const stopped = await stopSupersededRun(source.run.id).then(
        result => result?.status === "cancelled",
        () => {
          logger.warn({ runId: source.run.id }, "Superseded GitHub review stop did not settle");
          return false;
        },
      );
      // The inbound owner reauthorizes the exact wake after Stop. An execution
      // hold already carries a reason. Other refusals need a recovery receipt.
      if (stopped) {
        const wake = { requestId: wakeId, companyId: source.run.companyId,
          agentId: source.run.agentId, issueId: source.issue.id };
        await resumeDeferredChatWake(db, { ...wake, recoverySweep: true })
          .catch(error => error instanceof PersistedExecutionWaitRefusal ? undefined : deferredChatWakeDeclineForError(error))
          .then(decline => decline && recordDeferredChatWakeDecline(db, wake, decline))
          .catch(() => {
            logger.warn({ requestId: wakeId }, "Could not record queued GitHub review recovery");
          });
      }
    }
    const target = requestedCommit === currentCommit
      ? `This automatic review was requested for ${requestedCommit.slice(0, 7)}, and `
      : `This automatic review was requested for an older pull request head (${requestedCommit.slice(0, 7)}). ` +
        `The pull request now points to ${currentCommit.slice(0, 7)}, and `;
    const next = closed
      ? "the pull request is already merged or closed, so no review is needed. Stop this review and finish the task as done"
      : wakeId
        ? "a newer automatic review for that commit is already queued on this task. Stop this run and leave the task " +
          "open for the queued review"
        : newer
          ? "a newer automatic review request for that commit was received. Stop this run and leave the task open while " +
            "Paperclip processes that request"
          : "no newer automatic review is queued for it, so this review is no longer needed. Stop this review and finish " +
            "the task as done";
    const completionEvidence = closed || (!wakeId && !newer)
      ? " In paperclip_finish, cite the reviewed pull request and this response in evidence. " +
        "Leave artifacts empty. Do not register the reviewed pull request as a work product."
      : "";
    return conflict(
      `${target}${next}: do not call review tools again, do not post the review as an ordinary comment, ` +
        `and do not block the task or ask anyone to request a review.${completionEvidence}`,
      {
        reasonCode: "github_review_superseded",
        retryable: false,
        requestedCommit,
        currentCommit,
        newerReviewQueued: Boolean(wakeId),
        pullRequestClosed: closed,
      },
    );
  }
  async function publishedAssessmentForCorrection(
    source: Awaited<ReturnType<typeof scope>>,
    pull: Pull,
  ) {
    if (source.delivery.normalizedEvent.githubAutomatic || pull.state !== "open") {
      return null;
    }
    return publishedGitHubAssessmentForHead(db, {
      companyId: source.endpoint.companyId,
      endpointId: source.endpoint.id,
      repositoryId: source.repositoryId,
      pullNumber: source.number,
      headSha: pull.head.sha,
      issueId: source.issue.id,
      excludeRunId: source.run.id,
    });
  }

  async function existingReviewForRun(
    source: Awaited<ReturnType<typeof scope>>,
    pull: Pull,
  ) {
    const [existing] = await db
      .select()
      .from(chatGitHubReviews)
      .where(
        and(
          eq(chatGitHubReviews.companyId, source.endpoint.companyId),
          eq(chatGitHubReviews.endpointId, source.endpoint.id),
          eq(chatGitHubReviews.issueId, source.issue.id),
          eq(chatGitHubReviews.headSha, pull.head.sha),
          eq(chatGitHubReviews.runId, source.run.id),
        ),
      )
      .orderBy(desc(chatGitHubReviews.createdAt))
      .limit(1);
    return existing ?? null;
  }

  function reviewRowMetadata(
    source: Awaited<ReturnType<typeof scope>>,
    pull: Pull,
  ) {
    const manual = source.delivery.normalizedEvent.githubManual as
      | {
          policy: GitHubReviewPolicy;
          revision: number;
          event: "mention" | "comment";
        }
      | undefined;
    const automatic = source.delivery.normalizedEvent.githubAutomatic as
      | {
          context: GitHubReviewEventContext;
          policy: GitHubReviewPolicy;
          revision: number;
        }
      | undefined;
    const event: GitHubReviewEventContext = {
      event: manual?.event ?? "mention",
      deliveryId: source.delivery.id,
      repositoryId: source.repositoryId,
      repository: source.repository,
      pullNumber: source.number,
      title: pull.title,
      body: pull.body ?? "",
      headSha: pull.head.sha,
      baseSha: pull.base.sha,
      baseBranch: pull.base.ref,
      draft: pull.draft,
      author: {
        id: String(pull.user.id),
        login: pull.user.login,
        isBot: pull.user.type === "Bot",
      },
      sender: {
        id: String(
          (source.delivery.normalizedEvent.principal as { externalId?: string })
            ?.externalId ?? "",
        ),
        login: String(
          (source.delivery.normalizedEvent.principal as { handle?: string })
            ?.handle ?? "",
        ),
      },
      labels: pull.labels.map((l) => l.name),
      ...(automatic ? automatic.context : {}),
    };
    return {
      deliveryId: `run:${source.run.id}:${pull.head.sha}`,
      configurationRevision:
        manual?.revision ?? automatic?.revision ?? source.config.revision,
      policySnapshot: manual?.policy ?? automatic?.policy ?? source.policy,
      event,
    };
  }

  async function reviewForHead(
    source: Awaited<ReturnType<typeof scope>>,
    pull: Pull,
  ) {
    const [prior] = await db
      .select()
      .from(chatGitHubReviews)
      .where(
        and(
          eq(chatGitHubReviews.companyId, source.endpoint.companyId),
          eq(chatGitHubReviews.endpointId, source.endpoint.id),
          eq(chatGitHubReviews.issueId, source.issue.id),
          eq(chatGitHubReviews.headSha, pull.head.sha),
        ),
      )
      .orderBy(desc(chatGitHubReviews.createdAt))
      .limit(1);
    if (prior && prior.runId === source.run.id) return prior;
    if (prior && !prior.runId && prior.deliveryId === source.delivery.id) {
      const [claimed] = await db.transaction(async tx => {
        await notifyGitHubReviewProjection(tx, { companyId: source.endpoint.companyId, endpointId: source.endpoint.id });
        await notifyGitHubReviewChecks(tx, { companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
          repositoryId: source.repositoryId, number: source.number });
        return tx
          .update(chatGitHubReviews)
          .set({ runId: source.run.id, state: "running", updatedAt: new Date() })
          .where(
            and(
              eq(chatGitHubReviews.id, prior.id),
              isNull(chatGitHubReviews.runId),
            ),
          )
          .returning();
      });
      if (claimed) return claimed;
      return reviewForHead(source, pull);
    }
    const meta = reviewRowMetadata(source, pull);
    const [review] = await db.transaction(async tx => {
      await notifyGitHubReviewChecks(tx, { companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
        repositoryId: source.repositoryId, number: source.number });
      return tx
        .insert(chatGitHubReviews)
        .values({
          companyId: source.endpoint.companyId,
          endpointId: source.endpoint.id,
          issueId: source.issue.id,
          runId: source.run.id,
          repositoryId: source.repositoryId,
          repository: source.repository,
          pullNumber: source.number,
          headSha: pull.head.sha,
          deliveryId: meta.deliveryId,
          configurationRevision: meta.configurationRevision,
          policySnapshot: meta.policySnapshot,
          event: meta.event,
          state: "running",
        })
        .onConflictDoNothing()
        .returning();
    });
    if (review) {
      await githubReviewCheckService(db, fetchImpl).enqueue(
        source.endpoint,
        meta.event,
        true,
        "authorized_manual_request",
      );
      return review;
    }
    const [existing] = await db
      .select()
      .from(chatGitHubReviews)
      .where(
        and(
          eq(chatGitHubReviews.endpointId, source.endpoint.id),
          eq(chatGitHubReviews.deliveryId, meta.deliveryId),
        ),
      );
    return existing!;
  }

  async function stage(
    source: Awaited<ReturnType<typeof scope>>,
    operation: string,
    payload: Record<string, unknown>,
    key: string,
    invocationId: string | undefined,
    toolName: string,
    parameters: unknown,
    writer: Db | Parameters<Parameters<Db["transaction"]>[0]>[0] = db,
  ): Promise<string> {
    if (writer === db) return db.transaction(tx => stage(source, operation, payload, key, invocationId, toolName, parameters, tx));
    const actionKey = githubPublicationActionKey(source.issue.id, operation, key);
    await notifyChatResponseAvailability(writer, { companyId: source.endpoint.companyId, issueId: source.issue.id });
    await notifyDeliveryWork(writer, DELIVERY_QUEUES.chatGitHubPublications);
    const values = {
      companyId: source.endpoint.companyId,
      endpointId: source.endpoint.id,
      conversationId: source.conversation.id,
      principalId: source.delivery.principalId,
      deliveryId: source.delivery.id,
      kind: "github_review_publication",
      providerActionId: actionKey,
      payload: {
        version: 1,
        operation,
        invocationId,
        toolName,
        parameters,
        runtimeGeneration:
          (source.endpoint.setup as { runtimeGeneration?: number })
            .runtimeGeneration ?? 0,
        session: {
          companyId: source.endpoint.companyId,
          agentId: source.agent.id,
          issueId: source.issue.id,
          runId: source.run.id,
        },
        ...payload,
      },
      status: "received",
    };
    const [action] = await writer
      .insert(chatActions)
      .values(values)
      .onConflictDoNothing()
      .returning();
    if (!action) {
      const [existing] = await writer
        .select()
        .from(chatActions)
        .where(
          and(
            eq(chatActions.endpointId, source.endpoint.id),
            eq(chatActions.providerActionId, actionKey),
          ),
        );
      if (
        !existing ||
        hash({ ...existing.payload, invocationId: undefined }) !==
          hash({ ...values.payload, invocationId: undefined })
      )
        throw conflict(
          "This publication key was already used for different content",
          { reasonCode: "github_idempotency_conflict" },
        );
      return existing.id;
    }
    return action.id;
  }
  async function receipt(actionId: string) {
    const [action] = await traceGitHubPublication("receipt.read", async () => db
      .select({ status: chatActions.status, result: chatActions.result })
      .from(chatActions)
      .where(eq(chatActions.id, actionId)));
    return {
      actionId,
      status: action?.status ?? "received",
      receipt: action?.result ?? null,
    };
  }
  function publicationIsDue(action: { status: string; result: Record<string, unknown> | null }) {
    return action.status === "received" || (action.status === "failed" && action.result?.retryable === true &&
      Date.parse(String(action.result.retryAt)) <= Date.now());
  }
  async function publishAndWait(actionId: string, deadline: number) {
    let failures = 0;
    while (Date.now() < deadline) {
      await traceGitHubPublication("attempt", () => processPublication(actionId));
      const result = await receipt(actionId);
      if (result.status !== "received" && !(result.status === "failed" && result.receipt?.retryable === true)) return result;
      if (result.status === "failed") failures++;
      const delay = result.status === "received" ? 1000 : Math.max(0, Date.parse(String(result.receipt?.retryAt)) - Date.now());
      if (!Number.isFinite(delay) || Date.now() + delay >= deadline || failures >= GITHUB_INLINE_MAX_ATTEMPTS) return result;
      await traceGitHubPublication(result.status === "received" ? "wait.pending" : "wait.retry",
        () => new Promise<void>(resolve => setTimeout(resolve, delay)));
    }
    return receipt(actionId);
  }
  async function readPublicationReceipt(session: Session, name: string, input: unknown, invocationId: string) {
    const source = await scope(session);
    const [action] = await db.select().from(chatActions).where(and(
      eq(chatActions.companyId, session.companyId), eq(chatActions.endpointId, source.endpoint.id),
      eq(chatActions.conversationId, source.conversation.id), eq(chatActions.kind, "github_review_publication"),
      sql`${chatActions.payload}->>'invocationId' = ${invocationId}`, sql`${chatActions.payload}->>'toolName' = ${name}`,
    ));
    if (!action) return null;
    const binding = action.payload.session as Session;
    if (binding.companyId !== session.companyId || binding.agentId !== session.agentId || binding.runId !== session.runId ||
      binding.issueId !== session.issueId || hash(action.payload.parameters) !== hash(input))
      throw conflict("This GitHub invocation is bound to a different publication");
    await assertPublicationAuthority(source, action);
    const result = await receipt(action.id);
    if (name !== "submit_review") return result;
    const [review] = await db.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.companyId, session.companyId), eq(chatGitHubReviews.id, String(action.payload.reviewId)),
      eq(chatGitHubReviews.runId, session.runId!), eq(chatGitHubReviews.endpointId, source.endpoint.id),
    ));
    if (!review?.assessment) throw conflict("GitHub publication assessment is unavailable");
    return { reviewId: review.id, ...result, score: review.assessment.score, conclusion: review.conclusion };
  }
  async function execute(
    session: Session,
    name: string,
    input: unknown,
    invocationId?: string,
  ): Promise<Record<string, unknown>> {
    const deadline = Date.now() + GITHUB_INLINE_RETRY_WINDOW_MS;
    const tracePreflight = <T>(phase: GitHubPublicationPreflight, work: () => Promise<T>) =>
      name === "submit_review" ? traceGitHubPublication(`preflight.${phase}`, work) : work();
    let source;
    try {
      source = await tracePreflight("scope", () => scope(session));
    } catch (error) {
      // As with a superseded head, the repeatable preflight has a definitive
      // outcome. No provider write started or needs recovery.
      if (name !== "begin_review" || !(error instanceof HttpError)) throw error;
      const details = error.details as Record<string, unknown> | undefined;
      if (details?.reasonCode !== reviewNotAdmitted) throw error;
      return { status: "not_admitted", message: error.message, ...details };
    }
    if (
      invocationId &&
      (GITHUB_DURABLE_PUBLICATION_TOOLS as readonly string[]).includes(name)
    ) {
      const [existing] = await db.select().from(chatActions).where(and(
        eq(chatActions.companyId, session.companyId), eq(chatActions.endpointId, source.endpoint.id),
        eq(chatActions.conversationId, source.conversation.id), eq(chatActions.kind, "github_review_publication"),
        sql`${chatActions.payload}->>'invocationId' = ${invocationId}`,
        sql`${chatActions.payload}->>'toolName' = ${name}`,
      ));
      if (existing) {
        const binding = existing.payload.session as Session;
        if (binding.companyId !== session.companyId || binding.agentId !== session.agentId ||
          binding.runId !== session.runId || binding.issueId !== session.issueId || hash(existing.payload.parameters) !== hash(input))
          throw conflict("This GitHub invocation is bound to a different publication");
        const result = await publishAndWait(existing.id, deadline);
        if (name !== "submit_review") return result;
        const [review] = await db.select().from(chatGitHubReviews).where(and(
          eq(chatGitHubReviews.companyId, session.companyId), eq(chatGitHubReviews.id, String(existing.payload.reviewId)),
          eq(chatGitHubReviews.runId, session.runId!), eq(chatGitHubReviews.endpointId, source.endpoint.id),
        ));
        if (!review?.assessment) throw conflict("GitHub publication assessment is unavailable");
        return { reviewId: review.id, ...result, score: review.assessment.score, conclusion: review.conclusion };
      }
    }
    const api = await tracePreflight("token", () => name === "submit_review"
      ? client(source, traceGitHubPublicationFetch(fetchImpl), traceGitHubProviderRetryWait)
      : client(source));
    if (name === "comment" || name === "update_comment") {
      const parsed = commentSchema.parse(input);
      const actionId = await stage(
        source,
        name,
        parsed,
        parsed.idempotencyKey,
        invocationId,
        name,
        input,
      );
      return publishAndWait(actionId, deadline);
    }
    if (source.isIssue)
      throw conflict(
        "This task is bound to a GitHub issue. Pull request review tools require a PR conversation.",
        { reasonCode: "github_review_requires_pull_request" },
      );
    const pull = await tracePreflight("pull", () => api.request<Pull>(`/pulls/${source.number}`));
    const automatic = source.delivery.normalizedEvent.githubAutomatic as
      { context: GitHubReviewEventContext } | undefined;
    // A repository can merge a change before its review finishes. The merged
    // head is the reviewed head, so its review still finishes and publishes.
    if (automatic && (automatic.context.headSha !== pull.head.sha || (pull.state === "closed" && pull.merged !== true))) {
      const refusal = await supersededAutomaticReview(source, automatic.context.headSha, pull);
      // begin_review is a repeatable preflight, and the run was just stopped
      // here. A thrown refusal is recorded as a failed write, which the
      // recovery fence reads as an unconfirmed outcome for every linked
      // successor. Return the refusal as the call's definitive result.
      if (name === "begin_review")
        return { status: "superseded", message: refusal.message, ...(refusal.details as Record<string, unknown>) };
      throw refusal;
    }
    if (name === "read_pull_request") {
      const parsed = readSchema.parse(input);
      if (parsed.section === "metadata") {
        const configuration = (source.delivery.normalizedEvent.githubManual ??
          source.delivery.normalizedEvent.githubAutomatic) as
          { policy: GitHubReviewPolicy; revision: number } | undefined;
        const publishedForHead = await publishedAssessmentForCorrection(source, pull);
        const previous = publishedForHead ?? await githubPreviousAssessment(
          db,
          source.endpoint,
          source.repositoryId,
          source.number,
        );
        return {
          untrusted: true,
          pull,
          reviewPolicy: configuration?.policy ?? source.policy,
          configurationRevision:
            configuration?.revision ?? source.config.revision,
          canCorrectPublishedAssessment: Boolean(publishedForHead),
          previousAssessment: previous
            ? {
                reviewedCommit: previous.headSha,
                assessment: previous.assessment,
                taskId: previous.issueId,
                runId: previous.runId,
              }
            : null,
        };
      }
      if (parsed.section === "changes_since_review") {
        const previous = await githubPreviousAssessment(
          db,
          source.endpoint,
          source.repositoryId,
          source.number,
        );
        if (!previous)
          return {
            untrusted: true,
            items: [],
            priorReviewedCommit: null,
            reviewedCommit: pull.head.sha,
            guidance:
              "No previous assessment. Read all current pull request files.",
          };
        const comparison = await api.request<{
          files?: File[];
          status: string;
          total_commits: number;
        }>(`/compare/${previous.headSha}...${pull.head.sha}?per_page=1&page=1`);
        const files = comparison.files ?? [];
        return {
          untrusted: true,
          priorReviewedCommit: previous.headSha,
          reviewedCommit: pull.head.sha,
          status: comparison.status,
          totalCommits: comparison.total_commits,
          items: files.filter(
            (file) =>
              !githubReviewPathIsExcluded(file.filename, source.policy) &&
              !githubReviewPathIsExcluded(
                file.previous_filename ?? file.filename,
                source.policy,
              ),
          ),
          potentiallyTruncated: files.length >= 300,
          guidance:
            "GitHub limits comparison files to 300. This delta is supporting context; read all current PR files before claiming complete coverage. Force pushes can change ancestry.",
        };
      }
      const route =
        parsed.section === "comments"
          ? `/issues/${source.number}/comments`
          : `/pulls/${source.number}/${parsed.section}`;
      const rows = await api.request<Array<Record<string, unknown>>>(
        `${route}?per_page=100&page=${parsed.page}`,
      );
      return {
        untrusted: true,
        items:
          parsed.section === "files"
            ? rows.filter(
                (file) =>
                  !githubReviewPathIsExcluded(
                    String(file.filename),
                    source.policy,
                  ) &&
                  !githubReviewPathIsExcluded(
                    String(file.previous_filename ?? file.filename),
                    source.policy,
                  ),
              )
            : rows,
        hasMore: rows.length === 100,
        page: parsed.page,
        reviewedCommit: pull.head.sha,
      };
    }
    if (name === "read_file") {
      const parsed = z
        .object({
          path: z.string().min(1).max(1024),
          revision: z.enum(["head", "base"]),
        })
        .strict()
        .parse(input);
      if (
        parsed.path.startsWith("/") ||
        parsed.path.split("/").includes("..") ||
        parsed.path.includes("\\") ||
        githubReviewPathIsExcluded(parsed.path, source.policy)
      )
        throw forbidden("This path is excluded from the review", {
          reasonCode: "github_review_path_excluded",
        });
      const result = await api.request<Record<string, unknown>>(
        `/contents/${parsed.path.split("/").map(encodeURIComponent).join("/")}?ref=${parsed.revision === "head" ? pull.head.sha : pull.base.sha}`,
      );
      // Fork: a file with a NUL byte is binary, as Git decides it. Its bytes say nothing to the reading agent, and as
      // base64 they are often too large for one tool result.
      if (result.encoding === "base64" && typeof result.content === "string") {
        const bytes = Buffer.from(result.content, "base64");
        if (bytes.includes(0)) {
          return { untrusted: true, path: parsed.path, encoding: "none", binary: true,
            content: `binary, ${Math.ceil(bytes.length / 1024)} KB`, sha: result.sha, size: result.size };
        }
      }
      // Provider URLs can contain credentials or direct download capabilities.
      return {
        untrusted: true,
        path: parsed.path,
        encoding: result.encoding,
        content: result.content,
        sha: result.sha,
        size: result.size,
        // Fork: the keys that are masked in a patch are masked in the file too.
        ...(result.encoding === "base64" && typeof result.content === "string" ? maskFileKeys(Buffer.from(result.content, "base64")) : {}),
      };
    }
    if (name === "begin_review") {
      const parsed = z
        .object({ reviewedCommit: githubCommitSchema })
        .strict()
        .safeParse(input);
      if (!parsed.success)
        throw new HttpError(400, "Provide the reviewedCommit from PR metadata", {
          reasonCode: "github_review_commit_invalid",
        });
      if (parsed.data.reviewedCommit !== pull.head.sha)
        throw conflict(
          "The PR head changed. Read current metadata before starting a review.",
          { reasonCode: "github_review_head_changed" },
        );
      const published = await publishedAssessmentForCorrection(source, pull);
      if (published) {
        const existing = await existingReviewForRun(source, pull);
        const policySnapshot = existing?.policySnapshot ?? reviewRowMetadata(source, pull).policySnapshot;
        return {
          reviewId: existing?.id ?? published.id,
          reviewedCommit: existing?.headSha ?? published.headSha,
          state: existing?.state ?? published.state,
          findingCategories: policySnapshot.findingCategories,
        };
      }
      const review = await reviewForHead(source, pull);
      return {
        reviewId: review.id,
        reviewedCommit: review.headSha,
        state: review.state,
        findingCategories: review.policySnapshot.findingCategories,
      };
    }
    if (name === "submit_review") {
      const { review, policySnapshot } = await tracePreflight("review", async () => {
        // A correction can be submitted directly. Keep the prior check visible
        // and defer creating a review row until the corrected assessment passes
        // validation and is staged atomically with its publication action.
        const published = await publishedAssessmentForCorrection(source, pull);
        if (published) {
          const existing = await existingReviewForRun(source, pull);
          return {
            review: existing,
            policySnapshot: existing?.policySnapshot ?? reviewRowMetadata(source, pull).policySnapshot,
          };
        }
        const active = await reviewForHead(source, pull);
        return {
          review: active,
          policySnapshot: active.policySnapshot,
        };
      });
      const assessment = validateGitHubReviewAssessment(input, pull.head.sha, {
        ...policySnapshot,
        ignoredPaths: [
          ...policySnapshot.ignoredPaths,
          ...source.policy.ignoredPaths,
        ],
      });
      const files: File[] = [];
      for (let page = 1; page <= 30; page++) {
        const batch = await tracePreflight("files", () => api.request<File[]>(
          `/pulls/${source.number}/files?per_page=100&page=${page}`,
        ));
        files.push(...batch);
        if (batch.length < 100) break;
        if (page === 30 && assessment.complete)
          throw conflict(
            "GitHub's file listing was truncated. Submit an incomplete review.",
            { reasonCode: "github_review_files_truncated" },
          );
      }
      const permittedFiles = files.filter(
        (f) =>
          !githubReviewPathIsExcluded(f.filename, source.policy) &&
          !githubReviewPathIsExcluded(
            f.previous_filename ?? f.filename,
            source.policy,
          ),
      );
      const byPath = new Map(
        permittedFiles.map((file) => [file.filename, file]),
      );
      if (
        assessment.findings.some((f) => !byPath.has(f.path)) ||
        assessment.coverage.reviewedPaths.some((path) => !byPath.has(path))
      )
        throw conflict(
          "Assessment coverage and findings must refer to this PR's allowed changed files",
          { reasonCode: "github_review_path_not_in_pr" },
        );
      const coverageGap = assessment.complete
        ? githubCompleteCoverageGap(
            permittedFiles.map((file) => file.filename),
            assessment.coverage,
          )
        : null;
      if (coverageGap)
        throw conflict(coverageGap, {
          reasonCode: "github_review_coverage_incomplete",
        });
      const unanchoredFindingIndexes = assessment.findings.flatMap((finding, index) =>
        githubReviewLineIsInPatch(byPath.get(finding.path)?.patch, finding.line, finding.side) ? [] : [index],
      );
      const summaryFindingIndexes = unanchoredFindingIndexes
        .filter(index => githubReviewFindingIsEnabled(assessment.findings[index], source.policy));
      const summaryFindings = summaryFindingIndexes.map(index => assessment.findings[index]);
      if (summaryFindings.length && !source.policy.publishSummary)
        throw conflict(
          "Summary publication is disabled. Use a line and side from GitHub's current diff for each inline finding.",
          { reasonCode: "github_review_finding_line_not_in_diff" },
        );
      githubReviewSummaryWithFindings(assessment.summary, summaryFindings);
      const publication = {
        reviewedCommit: pull.head.sha,
        ...(unanchoredFindingIndexes.length ? { unanchoredFindingIndexes } : {}),
        ...(summaryFindingIndexes.length ? { summaryFindingIndexes } : {}),
      };
      // Commit the immutable assessment and its publication together. A restart
      // must never leave a stored result with no durable publication intent.
      const conclusion = githubReviewConclusion(
        assessment,
        policySnapshot.ratingThreshold,
      );
      const nextState = assessment.complete ? "completed" : "incomplete";
      const staged = await traceGitHubPublication("stage", () => db.transaction(async (tx) => {
        // The PR's order lock comes before the review row, as in the
        // publication commits, so a repeated submit cannot deadlock with them.
        // Submission allocates no order (publication does). A correction with no
        // review row yet takes the same PR lock from its source.
        await lockGitHubReviewOrder(tx, review ?? { companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
          repositoryId: source.repositoryId, pullNumber: source.number });
        let targetId = review?.id;
        if (!targetId) {
          const meta = reviewRowMetadata(source, pull);
          const [inserted] = await tx
            .insert(chatGitHubReviews)
            .values({
              companyId: source.endpoint.companyId,
              endpointId: source.endpoint.id,
              issueId: source.issue.id,
              runId: source.run.id,
              repositoryId: source.repositoryId,
              repository: source.repository,
              pullNumber: source.number,
              headSha: pull.head.sha,
              deliveryId: meta.deliveryId,
              configurationRevision: meta.configurationRevision,
              policySnapshot: meta.policySnapshot,
              event: meta.event,
              assessment,
              conclusion,
              state: nextState,
            })
            .onConflictDoNothing()
            .returning({ id: chatGitHubReviews.id });
          if (inserted) {
            const actionId = await stage(
              source,
              "assessment",
              { reviewId: inserted.id, ...publication },
              inserted.id,
              invocationId,
              name,
              input,
              tx,
            );
            return { reviewId: inserted.id, actionId };
          }
          const [existing] = await tx
            .select({ id: chatGitHubReviews.id })
            .from(chatGitHubReviews)
            .where(
              and(
                eq(chatGitHubReviews.endpointId, source.endpoint.id),
                eq(chatGitHubReviews.deliveryId, meta.deliveryId),
              ),
            );
          targetId = existing?.id;
        }
        const [current] = targetId
          ? await tx
              .select()
              .from(chatGitHubReviews)
              .where(eq(chatGitHubReviews.id, targetId))
              .for("update")
          : [];
        if (
          !current ||
          (current.assessment && hash(current.assessment) !== hash(assessment))
        )
          throw conflict(
            "This run already submitted its assessment. Start another review to revise it.",
            { reasonCode: "github_idempotency_conflict" },
          );
        await tx
          .update(chatGitHubReviews)
          .set({
            assessment,
            conclusion,
            state: nextState,
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(chatGitHubReviews.id, current.id),
              eq(chatGitHubReviews.companyId, session.companyId),
            ),
          );
        const actionId = await stage(
          source,
          "assessment",
          { reviewId: current.id, ...publication },
          current.id,
          invocationId,
          name,
          input,
          tx,
        );
        return { reviewId: current.id, actionId };
      }));
      return {
        reviewId: staged.reviewId,
        ...(await publishAndWait(staged.actionId, deadline)),
        score: assessment.score,
        conclusion,
      };
    }
    if (name === "read_artifacts") {
      const parsed = parseReadGitHubArtifactsInput(input);
      return readGitHubPullRequestArtifacts(api, {
        repository: source.repository,
        pullNumber: source.number,
        headSha: pull.head.sha,
        input: parsed,
      });
    }
    if (name === "publish_artifact") {
      const parsed = parsePublishGitHubArtifactInput(input);
      if (parsed.reviewedCommit !== pull.head.sha)
        throw conflict("The PR head changed. Review the new commits first.", {
          reasonCode: "github_review_head_changed",
        });
      if (parsed.attachmentId) {
        await resolveGitHubArtifactBodyFromAttachment(db, {
          companyId: session.companyId,
          issueId: source.issue.id,
          attachmentId: parsed.attachmentId,
          format: parsed.format,
        });
      }
      const actionId = await stage(
        source,
        "publish_artifact",
        parsed,
        parsed.idempotencyKey,
        invocationId,
        name,
        input,
      );
      return publishAndWait(actionId, deadline);
    }
    if (name === "formal_review") {
      const parsed = formalSchema.parse(input);
      if (parsed.reviewedCommit !== pull.head.sha)
        throw conflict("The PR head changed. Review the new commits first.", {
          reasonCode: "github_review_head_changed",
        });
      assertFormalPermission(source.policy, parsed.event);
      const [assessed] = await db
        .select()
        .from(chatGitHubReviews)
        .where(
          and(
            eq(chatGitHubReviews.endpointId, source.endpoint.id),
            eq(chatGitHubReviews.issueId, source.issue.id),
            eq(chatGitHubReviews.runId, source.run.id),
            eq(chatGitHubReviews.headSha, pull.head.sha),
            eq(chatGitHubReviews.state, "completed"),
          ),
        );
      if (!assessed?.assessment?.complete)
        throw conflict("Submit a complete assessment before a formal review", {
          reasonCode: "github_review_complete_assessment_required",
        });
      const actionId = await stage(
        source,
        "formal_review",
        parsed,
        parsed.idempotencyKey,
        invocationId,
        name,
        input,
      );
      return publishAndWait(actionId, deadline);
    }
    throw notFound("Unknown GitHub bot tool");
  }
  function assertFormalPermission(
    policy: GitHubReviewPolicy,
    event: "APPROVE" | "REQUEST_CHANGES",
  ) {
    if (
      !(event === "APPROVE" ? policy.allowApprove : policy.allowRequestChanges)
    )
      throw forbidden(`Formal ${event} reviews are disabled for this bot`, {
        reasonCode: "github_formal_review_disabled",
      });
  }
  async function assertPublicationAuthority(
    source: Awaited<ReturnType<typeof scope>>,
    action: typeof chatActions.$inferSelect,
  ) {
    if (
      (source.endpoint.setup as { runtimeGeneration?: number })
        .runtimeGeneration !== action.payload.runtimeGeneration &&
      !(
        (source.endpoint.setup as { runtimeGeneration?: number })
          .runtimeGeneration === undefined &&
        action.payload.runtimeGeneration === 0
      )
    )
      throw forbidden(
        "The bot connection changed after this operation was requested",
      );
    const toolName = String(action.payload.toolName);
    const tool = (
      await githubBotToolsForSession(db, {
        companyId: source.endpoint.companyId,
        agentId: source.agent.id,
        issueId: source.issue.id,
        runId: source.run.id,
      })
    ).find(
      (tool) =>
        tool.connectionId === source.endpoint.connectionId &&
        tool.upstreamToolName === toolName,
    );
    if (!tool) throw forbidden("The bot tool is no longer available");
    const decision = await toolAccessPolicyService(db).decide({
      companyId: source.endpoint.companyId,
      actor: {
        actorType: "agent",
        actorId: source.agent.id,
        agentId: source.agent.id,
      },
      runContext: {
        heartbeatRunId: source.run.id,
        issueId: source.issue.id,
        projectId: source.issue.projectId,
      },
      request: {
        toolName: tool.name,
        applicationId: tool.applicationId,
        applicationKey: tool.applicationKey,
        connectionId: tool.connectionId,
        catalogEntryId: tool.catalogEntryId,
        providerType: tool.providerType,
        upstreamToolName: toolName,
        riskLevel: tool.risk,
        arguments: action.payload.parameters,
        sideEffecting: true,
      },
      consumeRateLimit: false,
    });
    if (decision.allowed) return;
    if (
      decision.decision === "require_approval" &&
      typeof action.payload.invocationId === "string"
    ) {
      const [invocation] = await db
        .select()
        .from(toolInvocations)
        .where(
          and(
            eq(toolInvocations.id, action.payload.invocationId),
            eq(toolInvocations.companyId, source.endpoint.companyId),
            eq(toolInvocations.runId, source.run.id),
            eq(toolInvocations.agentId, source.agent.id),
            eq(toolInvocations.connectionId, source.endpoint.connectionId),
            eq(toolInvocations.toolName, tool.name),
          ),
        );
      if (
        invocation?.approvalState === "approved" &&
        ["executing", "completed", "succeeded", "failed", "timed_out"].includes(invocation.status)
      )
        return;
    }
    throw forbidden(decision.explanation);
  }
  async function processPublication(actionId: string) {
    // Existing chat outbox maintenance retries this action after a restart.
    // A durable per-PR lease serializes dispatch; markers recover unknown writes.
    const [action] = await db
      .select()
      .from(chatActions)
      .where(
        and(
          eq(chatActions.id, actionId),
          eq(chatActions.kind, "github_review_publication"),
        ),
      )
      .limit(1);
    if (
      !action ||
      !publicationIsDue(action)
    )
      return;
    const [binding] = await db
      .select({
        thread: chatConversations.externalThreadId,
        repository: chatEndpointResources.metadata,
      })
      .from(chatConversations)
      .innerJoin(
        chatEndpointResources,
        eq(chatEndpointResources.id, chatConversations.resourceId),
      )
      .where(
        and(
          eq(chatConversations.id, action.conversationId!),
          eq(chatConversations.companyId, action.companyId),
          eq(chatConversations.endpointId, action.endpointId),
        ),
      );
    const number = binding?.thread.match(
      /^github:[^:]+:(?:issue:)?([1-9][0-9]*)(?::rc:[1-9][0-9]*)?$/,
    )?.[1];
    if (!number || !binding?.repository.providerRepositoryId) {
      await db.transaction(async tx => {
        await lockAssessmentOrder(tx, action);
        await notifyChatResponseAvailability(tx, { companyId: action.companyId, conversationId: action.conversationId ?? undefined });
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubPublications);
        await tx.update(chatActions).set({ status: "cancelled", result: { code: "publication_binding_unavailable", retryable: false }, updatedAt: new Date() })
          .where(and(eq(chatActions.id, actionId), eq(chatActions.companyId, action.companyId)));
      });
      return;
    }
    await withGitHubPublicationLease(
      db,
      {
        companyId: action.companyId,
        endpointId: action.endpointId,
        repositoryId: String(binding.repository.providerRepositoryId),
        number: Number(number),
      },
      traceGitHubPublicationFetch(fetchImpl),
      async (lease) => {
        const [fresh] = await db
          .select()
          .from(chatActions)
          .where(eq(chatActions.id, actionId));
        if (!fresh || !publicationIsDue(fresh)) return;
        const session = action.payload.session as Session;
        let releaseEdges: ReturnType<typeof githubReleasePcrEdges> | null = null;
        try {
          if (!session || session.companyId !== action.companyId)
            throw forbidden("Invalid GitHub publication binding");
          const source = await scope(session, true, lease.fetch);
          if (
            source.endpoint.id !== action.endpointId ||
            source.conversation.id !== action.conversationId ||
            source.delivery.id !== action.deliveryId
          )
            throw forbidden("GitHub publication context changed");
          await assertPublicationAuthority(source, action);
          const providerApi = await client(source, lease.fetch, traceGitHubProviderRetryWait);
          const api: typeof providerApi = { ...providerApi, request: async (path, options) => {
            if (options?.method && ["POST", "PATCH"].includes(options.method) && /\/(?:comments|reviews)(?:\/|$)/.test(path)) {
              // Persist uncertainty before transport. A stale head or lost
              // authority after a write cannot prove the comment never arrived.
              await lease.commit(async tx => {
                await tx.update(chatActions).set({ result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || '{"replyWriteStarted":true}'::jsonb`, updatedAt: new Date() })
                  .where(eq(chatActions.id, action.id));
              });
            }
            return providerApi.request(path, options);
          } };
          const publicationMarker = marker(
            "publication",
            action.providerActionId,
          );
          const findByMarker = async (route: string, bodyMarker: string) => {
            for (let page = 1; page <= 100; page++) {
              const rows = await api.request<
                Array<{
                  id: number;
                  body?: string;
                  html_url: string;
                  user?: { login?: string };
                }>
              >(`${route}?per_page=100&page=${page}`);
              const found = rows.find(
                (row) =>
                  row.body?.includes(bodyMarker) &&
                  row.user?.login === source.endpoint.botUsername,
              );
              if (found) return found;
              if (rows.length < 100) return null;
            }
            throw conflict(
              "GitHub history is too large to safely resolve a publication retry",
            );
          };
          const currentHead = async (expected: string) => {
            const currentSource = await scope(session, true, lease.fetch);
            await assertPublicationAuthority(currentSource, action);
            if (action.payload.operation === "formal_review")
              assertFormalPermission(
                currentSource.policy,
                action.payload.event as "APPROVE" | "REQUEST_CHANGES",
              );
            const [newer] = await db
              .select({ id: chatGitHubReviews.id })
              .from(chatGitHubReviews)
              .where(
                and(
                  eq(chatGitHubReviews.endpointId, source.endpoint.id),
                  eq(chatGitHubReviews.repositoryId, source.repositoryId),
                  eq(chatGitHubReviews.pullNumber, source.number),
                  gt(chatGitHubReviews.createdAt, source.run.createdAt),
                  sql`${chatGitHubReviews.runId} is distinct from ${source.run.id}`,
                  sql`${chatGitHubReviews.assessment} is not null`,
                ),
              )
              .limit(1);
            if (newer) throw conflict("github_review_superseded");
            const current = await api.request<Pull>(`/pulls/${source.number}`);
            if (current.head.sha !== expected)
              throw conflict("github_review_superseded");
            return {
              policy: currentSource.policy,
              allowBoardMetadata: githubReviewAllowsBoardMetadata(current, source.repositoryId),
            };
          };
          const operation = action.payload.operation;
          let receipt: Record<string, unknown>;
          let emitProcessedActionMessage = false;
          if (operation === "comment" || operation === "update_comment") {
            receipt = await writeGitHubResponseComment(db, source, api, lease, {
              body: String(action.payload.body), final: operation === "comment", versionAt: action.createdAt,
            }, async () => assertPublicationAuthority(await scope(session, true, lease.fetch), action));
            if (operation === "comment") await githubResponseCommentService(db, fetchImpl).finishRun({ companyId: session.companyId, issueId: source.issue.id, runId: source.run.id, endpointId: source.endpoint.id }, source,
              receipt as { id: string; url: string }, api, lease, async () => assertPublicationAuthority(await scope(session, true, lease.fetch), action));
            emitProcessedActionMessage = true;
          } else if (operation === "publish_artifact") {
            const parsed = parsePublishGitHubArtifactInput({
              name: action.payload.name,
              format: action.payload.format,
              ...(action.payload.body !== undefined
                ? { body: action.payload.body }
                : {}),
              ...(action.payload.attachmentId !== undefined
                ? { attachmentId: action.payload.attachmentId }
                : {}),
              reviewedCommit: action.payload.reviewedCommit,
              idempotencyKey: action.payload.idempotencyKey,
            });
            const [newerArtifact] = await db
              .select({ id: chatActions.id })
              .from(chatActions)
              .where(
                and(
                  eq(chatActions.companyId, action.companyId),
                  eq(chatActions.endpointId, action.endpointId),
                  eq(chatActions.conversationId, action.conversationId!),
                  eq(chatActions.kind, "github_review_publication"),
                  sql`${chatActions.id} <> ${action.id}`,
                  sql`${chatActions.status} <> 'cancelled'`,
                  sql`${chatActions.payload}->>'operation' = 'publish_artifact'`,
                  sql`${chatActions.payload}->>'name' = ${parsed.name}`,
                  sql`(${chatActions.createdAt}, ${chatActions.id}) > (SELECT created_at, id FROM chat_actions WHERE id = ${action.id})`,
                ),
              )
              .limit(1);
            if (newerArtifact) throw conflict("github_review_superseded");
            const resolvedBody = parsed.attachmentId
              ? await resolveGitHubArtifactBodyFromAttachment(db, {
                  companyId: session.companyId,
                  issueId: source.issue.id,
                  attachmentId: parsed.attachmentId,
                  format: parsed.format,
                })
              : undefined;
            await currentHead(parsed.reviewedCommit);
            receipt = await publishGitHubPullRequestArtifact(api, {
              repository: source.repository,
              pullNumber: source.number,
              input: parsed,
              resolvedBody,
            });
          } else if (operation === "formal_review") {
            const parsed = formalSchema.parse({
              body: action.payload.body,
              event: action.payload.event,
              reviewedCommit: action.payload.reviewedCommit,
              idempotencyKey: action.payload.idempotencyKey,
            });
            assertFormalPermission(source.policy, parsed.event);
            await currentHead(parsed.reviewedCommit);
            const prior = await findByMarker(
              `/pulls/${source.number}/reviews`,
              publicationMarker,
            );
            const posted =
              prior ??
              (await api.request<{ id: number; html_url: string }>(
                `/pulls/${source.number}/reviews`,
                {
                  method: "POST",
                  body: {
                    commit_id: parsed.reviewedCommit,
                    event: parsed.event,
                    body: `${projectSafeChatPublicationText(parsed.body)}\n\n${publicationMarker}`,
                  },
                },
              ));
            receipt = { id: String(posted.id), url: posted.html_url };
            emitProcessedActionMessage = !prior;
          } else if (operation === "assessment") {
            const [review] = await db
              .select()
              .from(chatGitHubReviews)
              .where(
                and(
                  eq(chatGitHubReviews.id, String(action.payload.reviewId)),
                  eq(chatGitHubReviews.companyId, action.companyId),
                  eq(chatGitHubReviews.endpointId, action.endpointId),
                  eq(chatGitHubReviews.runId, session.runId!),
                ),
              )
              .limit(1);
            if (!review?.assessment)
              throw conflict("Review assessment is unavailable");
            // A head claimed by another open PR refuses this PR's publication.
            const guard = await githubReleaseHeadGuard(db, { companyId: action.companyId, endpointId: action.endpointId,
              repositoryId: source.repositoryId, pullNumber: source.number, headSha: review.headSha });
            if (!guard.allowed) throw conflict("github_review_head_owned");
            releaseEdges = githubReleasePcrEdges(db, { companyId: action.companyId, endpointId: action.endpointId,
              repositoryId: source.repositoryId, repository: source.repository, pullNumber: source.number },
              review.headSha, `publication:${action.id}:${Number(fresh.result?.attempts ?? 0)}`);
            await currentHead(review.headSha);
            const assessment = validateGitHubReviewAssessment(
              review.assessment,
              review.headSha,
              {
                ...review.policySnapshot,
                ignoredPaths: [
                  ...review.policySnapshot.ignoredPaths,
                  ...source.policy.ignoredPaths,
                ],
              },
            );
            const findingIndexes = z.array(z.number().int().nonnegative().lt(assessment.findings.length));
            const savedSummaryIndexes = findingIndexes.safeParse(action.payload.summaryFindingIndexes ?? []);
            const savedUnanchoredIndexes = findingIndexes.safeParse(
              action.payload.unanchoredFindingIndexes ?? action.payload.summaryFindingIndexes ?? [],
            );
            if (!savedSummaryIndexes.success || !savedUnanchoredIndexes.success)
              throw conflict("Review finding locations are unavailable");
            const unanchoredFindingIndexes = new Set(savedUnanchoredIndexes.data);
            const summaryFindings = [...new Set(savedSummaryIndexes.data)]
              .filter(index => unanchoredFindingIndexes.has(index))
              .map(index => assessment.findings[index])
              .filter(finding => githubReviewFindingIsEnabled(finding, source.policy));
            const assertSummaryFindingPolicy = (policy: GitHubReviewPolicy) => {
              if (!summaryFindings.length) return;
              if (!policy.publishSummary) throw forbidden("Summary publication is disabled");
              if (summaryFindings.some(finding =>
                !githubReviewFindingIsEnabled(finding, policy) || githubReviewPathIsExcluded(finding.path, policy)))
                throw forbidden("A summary finding is no longer eligible for publication");
            };
            assertSummaryFindingPolicy(source.policy);
            const conclusion = githubReviewConclusion(
              assessment,
              review.policySnapshot.ratingThreshold,
            );
            const origin = runtimePublicOrigin();
            const [company] = await db
              .select({ prefix: companies.issuePrefix })
              .from(companies)
              .where(eq(companies.id, source.endpoint.companyId));
            const board =
              origin && company
                ? `${origin}/${encodeURIComponent(company.prefix)}`
                : null;
            const renderSummary = (allowBoardMetadata: boolean, useGenericHeading = false) => {
              const summaryText = `${githubReviewSummary({
                botDisplayName: source.endpoint.botDisplayName,
                botUsername: source.endpoint.botUsername,
                agentName: source.agent.name,
                score: assessment.complete ? assessment.score : null,
                summary: githubReviewSummaryWithFindings(assessment.summary, summaryFindings),
                rationale: assessment.rationale,
                useGenericHeading,
              })}\n\nReviewed commit: \`${review.headSha}\`\n\nCoverage: ${assessment.coverage.reviewedPaths.length} files.\n${assessment.coverage.limitations.join("\n")}`;
              if (!allowBoardMetadata) return projectSafeChatPublicationText(summaryText);
              const taskLink = board
                ? `[${source.issue.identifier}](${board}/issues/${source.issue.id})`
                : source.issue.identifier;
              const runLink = board
                ? `[Run](${board}/agents/${source.agent.id}/runs/${source.run.id})`
                : `Run: ${source.run.id}`;
              const historyLink = board
                ? ` · [Review history](${board}/apps/chat/${source.endpoint.id}/reviews)`
                : "";
              return projectSafeChatPublicationText(`${summaryText}\n\nTask: ${taskLink} · ${runLink}${historyLink}`);
            };
            const summaryMarker = marker(
              "review",
              `${source.endpoint.id}:${source.repositoryId}:${source.number}`,
            );
            const receipts = { ...review.publicationReceipts };
            let summaryReceipt: { id: number; html_url: string } | null = null;
            if (source.policy.publishSummary) {
              let currentSummary = await currentHead(review.headSha);
              if (!currentSummary.policy.publishSummary)
                throw forbidden("Summary publication is disabled");
              let renderedSummary: string | undefined;
              const published = await writeGitHubResponseComment(db, source, api, lease, {
                // The writer reads the body after its last pre-write assertion.
                get body() {
                  renderedSummary = renderSummary(currentSummary.allowBoardMetadata);
                  return `${renderedSummary}\n\n${summaryMarker}`;
                },
                final: true, versionAt: action.createdAt,
              }, async () => {
                currentSummary = await currentHead(review.headSha);
                if (!currentSummary.policy.publishSummary) throw forbidden("Summary publication is disabled");
                assertSummaryFindingPolicy(currentSummary.policy);
              });
              const isNewSummary = !review.publicationReceipts.summary;
              summaryReceipt = { id: Number(published.id), html_url: published.url };
              receipts.summary = { id: published.id, url: published.url,
                digest: hash(renderedSummary ?? renderSummary(currentSummary.allowBoardMetadata)) };
              await lease.commit(async tx => {
                await tx.update(chatGitHubReviews).set({ summaryId: published.id, summaryUrl: published.url,
                  publicationReceipts: receipts, updatedAt: new Date() }).where(eq(chatGitHubReviews.id, review.id));
                if (isNewSummary) {
                  emitChatChannelMessageAfterCommit({
                    endpoint: source.endpoint,
                    direction: "outbound",
                    messageKind: "reply",
                    conversationId: source.conversation.id,
                    issueId: source.issue.id,
                    actorKind: "agent",
                    actorUserId: source.endpoint.sponsorUserId,
                    isDm: false,
                    isTest: source.endpoint.status === "verifying",
                    isEdit: false,
                  });
                }
              });
              await githubResponseCommentService(db, fetchImpl).finishRun({ companyId: session.companyId, issueId: source.issue.id, runId: source.run.id, endpointId: source.endpoint.id }, source, published, api, lease,
                async () => { await currentHead(review.headSha); });
            }
            let firstInlineReceipt: { id: string; url: string } | null = null;
            if (source.policy.publishInline)
              for (const [index, finding] of assessment.findings.entries()) {
                if (
                  unanchoredFindingIndexes.has(index) ||
                  !githubReviewFindingIsEnabled(finding, source.policy)
                )
                  continue;
                const key = hash({
                  key: finding.key,
                  path: finding.path,
                  line: finding.line,
                  side: finding.side,
                });
                const findingMarker = marker(
                  "finding",
                  `${source.endpoint.id}:${source.repositoryId}:${source.number}:${key}`,
                );
                const prior = await findByMarker(
                  `/pulls/${source.number}/comments`,
                  findingMarker,
                );
                const currentFindingSource = await currentHead(review.headSha);
                if (!githubReviewFindingIsEnabled(finding, currentFindingSource.policy))
                  continue;
                if (
                  githubReviewPathIsExcluded(
                    finding.path,
                    currentFindingSource.policy,
                  )
                )
                  throw forbidden("Finding path is now excluded");
                const posted =
                  prior ??
                  (await api.request<{ id: number; html_url: string }>(
                    `/pulls/${source.number}/comments`,
                    {
                      method: "POST",
                      body: {
                        body: `**${finding.severity} · ${finding.category}**\n\n${projectSafeChatPublicationText(finding.body)}\n\n${findingMarker}`,
                        commit_id: review.headSha,
                        path: finding.path,
                        line: finding.line,
                        side: finding.side,
                      },
                    },
                  ));
                // Replies to a finding continue the task that published it. The
                // provider gives inline threads their own root comment ID, so
                // bind that native thread before returning the publication.
                // Retries recover the same provider comment and preserve any
                // established ownership instead of moving existing follow-ups.
                await lease.commit(async (tx) => {
                  await tx
                    .insert(chatConversations)
                    .values({
                      companyId: source.endpoint.companyId,
                      endpointId: source.endpoint.id,
                      resourceId: source.resource.id,
                      issueId: source.issue.id,
                      externalConversationId:
                        source.conversation.externalConversationId,
                      externalThreadId: `github:${source.repository}:${source.number}:rc:${posted.id}`,
                      sessionGeneration: 1,
                      externalLabel: source.conversation.externalLabel,
                      providerUrl: posted.html_url,
                      isDirectMessage: false,
                      state: "active",
                      lastActivityAt: new Date(),
                    })
                    .onConflictDoNothing();
                });
                const isNewInlineComment = !prior && !review.publicationReceipts[key];
                receipts[key] = { id: String(posted.id), url: posted.html_url, digest: hash(finding) };
                firstInlineReceipt ??= { id: String(posted.id), url: posted.html_url };
                await lease.commit(async tx => {
                  await tx.update(chatGitHubReviews).set({ publicationReceipts: receipts, updatedAt: new Date() })
                    .where(eq(chatGitHubReviews.id, review.id));
                  if (isNewInlineComment) {
                    emitChatChannelMessageAfterCommit({
                      endpoint: source.endpoint,
                      direction: "outbound",
                      messageKind: "reply",
                      conversationId: source.conversation.id,
                      issueId: source.issue.id,
                      actorKind: "agent",
                      actorUserId: source.endpoint.sponsorUserId,
                      isDm: false,
                      isTest: source.endpoint.status === "verifying",
                      isEdit: false,
                    });
                  }
                });
              }
            if (!source.policy.publishSummary && firstInlineReceipt) {
              await githubResponseCommentService(db, fetchImpl).finishRun({
                companyId: session.companyId, issueId: source.issue.id, runId: source.run.id,
                endpointId: source.endpoint.id, closePrimary: true,
              }, source, firstInlineReceipt, api, lease, async () => { await currentHead(review.headSha); });
            }
            await currentHead(review.headSha);
            const checkName = resolveGitHubReviewCheckName(
              review.policySnapshot.checkName,
            );
            type NamedCheckRun = GitHubReviewCheckRun & { name?: string; output?: { summary?: string | null } };
            const checkBinding = {
              repositoryId: source.repositoryId,
              endpointId: source.endpoint.id,
              number: source.number,
              headSha: review.headSha,
              appId: source.endpoint.botExternalId,
            };
            // filter=all: a newer run of the same name must not hide this assessment's own.
            const listChecks = async (query: string, page: number) => (await api.request<{ check_runs: NamedCheckRun[] }>(
              `/commits/${review.headSha}/check-runs?${query}&filter=all&page=${page}`,
            )).check_runs;
            const namedQuery = `check_name=${encodeURIComponent(checkName)}&per_page=100`;
            const named = await listChecks(namedQuery, 1);
            const { allowBoardMetadata } = await currentHead(review.headSha);
            const { externalId, nonPrivateDetailsUrl } = githubReviewCheckTarget(checkBinding, allowBoardMetadata, []);
            // Only two checks may be rewritten: the one carrying this assessment's
            // marker (its write landed but the reply was lost) and an unfinished
            // one. GitHub sends no event when a completed check is rewritten with
            // the same conclusion, so an earlier completed check is left as it
            // was and this assessment gets a new one.
            const writableCheck = (runs: NamedCheckRun[]): NamedCheckRun | undefined =>
              runs.find((item) => String(item.app?.id) === checkBinding.appId
                && item.output?.summary?.includes(publicationMarker)) ??
              githubReviewCheckTarget(checkBinding, allowBoardMetadata,
                runs.filter((item) => item.status !== "completed")).check;
            // Only fall back to a saved ID if neither lookup lists it.
            let savedCheckId = review.checkId && /^[1-9][0-9]*$/.test(review.checkId)
              ? Number(review.checkId)
              : null;
            const findCheck = async (query: string, firstPage?: NamedCheckRun[]) => {
              // Match the release reader's limit. A partial history is not a miss.
              for (let page = 1; page <= 10; page++) {
                const runs = page === 1 && firstPage ? firstPage : await listChecks(query, page);
                const check = writableCheck(runs);
                if (check) return check;
                if (runs.some((item) => item.id === savedCheckId)) savedCheckId = null;
                if (runs.length < 100) return undefined;
              }
              throw conflict("GitHub check history is too large to safely resolve a review publication");
            };
            // checkName may have changed after the check was posted.
            const check = await findCheck(namedQuery, named) ?? await findCheck("per_page=100");
            const existingCheckId = check?.id ?? savedCheckId;
            const effectiveCheckName = check?.name ?? checkName;
            // Persist a recovered check's ID before sending the completion
            // PATCH so a lost response on retry still targets this exact check
            // instead of skipping it once completed and creating a duplicate.
            if (check && !review.checkId) {
              const recoveredCheckId = String(check.id);
              await lease.commit(async (tx) => {
                await tx
                  .update(chatGitHubReviews)
                  .set({ checkId: recoveredCheckId, updatedAt: new Date() })
                  .where(
                    and(
                      eq(chatGitHubReviews.id, review.id),
                      isNull(chatGitHubReviews.checkId),
                    ),
                  );
              });
            }
            const detailsUrl = allowBoardMetadata ? (board ? `${board}/issues/${source.issue.id}` : null) : nonPrivateDetailsUrl;
            assertSummaryFindingPolicy((await currentHead(review.headSha)).policy);
            await releaseEdges!.intent(lease.commit);
            const postedCheck = await api.request<{
              id: number;
              html_url: string;
            }>(existingCheckId ? `/check-runs/${existingCheckId}` : "/check-runs", {
              method: existingCheckId ? "PATCH" : "POST",
              body: {
                name: effectiveCheckName,
                head_sha: review.headSha,
                external_id: externalId,
                ...(detailsUrl ? { details_url: detailsUrl } : {}),
                status: "completed",
                conclusion,
                output: {
                  title: assessment.complete
                    ? `${assessment.score}/5`
                    : "Incomplete review",
                  summary: `${renderSummary(allowBoardMetadata, !allowBoardMetadata)}\n\n${publicationMarker}`,
                },
              },
            });
            await releaseEdges!.outcome(lease.commit, conclusion);
            await lease.commit(async (tx) => {
              await tx
                .update(chatGitHubReviews)
                .set({
                  conclusion,
                  checkId: String(postedCheck.id),
                  checkUrl: postedCheck.html_url,
                  summaryId: summaryReceipt
                    ? String(summaryReceipt.id)
                    : review.summaryId,
                  summaryUrl: summaryReceipt?.html_url ?? review.summaryUrl,
                  publicationReceipts: receipts,
                  updatedAt: new Date(),
                })
                .where(eq(chatGitHubReviews.id, review.id));
            });
            receipt = {
              reviewId: review.id,
              checkUrl: postedCheck.html_url,
              summaryUrl: summaryReceipt?.html_url ?? null,
            };
          } else throw forbidden("Unknown GitHub publication");
          await traceGitHubPublication("receipt.commit", () => lease.commit(async (tx) => {
            // An assessment takes its place in the PR's order in the same
            // commit that makes it effective, never at submission.
            const order = await lockAssessmentOrder(tx, action);
            // The review-return ledger stages its row for this sequence here.
            const publicationSequence = order ? await allocatePublicationSequence(tx, order) : null;
            await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubPublications);
            await tx
              .update(chatActions)
              .set({
                status: "processed",
                result: receipt,
                updatedAt: new Date(),
              })
              .where(eq(chatActions.id, action.id));
            if (emitProcessedActionMessage) {
              emitChatChannelMessageAfterCommit({
                endpoint: source.endpoint,
                direction: "outbound",
                messageKind: operation === "update_comment" ? "progress" : "reply",
                conversationId: source.conversation.id,
                issueId: source.issue.id,
                actorKind: "agent",
                actorUserId: source.endpoint.sponsorUserId,
                isDm: false,
                isTest: source.endpoint.status === "verifying",
                isEdit: operation === "update_comment",
              });
            }
            // A confirmed tool reply completes the acknowledgement even while
            // the model continues its turn. Commit cleanup in the same outbox
            // transaction; a restart or failed removal is retried independently.
            if (
              (await githubRunReplyState(tx as unknown as Db, {
                companyId: action.companyId,
                endpointId: action.endpointId,
                issueId: source.issue.id,
                runId: source.run.id,
              })) === "confirmed"
            ) {
              await stageReceiptReactionRemovals(tx as unknown as Db, {
                endpoint: source.endpoint,
                binding: {
                  companyId: action.companyId,
                  endpointId: action.endpointId,
                  conversationId: source.conversation.id,
                  issueId: source.issue.id,
                },
                runId: source.run.id,
                runtimeContext: source.delivery.normalizedEvent
                  .runtimeContext as {
                  generation: number;
                  credentialFingerprint: string;
                },
              });
            }
            await logActivity(tx as unknown as Db, {
              companyId: action.companyId,
              actorType: "agent",
              actorId: source.agent.id,
              action: "chat_github.published",
              entityType: "issue",
              entityId: source.issue.id,
              runId: source.run.id,
              details: { actionId: action.id, operation, ...receipt },
            });
          }));
        } catch (error) {
          // A check write that may have landed leaves its intent unresolved.
          await releaseEdges?.unknown(lease.commit, error).catch(() => {});
          if (error instanceof GitHubPublicationLeaseLost) return;
          const attempts = Number(fresh.result?.attempts ?? 0) + 1;
          const headOwned = error instanceof Error && error.message === "github_review_head_owned";
          const denied = (error instanceof HttpError && error.status === 403) || headOwned;
          const superseded =
            error instanceof Error &&
            error.message === "github_review_superseded";
          if (superseded && typeof action.payload.reviewId === "string")
            await lease.commit(async (tx) => {
              await tx
                .update(chatGitHubReviews)
                .set({ state: "superseded", updatedAt: new Date() })
                .where(
                  and(
                    eq(chatGitHubReviews.id, String(action.payload.reviewId)),
                    eq(chatGitHubReviews.companyId, action.companyId),
                  ),
                );
            });
          await lease.commit(async (tx) => {
            // Settling an assessment as failed or cancelled allocates nothing.
            await lockAssessmentOrder(tx, action);
            await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubPublications);
            await tx
              .update(chatActions)
              .set({
                status: superseded || denied ? "cancelled" : "failed",
                result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || ${JSON.stringify({
                  ...githubPublicationRetry(error, attempts),
                  ...(superseded || denied ? { retryable: false } : {}),
                  code: superseded
                    ? "stale_head"
                    : headOwned
                      ? "head_owned_by_other_pr"
                    : denied
                      ? "authorization_changed"
                      : "publication_failed",
                })}::jsonb`,
                updatedAt: new Date(),
              })
              .where(eq(chatActions.id, action.id));
          });
        }
      },
    );
  }
  async function processPending(limit = 10) {
    const rows = await db
      .select({
        id: chatActions.id,
        status: chatActions.status,
        result: chatActions.result,
      })
      .from(chatActions)
      .where(
        and(
          eq(chatActions.kind, "github_review_publication"),
          sql`coalesce(${publicationLeaseExpiresAt()}, now()) <= now()`,
          or(
            eq(chatActions.status, "received"),
            and(
              eq(chatActions.status, "failed"),
              sql`${chatActions.result}->>'retryable' = 'true'`,
              sql`(${chatActions.result}->>'retryAt')::timestamptz <= now()`,
            ),
          ),
        ),
      )
      .orderBy(chatActions.createdAt)
      .limit(limit);
    for (const row of rows)
      if (
        row.status === "received" ||
        (row.result?.retryable === true &&
          Date.parse(String(row.result.retryAt)) <= Date.now())
      )
        await processPublication(row.id);
    return rows.length;
  }
  function publicationLeaseExpiresAt() {
    return sql`(select max(l.expires_at) from chat_endpoint_leases l
      inner join chat_conversations c on c.id = ${chatActions.conversationId} and c.company_id = ${chatActions.companyId}
      inner join chat_endpoint_resources r on r.id = c.resource_id and r.company_id = ${chatActions.companyId}
      where l.company_id = ${chatActions.companyId} and l.endpoint_id = ${chatActions.endpointId}
        and l.lease_key = 'github-publication:' || (r.metadata->>'providerRepositoryId') || ':' ||
          substring(c.external_thread_id from '^github:[^:]+:(?:issue:)?([1-9][0-9]*)'))`;
  }
  async function nextPendingAt(): Promise<number | null> {
    const [row] = await db.select({ at: sql<string | null>`min(greatest(
      case when ${chatActions.status} = 'received' then now()
        else (${chatActions.result}->>'retryAt')::timestamptz end,
      ${publicationLeaseExpiresAt()}
    ))` }).from(chatActions).where(and(
      eq(chatActions.kind, "github_review_publication"),
      or(eq(chatActions.status, "received"), and(eq(chatActions.status, "failed"), sql`${chatActions.result}->>'retryable' = 'true'`)),
    ));
    return row?.at ? new Date(row.at).getTime() : null;
  }
  return { execute, readPublicationReceipt, processPending, nextPendingAt, scope, heldReviewHead };
}
