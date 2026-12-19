import { createHash } from "node:crypto";
import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { chatActions, chatDeliveries, chatEndpoints, chatEndpointResources,
  chatGitHubConfigurations, chatGitHubReviews, chatMessageLinks, companies,
  heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { closedBeforeRun } from "./response-run-state.js";

export function githubPublicationActionKey(issueId: string, operation: string, key: string) {
  const digest = createHash("sha256").update(JSON.stringify(key)).digest("hex");
  return `github_publication:${issueId}:${operation}:${digest}`;
}

export async function publishedGitHubAssessmentForHead(
  db: Db,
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
  const candidates = await db
    .select()
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.companyId, target.companyId),
        eq(chatGitHubReviews.endpointId, target.endpointId),
        eq(chatGitHubReviews.repositoryId, target.repositoryId),
        eq(chatGitHubReviews.pullNumber, target.pullNumber),
        eq(chatGitHubReviews.headSha, target.headSha),
        eq(chatGitHubReviews.state, "completed"),
        isNotNull(chatGitHubReviews.assessment),
        isNotNull(chatGitHubReviews.checkId),
        ...(target.issueId ? [eq(chatGitHubReviews.issueId, target.issueId)] : []),
        ...(target.excludeRunId ? [sql`${chatGitHubReviews.runId} is distinct from ${target.excludeRunId}`] : []),
      ),
    )
    .orderBy(desc(chatGitHubReviews.createdAt))
    .limit(10);
  for (const candidate of candidates) {
    if (!candidate.assessment?.complete || !candidate.checkId) continue;
    // A check ID alone may refer to a lifecycle check published before the
    // assessment. Use the durable receipt of the completed assessment write.
    const [publication] = await db
      .select({ id: chatActions.id })
      .from(chatActions)
      .where(
        and(
          eq(chatActions.companyId, target.companyId),
          eq(chatActions.endpointId, target.endpointId),
          eq(chatActions.kind, "github_review_publication"),
          eq(
            chatActions.providerActionId,
            githubPublicationActionKey(candidate.issueId, "assessment", candidate.id),
          ),
          eq(chatActions.status, "processed"),
        ),
      )
      .limit(1);
    if (publication) return candidate;
  }
  return null;
}

// Automatic admission enqueues the check before task preparation inserts the
// review. Order by that admission, not by which task transaction finished last.
// Rows without a check action (including manual claims before enqueue) use
// their own creation time. Projection repair must use the same total order.
export function githubReviewRequestOrder(alias: "chat_github_reviews" | "newer") {
  const row = sql.identifier(alias);
  return sql`(coalesce((
    select a.created_at from ${chatActions} a
    where a.company_id = ${row}.company_id and a.endpoint_id = ${row}.endpoint_id
      and a.provider_action_id = 'github-check:' || (${row}.event->>'deliveryId')
      and a.kind = 'github_review_check'
  ), ${row}.created_at), ${row}.created_at, ${row}.id)`;
}

/**
 * Where a review stands among the reviews of its head, in the order above:
 * whether it is the newest, and the check runs newer reviews have claimed.
 */
export async function githubReviewCheckStanding(db: Pick<Db, "select">, review: { companyId: string; id: string }) {
  const newer = alias(chatGitHubReviews, "newer");
  const rows = await db
    .select({ checkId: newer.checkId })
    .from(chatGitHubReviews)
    .innerJoin(newer, and(
      eq(newer.companyId, chatGitHubReviews.companyId),
      eq(newer.endpointId, chatGitHubReviews.endpointId),
      eq(newer.repositoryId, chatGitHubReviews.repositoryId),
      eq(newer.pullNumber, chatGitHubReviews.pullNumber),
      eq(newer.headSha, chatGitHubReviews.headSha),
      sql`${githubReviewRequestOrder("newer")} > ${githubReviewRequestOrder("chat_github_reviews")}`,
    ))
    .where(and(eq(chatGitHubReviews.companyId, review.companyId), eq(chatGitHubReviews.id, review.id)));
  return { newest: rows.length === 0, claimed: rows.flatMap(row => row.checkId ? [row.checkId] : []) };
}

export async function githubReviewCheckState(db: Db, action: typeof chatActions.$inferSelect) {
  const event = action.payload.event as GitHubReviewEventContext;
  const [source] = await db
    .select({
      endpoint: chatEndpoints,
      resource: chatEndpointResources,
      configuration: chatGitHubConfigurations.configuration,
      companyPrefix: companies.issuePrefix,
    })
    .from(chatEndpoints)
    .innerJoin(companies, eq(companies.id, chatEndpoints.companyId))
    .innerJoin(
      chatGitHubConfigurations,
      and(eq(chatGitHubConfigurations.companyId, action.companyId), eq(chatGitHubConfigurations.endpointId, chatEndpoints.id)),
    )
    .innerJoin(
      chatEndpointResources,
      and(eq(chatEndpointResources.companyId, action.companyId), eq(chatEndpointResources.endpointId, chatEndpoints.id)),
    )
    .where(
      and(
        eq(chatEndpoints.id, action.endpointId),
        eq(chatEndpoints.companyId, action.companyId),
        eq(chatEndpointResources.providerResourceId, event.repository),
      ),
    );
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
  const [delivery] = await db
    .select({ id: chatDeliveries.id, state: chatDeliveries.state })
    .from(chatDeliveries)
    .where(
      and(
        eq(chatDeliveries.companyId, action.companyId),
        eq(chatDeliveries.endpointId, action.endpointId),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${event.deliveryId}`,
      ),
    )
    .limit(1);
  // Resolve the delivery and the head owner in one snapshot. The delivery_id
  // column is a local receipt or run key, not the event's delivery identity.
  const [head] = await db
    .select({
      latest: chatGitHubReviews,
      hasOwn: sql<boolean>`bool_or(${chatGitHubReviews.event}->>'deliveryId' = ${event.deliveryId}) over ()`,
    })
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.companyId, action.companyId),
        eq(chatGitHubReviews.endpointId, action.endpointId),
        eq(chatGitHubReviews.repositoryId, event.repositoryId),
        eq(chatGitHubReviews.pullNumber, event.pullNumber),
        eq(chatGitHubReviews.headSha, event.headSha),
      ),
    )
    .orderBy(desc(githubReviewRequestOrder("chat_github_reviews")))
    .limit(1);
  const review = head?.latest.event.deliveryId === event.deliveryId ? head.latest : undefined;
  if (!review && head?.hasOwn) return { disposition: "superseded" as const };
  const admissionEnded =
    !review &&
    (delivery?.state === "filtered" || delivery?.state === "failed");
  // A refusal has no review of its own. The head above is scoped to this
  // action's company and endpoint. Protect any such owner, including one
  // whose wake closed before a run, without looking up another wake.
  if (!review && head && (!action.payload.admitted || admissionEnded)) {
    return head.latest.assessment
      ? { disposition: "assessment_owns_check" as const, reviewId: head.latest.id }
      : { disposition: "superseded" as const };
  }
  if (review?.assessment) return { disposition: "assessment_owns_check" as const, reviewId: review.id };
  // An untyped, already processed delivery may only have a wake link.
  // Preserve its discussion score and follow only that delivery's wake;
  // never infer a run or an assessment from the head while admission is pending.
  const wakeOnly = !review && !event.event && delivery?.state === "processed";
  const correction = wakeOnly ? head?.latest : review;
  if (correction && (correction.event.event === "mention" || correction.event.event === "comment")) {
    const published = await publishedGitHubAssessmentForHead(db, {
      companyId: action.companyId,
      endpointId: action.endpointId,
      repositoryId: event.repositoryId,
      pullNumber: event.pullNumber,
      headSha: event.headSha,
      issueId: correction.issueId,
      excludeRunId: correction.runId ?? undefined,
    });
    if (published) return { disposition: "assessment_owns_check" as const, reviewId: published.id };
  }
  let run = review?.runId
    ? (
        await db
          .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, action.companyId), eq(heartbeatRuns.id, review.runId)))
      )[0]
    : undefined;
  if (!run && (review || wakeOnly)) {
    // Read the delivery's few comments first. A join lets the planner walk
    // the agent's whole run history by creation time; a known comment list
    // uses the wake-comment index, and no comment means no run to find.
    const commentIds = [...new Set((await db
      .select({ commentId: chatMessageLinks.commentId })
      .from(chatDeliveries)
      .innerJoin(
        chatMessageLinks,
        and(
          eq(chatMessageLinks.deliveryId, chatDeliveries.id),
          // Keep delivery_id as the index probe, not every comment in the company.
          sql`${chatMessageLinks.companyId} is not distinct from ${chatDeliveries.companyId}`,
        ),
      )
      .where(
        and(
          eq(chatDeliveries.companyId, action.companyId),
          eq(chatDeliveries.endpointId, action.endpointId),
          sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${event.deliveryId}`,
          isNotNull(chatMessageLinks.commentId),
        ),
      )).map(link => link.commentId!))];
    if (commentIds.length) {
      [run] = await db
        .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
        .from(heartbeatRuns)
        .where(
          and(
            eq(heartbeatRuns.companyId, action.companyId),
            eq(heartbeatRuns.agentId, source.endpoint.assignedAgentId),
            inArray(sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId'`, commentIds),
          ),
        )
        .orderBy(desc(heartbeatRuns.createdAt))
        .limit(1);
    }
  }
  // The newest review owns the head's single check. An older delivery whose
  // wake was skipped finishes its own action without publishing over that
  // check, even when the newest review already has a run.
  const skipped = head && delivery && (!run || !review) && source.endpoint.assignedAgentId
    && await closedBeforeRun(db, { companyId: action.companyId, endpointId: action.endpointId,
      issueId: head.latest.issueId, deliveryId: delivery.id, agentId: source.endpoint.assignedAgentId });
  if (skipped && !review) return { disposition: "superseded" as const };
  const terminal = Boolean(skipped) ||
    !!run &&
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
        : run?.status === "running"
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
  return { disposition: "publish" as const, source, review, run, terminal, state, status };
}
