import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatEndpoints, chatEndpointResources,
  chatGitHubConfigurations, chatGitHubReviews, chatMessageLinks, companies,
  heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";

type Reader = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];

/** A review's run has ended once its heartbeat run is terminal. No run yet is not an ended run. */
export function githubReviewRunEnded(run: { status: string } | undefined): boolean {
  return !!run && ["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status);
}

/**
 * The heartbeat run serving a review: the run that claimed it, else the
 * newest run that the admitting GitHub delivery's comments woke. Undefined
 * while no run has started.
 */
export async function githubReviewRun(
  db: Reader,
  scope: { companyId: string; endpointId: string; assignedAgentId: string; deliveryId: string },
  review: { runId: string | null },
) {
  let [run] = review.runId
    ? await db
        .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, review.runId)))
    : [];
  if (run) return run;
  // Read the delivery's few comments first. A join lets the planner walk
  // the agent's whole run history by creation time; a known comment list
  // uses the wake-comment index, and no comment means no run to find.
  const links = await db
    .select({ commentId: chatMessageLinks.commentId })
    .from(chatDeliveries)
    .innerJoin(
      chatMessageLinks,
      eq(chatMessageLinks.deliveryId, chatDeliveries.id),
    )
    .where(
      and(
        eq(chatDeliveries.companyId, scope.companyId),
        eq(chatMessageLinks.companyId, scope.companyId),
        eq(chatDeliveries.endpointId, scope.endpointId),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${scope.deliveryId}`,
      ),
    );
  // Drop commentless links after this narrow delivery lookup. Filtering on
  // comment_id in SQL invites a scan of the company's whole comment index.
  const commentIds = [...new Set(links.map(link => link.commentId).filter(id => id !== null))];
  if (commentIds.length) {
    [run] = await db
      .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, scope.companyId),
          eq(heartbeatRuns.agentId, scope.assignedAgentId),
          inArray(sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId'`, commentIds),
        ),
      )
      .orderBy(desc(heartbeatRuns.createdAt))
      .limit(1);
  }
  return run;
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
      eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
    )
    .innerJoin(
      chatEndpointResources,
      eq(chatEndpointResources.endpointId, chatEndpoints.id),
    )
    .where(
      and(
        eq(chatEndpoints.id, action.endpointId),
        eq(chatEndpoints.companyId, action.companyId),
        eq(chatGitHubConfigurations.companyId, action.companyId),
        eq(chatEndpointResources.companyId, action.companyId),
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
  const [latest] = await db
    .select()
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
    .orderBy(desc(chatGitHubReviews.createdAt), desc(chatGitHubReviews.id))
    .limit(1);
  // Enqueue precedes delivery processing. Until the new receipt exists, the
  // replaced review is still the latest but cannot supply this check's run.
  const review = latest?.id === action.payload.replacesReviewId ? undefined : latest;
  if (review?.assessment) return { disposition: "assessment_owns_check" as const, reviewId: review.id };
  const run = review
    ? await githubReviewRun(db, {
        companyId: action.companyId,
        endpointId: action.endpointId,
        assignedAgentId: source.endpoint.assignedAgentId,
        deliveryId: event.deliveryId,
      }, review)
    : undefined;
  const [delivery] = await db
    .select({ state: chatDeliveries.state })
    .from(chatDeliveries)
    .where(
      and(
        eq(chatDeliveries.companyId, action.companyId),
        eq(chatDeliveries.endpointId, action.endpointId),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${event.deliveryId}`,
      ),
    )
    .limit(1);
  const admissionEnded =
    !review &&
    (delivery?.state === "filtered" || delivery?.state === "failed");
  const terminal = githubReviewRunEnded(run);
  const state: (typeof chatGitHubReviews.$inferSelect)["state"] =
    (!action.payload.admitted && !review) || admissionEnded
      ? "manual_required"
      : terminal
        ? run!.status === "succeeded"
          ? "incomplete"
          : "error"
        : run?.status === "running"
          ? "running"
          : "queued";
  const status =
    state === "running"
      ? "in_progress"
      : state === "queued"
        ? "queued"
        : "completed";
  return { disposition: "publish" as const, source, review, run, terminal, state, status };
}
