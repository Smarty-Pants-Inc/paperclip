import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatEndpoints, chatEndpointResources,
  chatGitHubConfigurations, chatGitHubReviews, chatMessageLinks, companies,
  heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";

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
        eq(chatEndpointResources.providerResourceId, event.repository),
      ),
    );
  const connectionChanged =
    !source ||
    !source.configuration.toolsEnabled ||
    !["active", "verifying"].includes(source.endpoint.status) ||
    !source.resource.enabled ||
    source.resource.availability !== "available" ||
    String(source.resource.metadata?.providerRepositoryId) !==
      event.repositoryId;
  const headReviews = and(
    eq(chatGitHubReviews.endpointId, action.endpointId),
    eq(chatGitHubReviews.repositoryId, event.repositoryId),
    eq(chatGitHubReviews.pullNumber, event.pullNumber),
    eq(chatGitHubReviews.headSha, event.headSha),
  );
  const [newest] = await db
    .select()
    .from(chatGitHubReviews)
    .where(headReviews)
    .orderBy(desc(chatGitHubReviews.createdAt))
    .limit(1);
  // A check follows and writes only its own review: the review of its own
  // delivery. The newest review of the head can belong to another delivery.
  const [review] = newest && newest.event.deliveryId !== event.deliveryId
    ? await db
      .select()
      .from(chatGitHubReviews)
      .where(and(headReviews, sql`${chatGitHubReviews.event}->>'deliveryId' = ${event.deliveryId}`))
      .orderBy(desc(chatGitHubReviews.createdAt))
      .limit(1)
    : [newest];
  if (!connectionChanged) {
    // A review of another delivery added after this check owns the head's
    // check now. An older one does not, even with an assessment: this check
    // waits for its own review.
    if (newest && newest.id !== review?.id && newest.createdAt > action.createdAt)
      return newest.assessment ? { disposition: "assessment_owns_check" as const, reviewId: newest.id }
        : { disposition: "superseded" as const, reviewId: newest.id };
    if (review?.assessment) return { disposition: "assessment_owns_check" as const, reviewId: review.id };
  }
  let run = review?.runId
    ? (
        await db
          .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
          .from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, review.runId))
      )[0]
    : undefined;
  // The run woken by this check's own delivery is found through the
  // delivery's comments, also before the delivery's review exists.
  if (!run) {
    // Read the delivery's few comments first. A join lets the planner walk
    // the agent's whole run history by creation time; a known comment list
    // uses the wake-comment index, and no comment means no run to find.
    const commentIds = [...new Set((await db
      .select({ commentId: chatMessageLinks.commentId })
      .from(chatDeliveries)
      .innerJoin(
        chatMessageLinks,
        eq(chatMessageLinks.deliveryId, chatDeliveries.id),
      )
      .where(
        and(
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
            eq(heartbeatRuns.agentId, source?.endpoint.assignedAgentId ?? (await db
              .select({ id: chatEndpoints.assignedAgentId }).from(chatEndpoints)
              .where(and(eq(chatEndpoints.id, action.endpointId), eq(chatEndpoints.companyId, action.companyId))))[0]?.id ?? ""),
            inArray(sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId'`, commentIds),
          ),
        )
        .orderBy(desc(heartbeatRuns.createdAt))
        .limit(1);
    }
  }
  const [delivery] = await db
    .select({ state: chatDeliveries.state })
    .from(chatDeliveries)
    .where(
      and(
        eq(chatDeliveries.endpointId, action.endpointId),
        sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'->>'deliveryId' = ${event.deliveryId}`,
      ),
    )
    .limit(1);
  const admissionEnded =
    !review &&
    (delivery?.state === "filtered" || delivery?.state === "failed");
  const terminal =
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
  // A check with no review of its own to follow (admission refused or ended)
  // leaves an assessed review of the head its check, as before.
  if (!connectionChanged && state === "manual_required" && !review && newest?.assessment)
    return { disposition: "assessment_owns_check" as const, reviewId: newest.id };
  // The check cannot publish. The caller can still settle its own review
  // locally once that review's run has ended.
  if (connectionChanged || !source) return { disposition: "connection_changed" as const, review, run, terminal, state };
  // A reconnect (for example to replace the App's private key) starts a new
  // connection generation. The endpoint still serves this repository, so the
  // check continues in the current generation and does not end with the old one.
  const generation = (source.endpoint.setup as { runtimeGeneration?: number }).runtimeGeneration ?? 0;
  return { disposition: "publish" as const, source, review, run, terminal, state, status, generation };
}
