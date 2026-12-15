import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { chatActions, chatDeliveries, chatEndpoints, chatEndpointResources,
  chatGitHubConfigurations, chatGitHubReviews, chatMessageLinks, companies,
  heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { quietTask } from "./review-run-settlement.js";

/** An attempt ending is not necessarily settlement of its input. Of the writers
 * of unassessed error/incomplete, the check worker records checkId + conclusion
 * together; review-run-settlement only changes state after the check ends.
 * Inbound steering recovery can also record the ended run without a conclusion:
 * allow that snapshot only while its check is demonstrably pending. Otherwise
 * it is indistinguishable from settlement. Supersession is always final. */
export async function canRetryGitHubReview(db: Db, review: typeof chatGitHubReviews.$inferSelect) {
  if (review.assessment) return false;
  if (review.state === "queued" || review.state === "running") return true;
  if (review.state !== "error" && review.state !== "incomplete") return false;
  if (review.checkId && review.conclusion) return true;
  const [pending] = await db.select({ id: chatActions.id }).from(chatActions).where(and(
    eq(chatActions.companyId, review.companyId), eq(chatActions.endpointId, review.endpointId),
    eq(chatActions.kind, "github_review_check"), eq(chatActions.providerActionId, `github-check:${review.event.deliveryId}`),
    sql`${chatActions.payload}->'event'->>'deliveryId' = ${review.event.deliveryId}`,
    sql`(${chatActions.status} = 'received' or (${chatActions.status} = 'failed' and ${chatActions.result}->>'retryable' = 'true'))`,
  )).limit(1);
  return !!pending;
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
  if (latest?.assessment) return { disposition: "assessment_owns_check" as const, reviewId: latest.id };
  // A refused event can follow an active review of this head. A previous failed
  // delivery, however, isn't work for a newly required manual review.
  const review = !action.payload.admitted && latest && latest.event.deliveryId !== event.deliveryId &&
    !["queued", "running"].includes(latest.state) ? undefined : latest;
  let run = review?.runId
    ? (
        await db
          .select({ id: heartbeatRuns.id, status: heartbeatRuns.status, wakeupRequestId: heartbeatRuns.wakeupRequestId })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, review.runId), eq(heartbeatRuns.companyId, action.companyId)))
      )[0]
    : undefined;
  if (review && !run) {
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
        .select({ id: heartbeatRuns.id, status: heartbeatRuns.status, wakeupRequestId: heartbeatRuns.wakeupRequestId })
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
  let terminal =
    !!run &&
    [
      "succeeded",
      "failed",
      "cancelled",
      "timed_out",
      "interrupted",
    ].includes(run.status);
  if (terminal && run && review) {
    // Read *after* observing the ended attempt. The claimed wake covers the
    // scheduler's decision; then the successor run/wake covers the retry.
    // Don't hold a standalone run on unrelated chat work: require a wake
    // linked in either direction or a retry descending from this attempt.
    const [held] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.id, review.id), eq(chatGitHubReviews.companyId, action.companyId),
      run.wakeupRequestId ? undefined : sql`(
        exists (select 1 from agent_wakeup_requests w where w.company_id = ${action.companyId} and w.run_id = ${run.id})
        or exists (select 1 from heartbeat_runs r where r.company_id = ${action.companyId} and r.retry_of_run_id = ${run.id}))`,
      sql`not ${quietTask()}`,
    ));
    terminal = !held;
  }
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
