import { and, eq, sql } from "drizzle-orm";
import { chatEndpoints, chatGitHubConfigurations, heartbeatRuns, type Db } from "@paperclipai/db";
import { GITHUB_AUTOMATIC_REVIEW_EVENTS, GITHUB_REVIEW_CATCH_UP_HOURS, resolveGitHubReviewCheckName, type GitHubChatConfiguration,
  type GitHubReviewPause, type GitHubReviewPauseState } from "@paperclipai/shared";
import { conflict, notFound } from "../../../errors.js";
import { logger } from "../../../middleware/logger.js";
import { logActivity } from "../../activity-log.js";
import { assertGitHubConfigurationMember } from "../../chat-github-access.js";
import type { ConnectionManagementContext } from "../../connection-management.js";
import { notifyGitHubReviewSweep } from "../configuration-work-notifications.js";
import type { EndpointRow } from "../runtime-types.js";
import { runBoundToIssue, runWokeForComment } from "./response-run-state.js";
import { automaticGitHubRepositories } from "./review-sweep.js";

type StartsAfterPause = (endpoint: EndpointRow, configuration: GitHubChatConfiguration) => Promise<number>;

const pauseState = (endpointId: string, configuration: GitHubChatConfiguration | undefined): GitHubReviewPauseState => ({
  endpointId, paused: Boolean(configuration?.reviewsPausedAt), pausedAt: configuration?.reviewsPausedAt ?? null,
});

/**
 * Pauses and resumes the automatic pull request reviews of one GitHub
 * connection. A mention still starts a review, and a review whose run has begun
 * goes on; every other start asks githubAutomaticStartAdmission, which holds it.
 */
export function githubReviewPause(db: Db, options: { startsAfterPause: StartsAfterPause }) {
  async function find(endpointId: string) {
    const [row] = await db.select({ endpoint: chatEndpoints, configuration: chatGitHubConfigurations.configuration })
      .from(chatEndpoints).leftJoin(chatGitHubConfigurations, and(eq(chatGitHubConfigurations.endpointId, chatEndpoints.id),
        eq(chatGitHubConfigurations.companyId, chatEndpoints.companyId)))
      .where(and(eq(chatEndpoints.id, endpointId), eq(chatEndpoints.provider, "github")));
    if (!row || row.endpoint.status === "archived") throw notFound("GitHub bot not found");
    return row;
  }

  /** The reviews the pause stops: what the saved rules start by themselves, repository by repository. */
  async function automaticReviews(endpoint: EndpointRow, configuration: GitHubChatConfiguration): Promise<GitHubReviewPause["reviews"]> {
    // A connection that is off, or whose tools are, starts none to begin with.
    if (!configuration.toolsEnabled || !["active", "verifying"].includes(endpoint.status)) return [];
    return (await automaticGitHubRepositories(db, endpoint, configuration)).flatMap(({ resource, repositoryId, policy }) => {
      const events = GITHUB_AUTOMATIC_REVIEW_EVENTS.filter(event => policy.events.includes(event));
      return events.length ? [{ repositoryId, repository: resource.providerResourceId, events,
        checkName: resolveGitHubReviewCheckName(policy.checkName) }] : [];
    });
  }

  async function read(endpointId: string): Promise<GitHubReviewPause> {
    const { endpoint, configuration } = await find(endpointId);
    const reviews = configuration ? await automaticReviews(endpoint, configuration) : [];
    const state = pauseState(endpointId, configuration ?? undefined);
    return {
      ...state, reviews, mergesCanWaitFor: [...new Set(reviews.map(review => review.checkName))],
      catchUpHours: GITHUB_REVIEW_CATCH_UP_HOURS,
      startAfterPause: state.paused ? await options.startsAfterPause(endpoint, configuration!).catch((error: unknown) => {
        // The pause can still be ended: only the number is missing from the answer.
        logger.warn({ err: error, endpointId }, "could not count the GitHub reviews that start after a pause");
        return null;
      }) : null,
    };
  }

  /** Whoever may save the connection's review configuration may pause it, checked in the same places. */
  async function set(endpointId: string, paused: boolean, userId: string,
    managementContext?: ConnectionManagementContext): Promise<GitHubReviewPauseState> {
    await managementContext?.reauthorize();
    const { endpoint } = await find(endpointId);
    return db.transaction(async tx => {
      // The endpoint's lock settles every start: one admitted before this commits, a later one reads the pause.
      const [locked] = await tx.select({ id: chatEndpoints.id }).from(chatEndpoints).where(eq(chatEndpoints.id, endpointId)).for("update");
      if (!locked) throw notFound("GitHub bot not found");
      const [saved] = await tx.select().from(chatGitHubConfigurations).where(and(
        eq(chatGitHubConfigurations.endpointId, endpointId), eq(chatGitHubConfigurations.companyId, endpoint.companyId))).for("update");
      await assertGitHubConfigurationMember(tx, endpoint.companyId, userId);
      if (!saved) throw conflict("This connection has no saved review settings yet, so no review starts by itself.",
        { code: "github_review_configuration_missing" });
      if (Boolean(saved.configuration.reviewsPausedAt) === paused) return pauseState(endpointId, saved.configuration);
      const { reviewsPausedAt: _before, ...settings } = saved.configuration;
      const configuration = paused ? { ...settings, reviewsPausedAt: new Date().toISOString() } : settings;
      // The revision stays: it names the settings a person saved, and a draft of them must still save.
      await tx.update(chatGitHubConfigurations).set({ configuration, updatedAt: new Date() })
        .where(eq(chatGitHubConfigurations.endpointId, endpointId));
      await notifyGitHubReviewSweep(tx);
      await logActivity(tx as unknown as Db, {
        companyId: endpoint.companyId, ...(managementContext?.audit ?? { actorType: "user" as const, actorId: userId }),
        action: paused ? "chat_github.reviews_paused" : "chat_github.reviews_resumed",
        entityType: "tool_connection", entityId: endpoint.connectionId, details: { endpointId },
      });
      return pauseState(endpointId, configuration);
    });
  }

  return { read, set };
}

/**
 * At a run's start: a review that waited in line when its connection was paused
 * does not start, and the review sweep asks for it again after the pause. One
 * that an earlier run has worked on is under way and goes on.
 */
export async function githubReviewHeldByPause(db: Db, endpoint: Pick<EndpointRow, "id" | "companyId">,
  review: { issueId: string; commentId: string }): Promise<boolean> {
  const [paused] = await db.select({ id: chatGitHubConfigurations.endpointId }).from(chatGitHubConfigurations).where(and(
    eq(chatGitHubConfigurations.endpointId, endpoint.id), eq(chatGitHubConfigurations.companyId, endpoint.companyId),
    sql`${chatGitHubConfigurations.configuration}->>'reviewsPausedAt' is not null`));
  if (!paused) return false;
  const [worked] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, endpoint.companyId), sql`${heartbeatRuns.startedAt} is not null and ${heartbeatRuns.finishedAt} is not null`,
    runBoundToIssue(sql`${heartbeatRuns}`, review.issueId), runWokeForComment(sql`${heartbeatRuns}`, sql`${review.commentId}::uuid`),
  )).limit(1);
  return !worked;
}
