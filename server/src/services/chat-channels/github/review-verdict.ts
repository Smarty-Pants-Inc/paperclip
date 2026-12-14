import { and, desc, eq, gt, isNotNull, sql } from "drizzle-orm";
import { chatDeliveries, chatGitHubReviews, chatMessageLinks, heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewEventContext } from "@paperclipai/shared";
import { HttpError } from "../../../errors.js";
import { chatRunSourceMessageId } from "../run-origin.js";

type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "responsibleUserId"
  | "activeIdentityContextId" | "nativeIssueId" | "issueId" | "contextSnapshot" | "resultJson">;

/** Records on the running run why Paperclip stopped its review, so the run owes no verdict. */
export async function recordGitHubReviewStop(db: Db, runId: string, stop: {
  reasonCode: "github_review_superseded"; reason: "superseded_head" | "pull_closed" | "no_longer_needed";
  requestedCommit: string; currentCommit: string;
}) {
  await db.update(heartbeatRuns)
    .set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ githubReviewStop: stop })}::jsonb` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running")));
}

/**
 * The failure of a finished review run whose verdict is still owed, or null. It
 * is owed when the run was asked for a review (an automatic pull request event,
 * or a review it began), no assessment exists for the requested head, no newer
 * automatic request names another head, and Paperclip did not stop the run.
 * Reads stored facts only; it makes no GitHub request.
 */
export async function githubReviewVerdictOwed(db: Db, run: Run): Promise<{ error: string; errorCode: string } | null> {
  const issueId = run.nativeIssueId ?? run.issueId;
  if (run.resultJson?.githubReviewStop || !issueId) return null;
  const [own] = await db.select().from(chatGitHubReviews).where(and(eq(chatGitHubReviews.companyId, run.companyId),
    eq(chatGitHubReviews.issueId, issueId), eq(chatGitHubReviews.runId, run.id)))
    .orderBy(desc(chatGitHubReviews.createdAt)).limit(1);
  if (!own && run.contextSnapshot?.source !== "chat:github") return null;
  const commentId = await chatRunSourceMessageId(db, run, { allowLegacyWakeComment: true, provider: "github" })
    .catch((error: unknown) => { if (error instanceof HttpError && error.status === 403) return null; throw error; });
  const [delivery] = commentId ? await db.select().from(chatMessageLinks)
    .innerJoin(chatDeliveries, eq(chatDeliveries.id, chatMessageLinks.deliveryId))
    .where(and(eq(chatMessageLinks.companyId, run.companyId), eq(chatMessageLinks.commentId, commentId),
      eq(chatMessageLinks.direction, "inbound"))).limit(1) : [];
  const automatic = (delivery?.chat_deliveries.normalizedEvent.githubAutomatic as { context?: GitHubReviewEventContext } | undefined)?.context;
  const requested = own ?? (automatic?.headSha ? { ...automatic, endpointId: delivery!.chat_deliveries.endpointId } : null);
  if (!requested) return null;
  const [assessed] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.companyId, run.companyId), eq(chatGitHubReviews.endpointId, requested.endpointId),
    eq(chatGitHubReviews.repositoryId, requested.repositoryId), eq(chatGitHubReviews.pullNumber, requested.pullNumber),
    eq(chatGitHubReviews.headSha, requested.headSha), isNotNull(chatGitHubReviews.assessment))).limit(1);
  if (assessed) return null;
  const context = sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'`;
  const [newer] = await db.select({ id: chatDeliveries.id }).from(chatDeliveries).where(and(
    eq(chatDeliveries.companyId, run.companyId), eq(chatDeliveries.endpointId, requested.endpointId),
    gt(chatDeliveries.createdAt, delivery && automatic ? delivery.chat_deliveries.createdAt : own!.createdAt),
    sql`${context}->>'repositoryId' = ${requested.repositoryId} and ${context}->>'pullNumber' = ${String(requested.pullNumber)}
      and ${context}->>'headSha' <> ${requested.headSha}`)).limit(1);
  if (newer) return null;
  return { errorCode: "github_review_verdict_missing", error: `The review of ${requested.repository}#${requested.pullNumber} at `
    + `${requested.headSha.slice(0, 7)} ended without a verdict: submit_review was not completed.` };
}
