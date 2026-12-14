import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { chatGitHubConfigurations, chatGitHubReviews, type Db } from "@paperclipai/db";
import type { GitHubReviewAssessment } from "@paperclipai/shared";
import { githubReviewReturnAuthority } from "../../chat-github-client.js";
import { effectiveGitHubReviewPolicy } from "../../chat-github-review-policy.js";
import {
  REVIEW_RETURN_EXPIRY_MS, reviewAssessmentDigest, reviewReturnDisposition, stageReviewWriterReturn, tagReviewReturn,
  type ReviewReturnPayload,
} from "./review-writer-return.js";

/**
 * Stage the review-writer return row in the commit that marks an assessment
 * publication processed. Only while the repository's current policy opts in
 * (`returnFailuresToRegisteredTask`; absent means off): `deliver` for a complete failure, `retire` for
 * anything else. Reads no secret and no GitHub text.
 */
export async function stageGitHubReviewWriterReturn(
  tx: Db,
  input: {
    review: typeof chatGitHubReviews.$inferSelect;
    assessment: GitHubReviewAssessment;
    conclusion: string;
    assessmentActionId: string;
    companyId: string;
    endpointId: string;
    conversationId: string | null;
    resourceId: string;
    runtimeGeneration: number | null;
    reviewerAgentId: string;
    reviewerIssueId: string;
    reviewerRunId: string;
    publicationSequence: number | null;
  },
): Promise<string | null> {
  const [config] = await tx.select({ configuration: chatGitHubConfigurations.configuration })
    .from(chatGitHubConfigurations).where(and(
      eq(chatGitHubConfigurations.companyId, input.companyId), eq(chatGitHubConfigurations.endpointId, input.endpointId),
    )).limit(1);
  if (!config || effectiveGitHubReviewPolicy(config.configuration, input.review.repositoryId).returnFailuresToRegisteredTask !== true)
    return null;
  const disposition = reviewReturnDisposition(input.assessment, input.conclusion);
  // The row's id is chosen here so the commit's remaining statements carry its tag.
  const returnId = randomUUID();
  await tagReviewReturn(tx, returnId, "enqueue");
  // A failed read must not leave the publication commit's transaction aborted:
  // read inside a savepoint, and bind no authority (the gates then end the row).
  const authority = disposition === "deliver"
    ? await tx.transaction(savepoint => githubReviewReturnAuthority(savepoint, {
      companyId: input.companyId, endpointId: input.endpointId, resourceId: input.resourceId })).catch(() => null)
    : null;
  const now = new Date();
  const payload: ReviewReturnPayload = {
    version: 1,
    disposition,
    reviewId: input.review.id,
    assessmentActionId: input.assessmentActionId,
    reviewerIssueId: input.reviewerIssueId,
    reviewerRunId: input.reviewerRunId,
    reviewerAgentId: input.reviewerAgentId,
    resourceId: input.resourceId,
    repositoryId: input.review.repositoryId,
    repository: input.review.repository,
    pullNumber: input.review.pullNumber,
    canonicalUrl: `https://github.com/${input.review.repository}/pull/${input.review.pullNumber}`,
    headSha: input.review.headSha,
    checkId: input.review.checkId,
    publicationSequence: input.publicationSequence,
    conclusion: input.conclusion,
    score: input.assessment.score,
    assessmentDigest: reviewAssessmentDigest(input.assessment),
    findingsTotal: input.assessment.findings.length,
    runtimeGeneration: input.runtimeGeneration,
    authority,
    enqueuedAt: now.toISOString(),
    expiresAt: new Date(now.getTime() + REVIEW_RETURN_EXPIRY_MS).toISOString(),
  };
  return stageReviewWriterReturn(tx, {
    id: returnId, companyId: input.companyId, endpointId: input.endpointId, conversationId: input.conversationId, payload,
  });
}
