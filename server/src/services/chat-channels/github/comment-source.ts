import { createHash } from "node:crypto";
import { z } from "zod";
import { githubAppJwt } from "../../chat-github-client.js";
import { githubBodyMentionsBot } from "../../chat-github-events.js";
import {
  getGitHubRecoveryComment,
  GitHubWebhookRecoveryError,
  type GitHubAppWebhookDeliveryDetail,
} from "../../chat-github-webhook-config.js";

// The scan can already have left this delivery out at this age. Measure at
// receipt, not when a busy worker happens to pick up the inbox row.
export const GITHUB_LATE_COMMENT_MS = 10_000;

const id = z.union([z.number().int().positive().safe().transform(String), z.string().regex(/^[1-9]\d*$/)]);
const target = z.object({ number: id });
const creation = z.object({
  action: z.literal("created"),
  repository: z.object({ full_name: z.string() }),
  issue: target.optional(),
  pull_request: target.optional(),
  sender: z.object({ id }),
  comment: z.object({
    id, user: z.object({ id, type: z.literal("User") }), body: z.string(),
    created_at: z.string(), updated_at: z.string(),
  }),
});

type Source = {
  event: string;
  payload: Pick<GitHubAppWebhookDeliveryDetail["payload"], "repositoryFullName" | "issueNumber" | "pullRequestNumber" | "comment">;
};

/** A manually resent creation has no recovery receipt. Use only the signed
 * envelope for identity and routing, never the text or actor of a REST reply. */
export function lateGitHubComment(event: string, body: string, receivedAt: Date) {
  if (event !== "issue_comment" && event !== "pull_request_review_comment") return null;
  const raw = JSON.parse(body);
  const parsed = creation.safeParse(raw);
  if (!parsed.success) return null;
  const { comment, repository, issue, pull_request, sender } = parsed.data;
  const age = receivedAt.getTime() - Date.parse(comment.created_at);
  if (!Number.isFinite(age) || age < GITHUB_LATE_COMMENT_MS || sender.id !== comment.user.id) return null;
  const issueNumber = issue?.number ?? null;
  const pullRequestNumber = pull_request?.number ?? null;
  const source: Source = {
    event,
    payload: {
      repositoryFullName: repository.full_name, issueNumber, pullRequestNumber,
      comment: {
        id: comment.id, userId: comment.user.id, userType: comment.user.type,
        createdAt: comment.created_at, updatedAt: comment.updated_at,
        bodySha256: createHash("sha256").update(comment.body).digest("hex"),
        issueNumber, pullRequestNumber,
      },
    },
  };
  return {
    source,
    body: comment.body,
    // GitHub identifies the author but not necessarily the editor. Keep
    // the original request's address and message id, not either version's text.
    notice(botUsername: string | null) {
      const address = githubBodyMentionsBot(comment.body, botUsername) ? `@${botUsername} ` : "";
      const location = event === "issue_comment"
        ? `${raw.issue?.pull_request ? "pull" : "issues"}/${issueNumber}#issuecomment-${comment.id}`
        : `pull/${pullRequestNumber}#discussion_r${comment.id}`;
      raw.comment.body = address + "[Paperclip: This comment was edited on GitHub. Read it there before replying. " +
        `The editor may not be the author.] https://github.com/${repository.full_name}/${location}`;
      return JSON.stringify(raw);
    },
  };
}

export async function githubCommentState(
  source: Source,
  credentials: Record<string, string>,
  fetch: typeof globalThis.fetch,
): Promise<"current" | "edited" | "unavailable"> {
  const comment = source?.payload?.comment;
  if (!comment || !source.payload.repositoryFullName ||
      (source.event !== "issue_comment" && source.event !== "pull_request_review_comment")) return "unavailable";
  const current = await getGitHubRecoveryComment({
    fetch,
    appToken: githubAppJwt(credentials.appId, credentials.privateKey),
    installationId: credentials.installationId,
    repositoryFullName: source.payload.repositoryFullName,
    event: source.event,
    commentId: comment.id,
  }).catch((error) => {
    // A failure to mint a token is not evidence that the comment is gone.
    if (error instanceof GitHubWebhookRecoveryError && error.call === "comment" &&
        (error.statusCode === 404 || error.statusCode === 410)) return null;
    throw error;
  });
  if (!current || current.id !== comment.id || current.userId !== comment.userId ||
      current.userType !== "User" || current.createdAt !== comment.createdAt ||
      (source.event === "issue_comment"
        ? current.issueNumber !== source.payload.issueNumber
        : current.pullRequestNumber !== source.payload.pullRequestNumber)) return "unavailable";
  return current.bodySha256 === comment.bodySha256 && current.updatedAt === comment.updatedAt ? "current" : "edited";
}
