import { z } from "zod";
import { and, desc, eq, isNotNull, ne, or, sql } from "drizzle-orm";
import {
  chatActions,
  chatEndpoints,
  chatEndpointResources,
  chatExternalPrincipals,
  chatGitHubConfigurations,
  chatGitHubReviews,
  chatIdentityLinks,
  companyMemberships,
  type Db,
} from "@paperclipai/db";
import {
  githubCommitSchema,
  githubIdSchema,
  type GitHubReviewEventContext,
  type GitHubIssueEventContext,
  type GitHubAutomaticEventContext,
} from "@paperclipai/shared";
import { notifyGitHubReviewChecks } from "./chat-channels/github/review-check-work.js";
import { githubReviewRun, githubReviewRunEnded } from "./chat-channels/github/review-check-state.js";
import {
  effectiveGitHubReviewPolicy,
  githubReviewSchedulingDecision,
  type GitHubAutomaticPolicyContext,
} from "./chat-github-review-policy.js";

const id = z.union([
  githubIdSchema,
  z.number().int().positive().safe().transform(String),
]);
const person = z.object({
  id,
  login: z.string().min(1).max(100),
  type: z.string().optional(),
});

export function githubBodyMentionsBot(body: string, username: string | null): boolean {
  if (!username) return false;
  const name = username.replace(/\[bot\]$/i, "");
  if (!name) return false;
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`(?<![\\w-])@${escaped}(?:\\[bot\\])?(?![\\w-])`, "i").test(body);
}

/**
 * A thread subscription must not turn a request for another connected bot
 * into work for this bot. A leading mention explicitly selects a recipient,
 * including Apps outside Paperclip. Incidental human mentions still follow
 * thread policy, and explicitly mentioning this bot always wins. */
export async function githubMessageAddressesAnotherRecipient(
  db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  endpoint: Pick<typeof chatEndpoints.$inferSelect, "id" | "companyId" | "botUsername">,
  body: string,
): Promise<boolean> {
  if (!body.includes("@") || githubBodyMentionsBot(body, endpoint.botUsername)) return false;
  if (/^\s*@[a-z\d](?:[a-z\d-]{0,38})(?:\[bot\])?(?![\w-])/i.test(body)) return true;
  const others = await db
    .select({ username: chatEndpoints.botUsername })
    .from(chatEndpoints)
    .where(
      and(
        eq(chatEndpoints.companyId, endpoint.companyId),
        eq(chatEndpoints.provider, "github"),
        ne(chatEndpoints.id, endpoint.id),
        ne(chatEndpoints.status, "archived"),
        isNotNull(chatEndpoints.botUsername),
      ),
    );
  return others.some((other) => githubBodyMentionsBot(body, other.username));
}

/** GitHub sends `head.repo` on every pull request; null means a deleted fork. */
const headRepositorySchema = z.object({ full_name: z.string().min(1) }).nullable().optional();
const pullHeadSchema = z.object({ head: z.object({ repo: headRepositorySchema }) });
function headRepositoryName(repo: z.infer<typeof headRepositorySchema>): string | null | undefined {
  return repo === undefined ? undefined : repo === null ? null : repo.full_name.toLowerCase();
}

const mentionPayloadSchema = z.object({
  action: z.string(),
  repository: z.object({ id, full_name: z.string().regex(/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/) }),
  sender: person,
  changes: z.object({ body: z.object({ from: z.string().nullable() }).optional() }).optional(),
});
const descriptionSchema = z.object({
  number: z.number().int().positive().safe(),
  body: z.string().nullable(),
  pull_request: z.unknown().optional(),
});
const commentSchema = z.object({
  id,
  body: z.string().nullable(),
  in_reply_to_id: id.optional(),
});

/** Explicit requests use the ordinary message admission path, including the
 * actor who made an edit, rather than the automatic event's original author. */
export function githubExplicitMentionEvent(
  eventType: string,
  payload: unknown,
  deliveryId: string,
  botUsername: string | null,
) {
  const parsed = mentionPayloadSchema.safeParse(payload);
  if (!parsed.success || !deliveryId) return null;
  const envelope = parsed.data;
  const source = payload as Record<string, unknown>;
  const isIssue = eventType === "issues" || eventType === "issue_comment";
  const target = descriptionSchema.safeParse(source[isIssue ? "issue" : "pull_request"]);
  if (!target.success) return null;
  const description = eventType === "issues" || eventType === "pull_request";
  const review = eventType === "pull_request_review";
  if (!description && !review && !["issue_comment", "pull_request_review_comment"].includes(eventType)) return null;
  if (eventType === "issues" && target.data.pull_request !== undefined) return null;
  const content = description ? target : commentSchema.safeParse(source[review ? "review" : "comment"]);
  if (!content.success) return null;
  const body = content.data.body ?? "";
  if (!githubBodyMentionsBot(body, botUsername)) return null;
  const edited = envelope.action === "edited";
  if (edited) {
    // A title/label edit, push, or unrelated edit retaining an old mention
    // must not rerun the request. Missing previous content is not evidence
    // that the editor added a mention.
    if (!envelope.changes?.body || githubBodyMentionsBot(envelope.changes.body.from ?? "", botUsername)) return null;
  } else if (envelope.action !== (description ? "opened" : review ? "submitted" : "created")) return null;
  if (envelope.sender.type === "Bot") return null;
  const repository = envelope.repository.full_name.toLowerCase();
  const number = target.data.number;
  const issueThread = isIssue && target.data.pull_request === undefined;
  const comment = !description && !review ? commentSchema.parse(source.comment) : null;
  const reviewId = review ? commentSchema.parse(source.review).id : null;
  // pull_request, pull_request_review and pull_request_review_comment carry the
  // head; an issue_comment on a pull request does not, so it stays undefined.
  const pullHead = issueThread ? null : pullHeadSchema.safeParse(source.pull_request);
  // Match the native adapter's repository casing so addressed descriptions
  // and ordinary follow-up comments share the same existing conversation.
  const threadId = `github:${envelope.repository.full_name}:${issueThread ? "issue:" : ""}${number}${eventType === "pull_request_review_comment" ? `:rc:${comment!.in_reply_to_id ?? comment!.id}` : ""}`;
  return {
    threadId,
    // Created comments retain the SDK's identity so alternate delivery paths
    // cannot duplicate a turn. Edits are separate, delivery-deduplicated asks.
    messageId: edited || description ? `mention-event:${deliveryId}` : review ? `review:${reviewId}` : comment!.id,
    sourceMessageId: comment?.id ?? null,
    body: body.slice(0, 65536),
    repository,
    headRepository: pullHead?.success ? headRepositoryName(pullHead.data.head.repo) : undefined,
    sender: envelope.sender,
    edited,
    receiptReactionSupported: !description && !review && !edited,
    url: `https://github.com/${repository}/${issueThread ? "issues" : "pull"}/${number}${description ? "" : review ? `#pullrequestreview-${reviewId}` : eventType === "pull_request_review_comment" ? `#discussion_r${comment!.id}` : `#issuecomment-${comment!.id}`}`,
    raw: comment ? {
      type: eventType === "pull_request_review_comment" ? "review_comment" : "issue_comment",
      comment: source.comment, repository: source.repository, prNumber: number, threadType: issueThread ? "issue" : "pr",
    } : {
      type: description ? issueThread ? "issue_description" : "pull_request_description" : "review_summary",
      source: source[description ? isIssue ? "issue" : "pull_request" : "review"],
      repository: source.repository, prNumber: number, threadType: issueThread ? "issue" : "pr",
    },
  };
}
const payloadSchema = z.object({
  action: z.enum(["opened", "synchronize", "reopened", "ready_for_review", "labeled"]),
  // Present on `labeled`: the one label this delivery added.
  label: z.object({ name: z.string() }).optional(),
  repository: z.object({
    id,
    full_name: z.string().regex(/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/),
  }),
  sender: person,
  pull_request: z.object({
    number: z.number().int().positive(),
    // GitHub sends `open` or `closed`; read only for `labeled`.
    state: z.string().optional(),
    title: z.string().max(1000),
    body: z.string().nullable(),
    draft: z.boolean(),
    base: z.object({ sha: githubCommitSchema, ref: z.string() }),
    head: z.object({ sha: githubCommitSchema, repo: headRepositorySchema }),
    user: person,
    labels: z.array(z.object({ name: z.string() })).default([]),
  }),
  before: githubCommitSchema.optional(),
});

const issuePayloadSchema = z.object({
  action: z.literal("opened"),
  repository: payloadSchema.shape.repository,
  sender: person,
  issue: z.object({
    number: z.number().int().positive(),
    title: z.string().max(1000),
    body: z.string().nullable(),
    user: person,
    labels: z.array(z.object({ name: z.string() })).default([]),
    pull_request: z.unknown().optional(),
  }),
});

/** Called only after signature and installation/repository verification. */
export function githubAutomaticIssueEvent(payload: unknown, deliveryId: string): GitHubIssueEventContext | null {
  const parsed = issuePayloadSchema.safeParse(payload);
  if (!parsed.success || parsed.data.issue.pull_request !== undefined) return null;
  const { repository, sender, issue } = parsed.data;
  return {
    event: "issue_opened", deliveryId,
    repositoryId: repository.id, repository: repository.full_name.toLowerCase(),
    issueNumber: issue.number, title: issue.title, body: (issue.body ?? "").slice(0, 24000),
    author: { id: issue.user.id, login: issue.user.login, isBot: issue.user.type === "Bot" },
    sender: { id: sender.id, login: sender.login }, labels: issue.labels.map(label => label.name),
  };
}

/** Called only after signature and installed-repository admission. */
export function githubAutomaticReviewEvent(
  payload: unknown,
  deliveryId: string,
): GitHubReviewEventContext | null {
  const parsed = payloadSchema.safeParse(payload);
  if (!parsed.success) return null;
  const { data } = parsed;
  const pr = data.pull_request;
  // A label added to a closed pull request is not the lost `opened` notice: closed work gets no review.
  if (data.action === "labeled" && (!data.label || pr.state !== "open")) return null;
  return {
    // GitHub cannot create a PR with labels, so the label that completes the
    // required set arrives as `labeled`. It stands in for the lost `opened`.
    event: data.action === "labeled" ? "opened" : data.action,
    ...(data.action === "labeled" ? { addedLabel: data.label!.name } : {}),
    deliveryId,
    repositoryId: data.repository.id,
    repository: data.repository.full_name.toLowerCase(),
    pullNumber: pr.number,
    title: pr.title,
    body: (pr.body ?? "").slice(0, 24000),
    baseSha: pr.base.sha,
    headSha: pr.head.sha,
    ...(pr.head.repo === undefined ? {} : { headRepository: headRepositoryName(pr.head.repo) }),
    baseBranch: pr.base.ref,
    author: {
      id: pr.user.id,
      login: pr.user.login,
      isBot: pr.user.type === "Bot",
    },
    sender: { id: data.sender.id, login: data.sender.login },
    draft: pr.draft,
    labels: pr.labels.map((label) => label.name),
    previousHeadSha: data.before,
  };
}

/** The saved effective policy for a repository, or null when none is saved. */
export async function githubAutomaticReviewPolicy(
  db: Db,
  endpoint: Pick<typeof chatEndpoints.$inferSelect, "id" | "companyId">,
  repositoryId: string,
) {
  const [saved] = await db
    .select()
    .from(chatGitHubConfigurations)
    .where(
      and(
        eq(chatGitHubConfigurations.companyId, endpoint.companyId),
        eq(chatGitHubConfigurations.endpointId, endpoint.id),
      ),
    );
  return saved ? effectiveGitHubReviewPolicy(saved.configuration, repositoryId) : null;
}

export async function githubAutomaticAdmission(
  db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  endpoint: Pick<typeof chatEndpoints.$inferSelect, "id" | "companyId">,
  context: GitHubAutomaticPolicyContext,
) {
  const [saved] = await db
    .select()
    .from(chatGitHubConfigurations)
    .where(
      and(
        eq(chatGitHubConfigurations.companyId, endpoint.companyId),
        eq(chatGitHubConfigurations.endpointId, endpoint.id),
      ),
    );
  if (!saved) return null;
  const [resource] = await db
    .select()
    .from(chatEndpointResources)
    .where(
      and(
        eq(chatEndpointResources.companyId, endpoint.companyId),
        eq(chatEndpointResources.endpointId, endpoint.id),
        eq(
          chatEndpointResources.providerResourceId,
          context.repository.toLowerCase(),
        ),
      ),
    );
  const [link] = await db
    .select({
      userId: chatIdentityLinks.paperclipUserId,
      status: chatIdentityLinks.status,
    })
    .from(chatExternalPrincipals)
    .innerJoin(
      chatIdentityLinks,
      eq(chatIdentityLinks.principalId, chatExternalPrincipals.id),
    )
    .where(
      and(
        eq(chatExternalPrincipals.companyId, endpoint.companyId),
        eq(chatExternalPrincipals.provider, "github"),
        eq(chatExternalPrincipals.externalId, context.author.id),
        eq(chatIdentityLinks.companyId, endpoint.companyId),
        eq(chatIdentityLinks.endpointId, endpoint.id),
      ),
    );
  const members = await db
    .select()
    .from(companyMemberships)
    .where(
      and(
        eq(companyMemberships.companyId, endpoint.companyId),
        eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.status, "active"),
      ),
    );
  const active = new Set(
    members
      .filter((member) => member.membershipRole !== "viewer")
      .map((member) => member.principalId),
  );
  const decision = githubReviewSchedulingDecision({
    configuration: saved.configuration,
    context,
    repositoryEnabled:
      !!resource?.enabled &&
      resource.availability === "available" &&
      String(resource.metadata?.providerRepositoryId) === context.repositoryId,
    linkedMemberUserId:
      link?.status === "linked" && link.userId && active.has(link.userId)
        ? link.userId
        : null,
    activeSponsorUserIds: active,
    manual: false,
  });
  // An explicitly revoked link must not regain authority through guest fallback.
  if (link?.status === "revoked")
    return {
      ...decision,
      allowed: false,
      reason: "identity_revoked",
      revision: saved.revision,
      policy: effectiveGitHubReviewPolicy(
        saved.configuration,
        context.repositoryId,
      ),
    };
  return {
    ...decision,
    revision: saved.revision,
    policy: effectiveGitHubReviewPolicy(
      saved.configuration,
      context.repositoryId,
    ),
  };
}

/**
 * The admitted check covers the gap before a review row exists. A closed
 * pull pauses only the check, not the review: resume that same action
 * while its review's run has not ended. Other terminal outcomes stay terminal.
 */
export async function githubPendingReview(
  tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  endpoint: Pick<typeof chatEndpoints.$inferSelect, "id" | "companyId" | "setup" | "assignedAgentId">,
  event: Pick<GitHubReviewEventContext, "event" | "repositoryId" | "pullNumber" | "headSha" | "deliveryId">,
) {
  // Different deliveries have different action IDs. Serialize the pending read
  // and enqueue for this head, not other heads or the later message processing.
  const key = `github-review-admission:${endpoint.id}:${event.repositoryId}:${event.pullNumber}:${event.headSha}`;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
  const admittedHead = and(
    eq(chatActions.companyId, endpoint.companyId),
    eq(chatActions.endpointId, endpoint.id),
    eq(chatActions.kind, "github_review_check"),
    sql`${chatActions.payload}->>'admitted' = 'true'`,
    sql`${chatActions.payload}->'event'->>'repositoryId' = ${event.repositoryId}`,
    sql`${chatActions.payload}->'event'->>'pullNumber' = ${String(event.pullNumber)}`,
    sql`${chatActions.payload}->'event'->>'headSha' = ${event.headSha}`,
    ne(chatActions.providerActionId, `github-check:${event.deliveryId}`),
  );
  const pendingCheck = and(admittedHead, or(
    eq(chatActions.status, "received"),
    and(eq(chatActions.status, "failed"), sql`${chatActions.result}->>'retryable' = 'true'`),
  ));
  // A reopen advances the row version to fence a worker that saw the pull
  // closed but hasn't committed cancellation yet. Preserve its retry state.
  const identity = { id: chatActions.id, providerActionId: chatActions.providerActionId };
  const pending = event.event === "reopened"
    ? await tx.update(chatActions).set({ updatedAt: new Date() }).where(pendingCheck).returning(identity)
    : await tx.select(identity).from(chatActions).where(pendingCheck).for("update");

  // Follow the newest review as the check worker does. Its original webhook
  // ID addresses one action without scanning the endpoint's cancelled history.
  const [review] = await tx
    .select({
      id: chatGitHubReviews.id,
      deliveryId: sql<string>`${chatGitHubReviews.event}->>'deliveryId'`,
      runId: chatGitHubReviews.runId,
      state: chatGitHubReviews.state,
      assessed: isNotNull(chatGitHubReviews.assessment),
    })
    .from(chatGitHubReviews)
    .where(and(
      eq(chatGitHubReviews.companyId, endpoint.companyId),
      eq(chatGitHubReviews.endpointId, endpoint.id),
      eq(chatGitHubReviews.repositoryId, event.repositoryId),
      eq(chatGitHubReviews.pullNumber, event.pullNumber),
      eq(chatGitHubReviews.headSha, event.headSha),
    ))
    .orderBy(desc(chatGitHubReviews.createdAt), desc(chatGitHubReviews.id))
    .limit(1);
  // Another delivery can already own a check but not yet have a review row.
  // Never attribute this review's terminal run to that new admission.
  if (!review || review.assessed || pending.some(row => row.providerActionId !== `github-check:${review.deliveryId}`)) {
    return { pending: pending.length > 0 };
  }
  // Both a pending and a cancelled check can lag behind the run. Retire the
  // matching action only if policy actually admits a replacement, in enqueue.
  if (githubReviewRunEnded(await githubReviewRun(tx, {
    companyId: endpoint.companyId, endpointId: endpoint.id,
    assignedAgentId: endpoint.assignedAgentId, deliveryId: review.deliveryId,
  }, review))) {
    return { pending: false, replacement: { reviewId: review.id, checkId: pending[0]?.id } };
  }
  if (pending.length || !["queued", "running"].includes(review.state)) return { pending: pending.length > 0 };

  await notifyGitHubReviewChecks(tx, {
    companyId: endpoint.companyId, endpointId: endpoint.id,
    repositoryId: event.repositoryId, number: event.pullNumber,
  });
  const generation = (endpoint.setup as { runtimeGeneration?: number }).runtimeGeneration ?? 0;
  const [resumed] = await tx.update(chatActions)
    .set({ status: "received", result: null, updatedAt: new Date() })
    .where(and(
      admittedHead,
      eq(chatActions.providerActionId, `github-check:${review.deliveryId}`),
      eq(chatActions.status, "cancelled"),
      sql`${chatActions.result}->>'code' = 'pull_closed'`,
      sql`${chatActions.payload}->>'runtimeGeneration' = ${String(generation)}`,
    ))
    .returning({ id: chatActions.id });
  return { pending: !!resumed };
}

export async function githubPreviousAssessment(
  db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  endpoint: typeof chatEndpoints.$inferSelect,
  repositoryId: string,
  pullNumber: number,
  headSha?: string,
) {
  const [review] = await db
    .select()
    .from(chatGitHubReviews)
    .where(
      and(
        eq(chatGitHubReviews.companyId, endpoint.companyId),
        eq(chatGitHubReviews.endpointId, endpoint.id),
        eq(chatGitHubReviews.repositoryId, repositoryId),
        eq(chatGitHubReviews.pullNumber, pullNumber),
        ...(headSha ? [eq(chatGitHubReviews.headSha, headSha)] : []),
        isNotNull(chatGitHubReviews.assessment),
      ),
    )
    .orderBy(desc(chatGitHubReviews.createdAt))
    .limit(1);
  return review ?? null;
}
