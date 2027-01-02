import { and, asc, desc, eq, gt, inArray, ne, notInArray, or, sql } from "drizzle-orm";
import {
  chatActions, chatConversations, chatDeliveries, chatEndpoints,
  chatEndpointResources, chatGitHubConfigurations, chatMessageLinks, heartbeatRuns, issues,
  fastResponseRequests, chatPublications,
  type Db,
} from "@paperclipai/db";
import { registerGitHubTerminalResponseWork } from "./chat-channels/github/terminal-response-work.js";
import { awaitsAutomaticContinuation, GITHUB_HANDLED_CHECK_STATUS_TEXT, GITHUB_PAUSED_STATUS_TEXT, githubResponseExecution, githubResponseRunColumns as responseRunColumns, latestResponseNotice, mayHoldStatusNotice, takesUpSettledRequest } from "./chat-channels/github/response-execution.js";
import { closedBeforeRun, FINISHED_RUN_STATUSES, finishedRunStatusSql, liveSourceComment, runBoundToIssue, runRevisitsRequest, runWokeForComment } from "./chat-channels/github/response-run-state.js";
import { reconcileClosedGitHubResponse } from "./chat-channels/github/closed-delivery.js";
import { notifyChatResponseAvailability } from "./chat-response-availability.js";
import { registerGitHubAcknowledgementWork } from "./chat-channels/github/acknowledgement-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { conflict, forbidden, HttpError } from "../errors.js";
import { githubChatPrincipalAccess } from "./chat-github-access.js";
import { githubAutomaticAdmission } from "./chat-github-events.js";
import { githubBotRepositoryClient, type GitHubBotRepositoryRequest } from "./chat-github-client.js";
import { withGitHubPublicationLease } from "./chat-github-publication-lease.js";
import { projectSafeChatPublicationText } from "./chat-publication-projection.js";
import type { GitHubAutomaticPolicyContext } from "./chat-github-review-policy.js";
import { githubResponseAuthorityFields } from "./chat-channels/github/response-authority-read.js";
import { githubRunPublishedReviewCheck, githubRunReplyState } from "./chat-run-publications.js";
import { stageGitHubDeliveryReceiptRemoval } from "./chat-receipt-reactions.js";
import { logActivity } from "./activity-log.js";
import { boundRunIssueId } from "./run-task-binding.js";
import { chatRunSourceMessageId } from "./chat-channels/run-origin.js";
import { isMainPullResponse, legacyPullResponseMarkers, pullResponseMarker, requestResponseMarker,
  automaticResponseHead, mutateResponse, retireLegacyResponsePlaceholder, stagePullResponse,
  type GitHubResponseSource, type ResponseGuard } from "./chat-channels/github/response-target.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Api = { request: GitHubBotRepositoryRequest };
type Lease = { commit<T>(write: (tx: Transaction) => Promise<T>): Promise<T> };
type Source = GitHubResponseSource;
type Comment = { id: number; body?: string; html_url: string; user?: { login?: string } };
const generation = (endpoint: Source["endpoint"]) => (endpoint.setup as { runtimeGeneration?: number }).runtimeGeneration ?? 0;
const stoppedAcknowledgement = Symbol("stopped GitHub acknowledgement");
const actionKey = (deliveryId: string) => `github_response:${deliveryId}`;
const statusMarker = "<!-- paperclip-response-kind:status -->";
// The complete status notices posted before the kind marker existed.
const legacyStatusBodies = new Set(["Work is paused. Your request is saved. See the Paperclip task for details.",
  "This turn ended without publishing a final response. See the Paperclip task for details.",
  "This turn stopped before completing. See the Paperclip task for details.",
  "This request has been handled. See the response in this conversation."]);
/** A reply or review the agent published, as opposed to a placeholder or a Paperclip status notice. */
export const holdsPublishedResponse = (body: string | undefined) => !!body?.includes("<!-- paperclip-response-state:final -->") &&
  !body.includes(statusMarker) && !legacyStatusBodies.has(body.split("\n\n<!-- paperclip-")[0]!.trim());
/** A final Paperclip status notice. It settles a request only for the run it
 * reports on: a later run of the same request may replace it, never an answer. */
const holdsStatusNotice = (body: string | undefined) => !!body?.includes("<!-- paperclip-response-state:final -->") &&
  !holdsPublishedResponse(body);
/** Fork: any Paperclip status, a pause included. */
const holdsAnyStatus = (body: string | undefined) => !!body &&
  (body.includes(statusMarker) || legacyStatusBodies.has(body.split("\n\n<!-- paperclip-")[0]!.trim()));
/** Failed revisits of one status-settled request before it stops revisiting. */
const GITHUB_STATUS_REVISIT_MAX_ATTEMPTS = 3;

/** A 404 when reading the request's own posted comment: it was deleted on GitHub. */
const responseCommentDeleted = (error: unknown) => {
  const details = error instanceof HttpError ? error.details as { code?: string; providerStatus?: number } | undefined : undefined;
  return details?.code === "github_response_deleted";
};
const responseMarker = (source: Source) => isMainPullResponse(source) ? pullResponseMarker(source) : requestResponseMarker(source);
const providerResponseVersion = (comment: Comment | null) => comment?.body?.match(/<!-- paperclip-response-version:([^ ]+) -->/)?.[1];
const isRequestPause = (source: Source, comment: Comment) =>
  comment.body?.startsWith(`${GITHUB_PAUSED_STATUS_TEXT}\n\n`) && comment.body.includes(requestResponseMarker(source)) &&
  comment.body.includes(statusMarker) && !comment.body.includes("<!-- paperclip-response-state:final -->");

async function* responsePages(source: Source, api: Api) {
  const list = source.replyId ? `/pulls/${source.number}/comments` : `/issues/${source.number}/comments`;
  for (let page = 1; page <= 100; page++) {
    const rows = await api.request<Comment[]>(`${list}?per_page=100&page=${page}`);
    yield rows.filter(row => row.user?.login === source.endpoint.botUsername);
    if (rows.length < 100) return;
  }
  throw conflict("GitHub history is too large to safely recover the response");
}

async function findResponseComment(source: Source, api: Api, legacyMarkers: string[] = []): Promise<Comment | null> {
  const marker = responseMarker(source);
  let legacy: Comment | null = null;
  for await (const rows of responsePages(source, api)) {
    const found = rows.find(row => row.body?.includes(marker));
    if (found) return found;
    legacy ??= rows.find(row => legacyMarkers.some(marker => row.body?.includes(marker))) ?? null;
  }
  return legacy;
}

/** Choose under the publication lease, before either a POST or a PATCH. A
 * missing receipt doesn't rule out a visible pause (or a successful edit).
 * Read the thread once for the whole group, not once per joined message. */
async function ownsExhaustionNotice(source: Source, api: Api, group: { deliveryIds: string[]; live: string[] }, body: string) {
  if (!group.live.includes(source.delivery.id)) return false;
  if (group.deliveryIds.length === 1) return true;
  const members = group.deliveryIds.map(id => ({ ...source, delivery: { ...source.delivery, id } }));
  const byMarker = new Map(members.map(member => [requestResponseMarker(member), member]));
  const paused = new Set<string>();
  for await (const rows of responsePages(source, api)) {
    for (const row of rows) {
      const marker = row.body?.match(/<!-- paperclip-response:[a-f0-9]{64} -->/)?.[0];
      const member = marker && byMarker.get(marker);
      if (!member || !row.body?.includes(responseMarker(member))) continue;
      if (holdsStatusNotice(row.body) && row.body.startsWith(`${body}\n\n`)) return false;
      if (isRequestPause(member, row)) paused.add(member.delivery.id);
    }
  }
  // Both lists are newest first. Prefer editing a pause to posting beside it.
  return (group.live.find(id => paused.has(id)) ?? group.live[0]) === source.delivery.id;
}

/** One durable, App-owned comment per accepted request. Callers hold the same
 * repository publication lease used by agent replies and review summaries.
 * Reconnect epochs fence publication attempts, not the durable comment identity.
 * Legacy receipts are also checked against the App-owned provider comment. */
async function stageResponse(db: Db, source: Source) {
  const lookup = () => db.select().from(chatActions).where(and(
    eq(chatActions.companyId, source.endpoint.companyId), eq(chatActions.endpointId, source.endpoint.id),
    eq(chatActions.providerActionId, actionKey(source.delivery.id)),
  )).then(rows => rows[0]);
  const existing = await lookup();
  const response = existing ?? await db.transaction(async tx => {
    await notifyChatResponseAvailability(tx, { companyId: source.endpoint.companyId, deliveryId: source.delivery.id });
    const [inserted] = await tx.insert(chatActions).values({
      companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
      conversationId: source.conversation.id, deliveryId: source.delivery.id,
      principalId: source.delivery.principalId, kind: "github_response_comment",
      providerActionId: actionKey(source.delivery.id),
      payload: { botExternalId: source.endpoint.botExternalId, agentId: source.endpoint.assignedAgentId },
      status: "received",
    }).onConflictDoNothing().returning();
    return inserted;
  }) ?? await lookup();
  if (!response || response.conversationId !== source.conversation.id ||
      (response.payload.botExternalId !== undefined && response.payload.botExternalId !== source.endpoint.botExternalId) ||
      response.payload.agentId !== source.endpoint.assignedAgentId)
    throw forbidden("GitHub response binding changed");
  return response;
}

/** End the revisit of a settled request that writes no new notice: only a run
 * created after this one takes the request up again. */
const parkRevisit = (tx: Transaction, response: Pick<typeof chatActions.$inferSelect, "id" | "companyId" | "status" | "result">, runCreatedAt: Date) =>
  tx.update(chatActions).set({ result: { ...response.result, revisitParkedAt: runCreatedAt.toISOString() }, updatedAt: new Date() })
    .where(and(eq(chatActions.id, response.id), eq(chatActions.companyId, response.companyId),
      eq(chatActions.status, response.status), sql`${chatActions.result}->>'final' = 'true'`));

/** Check after writing the acknowledgement row, not before the provider call:
 * the recovery sweep may have settled the wake while the write was in flight. */
async function reconcileLateAcknowledgement(tx: Transaction, source: Source) {
  const scope = { companyId: source.endpoint.companyId, endpointId: source.endpoint.id, deliveryId: source.delivery.id };
  if (source.conversation.issueId && source.endpoint.assignedAgentId && await closedBeforeRun(tx, {
    ...scope, issueId: source.conversation.issueId, agentId: source.endpoint.assignedAgentId,
  })) await reconcileClosedGitHubResponse(tx, scope);
}

export async function writeGitHubResponseComment(
  db: Db, source: Source, api: Api, lease: Lease,
  input: { body: string; final: boolean; versionAt?: Date; acknowledgement?: boolean; preserveFinal?: boolean; pausedVersion?: string;
    /** A Paperclip status notice (paused, stopped, no reply), not the agent's own words. */
    status?: boolean; closingPause?: boolean;
    /** Fork: a new notice, not an edit of the request's own pause. It replaces another status notice at most. */
    notStarted?: boolean },
  assertCurrent: ResponseGuard,
) {
  await assertCurrent();
  const response = await stageResponse(db, source);
  const shared = isMainPullResponse(source);
  const target = shared ? await stagePullResponse(db, source) : response;
  const versionAt = input.versionAt ?? source.delivery.createdAt;
  // The main PR comment is shared by every request. A status notice for one
  // request never replaces a newer response or a published review: it settles
  // that request against the comment as it stands, so nothing retries it later.
  const settleStatus = async (current: { id: string; url: string }, code: string) => {
    if (shared) await retireLegacyResponsePlaceholder(source, response.result, current, api, assertCurrent);
      await lease.commit(async tx => {
        await tx.update(chatActions).set({ status: "processed", result: {
          ...current, final: true, statusNotice: false, code, versionAt: versionAt.toISOString(),
        }, updatedAt: new Date() }).where(and(eq(chatActions.id, response.id),
          sql`(coalesce(${chatActions.result}->>'final', 'false') <> 'true'
            or (${chatActions.result}->>'versionAt')::timestamptz < ${versionAt.toISOString()}::timestamptz)`));
      await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
        companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
        conversationId: source.conversation.id, deliveryId: source.delivery.id,
      });
    });
    return current;
  };
  // A later run's write of the same request may replace a status notice. The
  // provider comment decides below whether the stored final is one.
  const replacesStatus = !input.acknowledgement && !input.final && mayHoldStatusNotice(response.result) &&
    !!input.versionAt && Date.parse(String(response.result!.versionAt)) < input.versionAt.getTime();
  if (target.result?.id && Date.parse(String(target.result.versionAt)) > versionAt.getTime()) {
    if (shared && input.status)
      return settleStatus({ id: String(target.result.id), url: String(target.result.url) }, "status_superseded");
    if (!input.acknowledgement) throw conflict("A newer GitHub response has already been published");
    if (shared) await retireLegacyResponsePlaceholder(source, response.result,
      { id: String(target.result.id), url: String(target.result.url) }, api, assertCurrent);
    await lease.commit(async tx => { await tx.update(chatActions).set({ status: "processed", result: {
      ...response.result, id: target.result!.id, url: target.result!.url,
      final: response.result?.final === true, code: "acknowledgement_superseded", versionAt: versionAt.toISOString(),
    }, updatedAt: new Date() }).where(eq(chatActions.id, response.id)); });
    return { id: String(target.result.id), url: String(target.result.url) };
  }
  // A delayed acknowledgement or progress retry must never replace a result.
  if (response.result?.id && (!shared || response.result.id === target.result?.id) && (input.acknowledgement || (response.result.final === true && !input.final && !replacesStatus) ||
      (input.versionAt && Date.parse(String(response.result.versionAt)) > input.versionAt.getTime()))) {
    if (!input.acknowledgement && response.result.final === true && !input.final)
      throw conflict("This GitHub response is already final");
    if (["received", "failed"].includes(response.status) || (response.status === "processed" &&
        input.pausedVersion && response.result.pausedVersion !== input.pausedVersion)) await lease.commit(async tx => {
      await tx.update(chatActions).set({ status: "processed",
        result: { ...response.result, ...(input.pausedVersion ? { pausedVersion: input.pausedVersion } : {}) }, updatedAt: new Date() })
        .where(and(eq(chatActions.id, response.id), eq(chatActions.status, response.status)));
    });
    return { id: String(response.result.id), url: String(response.result.url) };
  }
  const marker = responseMarker(source);
  const list = source.replyId ? `/pulls/${source.number}/comments` : `/issues/${source.number}/comments`;
  const item = source.replyId ? "/pulls/comments" : "/issues/comments";
  await assertCurrent();
  let previous: Comment | null = null;
  if (target.result?.id) {
    // Never recreate a deleted comment or edit an arbitrary caller-selected ID.
    if (!/^[1-9][0-9]*$/.test(String(target.result.id))) throw forbidden("Invalid GitHub response receipt");
    try {
      previous = await api.request<Comment>(`${item}/${target.result.id}`);
    } catch (error) {
      const details = error instanceof HttpError ? error.details as { providerStatus?: number } | undefined : undefined;
      // Only a 404 for this exact comment proves it was deleted; a token or
      // repository-access failure is not.
      if (details?.providerStatus === 404) throw conflict("GitHub response comment was deleted", { code: "github_response_deleted" });
      throw error;
    }
    if (!previous.body?.includes(marker) || previous.user?.login !== source.endpoint.botUsername)
      throw forbidden("GitHub response is no longer owned by this App");
  } else {
    previous = await findResponseComment(source, api, shared ? await legacyPullResponseMarkers(db, source) : []);
  }
  await assertCurrent();
  // Re-read the actual publication before editing. A newer request may have
  // taken the shared comment, or the recovered pause may have disappeared.
  if (input.closingPause) {
    if (!previous) throw conflict("GitHub response comment was deleted", { code: "github_response_deleted" });
    if (!isRequestPause(source, previous))
      return settleStatus({ id: String(previous.id), url: previous.html_url }, "status_superseded");
  }
  // Fork: a review from before the final mark is an answer, too.
  if (input.notStarted && previous && !holdsAnyStatus(previous.body))
    return settleStatus({ id: String(previous.id), url: previous.html_url }, "published_response_kept");
  const providerVersion = providerResponseVersion(previous);
  const keepsResponse = holdsPublishedResponse(previous?.body);
  if (shared && input.status && previous && (keepsResponse || (providerVersion && Date.parse(providerVersion) > versionAt.getTime())))
    return settleStatus({ id: String(previous.id), url: previous.html_url }, keepsResponse ? "published_response_kept" : "status_superseded");
  if (providerVersion && Date.parse(providerVersion) > versionAt.getTime()) throw conflict("A newer GitHub response has already been published");
  const sameRequest = !shared || previous?.body?.includes(requestResponseMarker(source)) === true;
  const alreadyFinal = sameRequest && holdsPublishedResponse(previous?.body);
  // Whichever request published it (the main PR comment is shared), an answer
  // is never replaced by a later run's write.
  if (replacesStatus && holdsPublishedResponse(previous?.body)) throw conflict("This GitHub response is already final");
  const body = `${projectSafeChatPublicationText(input.body)}\n\n${marker}${shared ? `\n${requestResponseMarker(source)}` : ""}\n<!-- paperclip-response-version:${versionAt.toISOString()} -->${input.status ? `\n${statusMarker}` : ""}${input.final ? "\n<!-- paperclip-response-state:final -->" : ""}`;
  const preserved = previous && (previous.body === body || (input.acknowledgement && (sameRequest || (shared && previous.body?.includes("<!-- paperclip-response-state:final -->")))) || (alreadyFinal && !input.final) ||
    (input.preserveFinal && holdsPublishedResponse(previous.body)) || (input.status && holdsPublishedResponse(previous.body))) ? previous : null;
  const posted = preserved && (!shared || preserved.body?.includes(marker)) ? preserved : await mutateResponse<Comment>(
    api, previous ? `${item}/${previous.id}` : source.replyId
      ? `/pulls/${source.number}/comments/${source.replyId}/replies` : list,
    previous ? "PATCH" : "POST", preserved ? `${preserved.body}\n${marker}` : body, assertCurrent,
  );
  if (!posted || !Number.isSafeInteger(posted.id) || posted.id <= 0 || !posted.html_url)
    throw conflict("GitHub response delivery was not confirmed");
  if (shared) await retireLegacyResponsePlaceholder(source, response.result,
    { id: String(posted.id), url: posted.html_url }, api, assertCurrent);
  await assertCurrent();
  const receipt = { id: String(posted.id), url: posted.html_url };
  await lease.commit(async tx => {
    if (shared) await tx.update(chatActions).set({ result: {
      ...receipt, final: input.final || alreadyFinal || Boolean(preserved?.body?.includes("<!-- paperclip-response-state:final -->")),
      versionAt: versionAt.toISOString(), deliveryId: source.delivery.id,
    }, updatedAt: new Date() }).where(eq(chatActions.id, target.id));
    await tx.update(chatActions).set({ status: "processed", result: {
      ...receipt, final: input.final || alreadyFinal, versionAt: versionAt.toISOString(),
      statusNotice: holdsStatusNotice(preserved ? preserved.body : body),
      ...(input.pausedVersion ? { pausedVersion: input.pausedVersion } : {}),
    }, updatedAt: new Date() }).where(eq(chatActions.id, response.id));
    if (input.final || alreadyFinal) {
      await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
        companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
        conversationId: source.conversation.id, deliveryId: source.delivery.id,
      });
    } else if (input.pausedVersion) await reconcileLateAcknowledgement(tx, source);
    await logActivity(tx as unknown as Db, { companyId: source.endpoint.companyId,
      actorType: "system", actorId: "github-response", action: "chat_github.response_updated",
      entityType: "chat_endpoint", entityId: source.endpoint.id,
      details: { deliveryId: source.delivery.id, final: input.final, ...receipt } });
  });
  return receipt;
}

// Maintenance and coalesced requests have their own delivery binding. When the
// primary guard has just checked this pull, reuse that SHA for the sibling.
const staleResponse = Symbol("stale GitHub response");
async function assertResponseHead(source: Source, api: Api, checkedHead?: string) {
  const expected = automaticResponseHead(source);
  if (expected === undefined) return;
  const current = checkedHead ?? (await api.request<{ head: { sha: string } }>(`/pulls/${source.number}`)).head.sha;
  if (current !== expected) throw staleResponse;
}

async function cancelStaleResponse(lease: Lease, source: Source) {
  await lease.commit(async tx => {
    await notifyChatResponseAvailability(tx, { companyId: source.endpoint.companyId, deliveryId: source.delivery.id });
    await tx.update(chatActions).set({
      status: "cancelled", updatedAt: new Date(),
      result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || '{"final":true,"retryable":false,"code":"stale_head"}'::jsonb`,
    }).where(and(eq(chatActions.companyId, source.endpoint.companyId), eq(chatActions.endpointId, source.endpoint.id),
      eq(chatActions.deliveryId, source.delivery.id), eq(chatActions.kind, "github_response_comment")));
    // A push can strand published progress without a terminal edit. Settle
    // only this delivery's receipt, never a newer request's shared comment.
    if (isMainPullResponse(source)) {
      await tx.update(chatActions).set({
        result: sql`${chatActions.result} || '{"final":true}'::jsonb`, updatedAt: new Date(),
      }).where(and(
        eq(chatActions.companyId, source.endpoint.companyId), eq(chatActions.endpointId, source.endpoint.id),
        eq(chatActions.conversationId, source.conversation.id), eq(chatActions.kind, "github_pr_response_comment"),
        eq(chatActions.status, "processed"), sql`${chatActions.result}->>'deliveryId' = ${source.delivery.id}`,
        sql`${chatActions.result}->>'final' = 'false'`,
      ));
    }
    await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
      companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
      conversationId: source.conversation.id, deliveryId: source.delivery.id,
    });
  });
}

export function githubResponseCommentService(db: Db, fetchImpl = fetch) {
  async function context(deliveryId: string) {
    const [row] = await db.select({ ...githubResponseAuthorityFields,
      assignee: issues.assigneeAgentId, issueStatus: issues.status, sourceMessageId: chatMessageLinks.commentId }).from(chatMessageLinks)
      .innerJoin(chatDeliveries, and(eq(chatDeliveries.id, chatMessageLinks.deliveryId), eq(chatDeliveries.companyId, chatMessageLinks.companyId)))
      .innerJoin(chatConversations, and(eq(chatConversations.id, chatMessageLinks.conversationId), eq(chatConversations.companyId, chatMessageLinks.companyId)))
      .innerJoin(chatEndpoints, and(eq(chatEndpoints.id, chatConversations.endpointId), eq(chatEndpoints.companyId, chatConversations.companyId)))
      .innerJoin(chatEndpointResources, eq(chatEndpointResources.id, chatConversations.resourceId))
      .innerJoin(chatGitHubConfigurations, eq(chatGitHubConfigurations.endpointId, chatEndpoints.id))
      .innerJoin(issues, and(eq(issues.id, chatConversations.issueId), eq(issues.companyId, chatEndpoints.companyId)))
      .where(and(eq(chatMessageLinks.deliveryId, deliveryId), eq(chatMessageLinks.direction, "inbound"), eq(chatEndpoints.provider, "github")));
    if (!row || !row.delivery.principalId || !["processing", "processed"].includes(row.delivery.state) ||
        !["active", "verifying"].includes(row.endpoint.status) || !row.toolsEnabled ||
        !row.resource.enabled || row.resource.availability !== "available" || row.assignee !== row.endpoint.assignedAgentId)
      throw forbidden("GitHub request is no longer authorized");
    const access = await githubChatPrincipalAccess(db, row.endpoint, row.delivery.principalId);
    if (!access?.allowed) throw forbidden("The initiating GitHub person is no longer authorized");
    const automatic = (row.delivery.normalizedEvent.githubAutomatic ?? row.delivery.normalizedEvent.githubIssue) as
      { context: GitHubAutomaticPolicyContext } | undefined;
    if (automatic && !(await githubAutomaticAdmission(db, row.endpoint, automatic.context))?.allowed)
      throw forbidden("Automatic GitHub task authority changed");
    const match = /^github:([^:]+):(?:issue:)?([1-9][0-9]*)(?::rc:([1-9][0-9]*))?$/.exec(row.conversation.externalThreadId);
    const repositoryId = String(row.resource.metadata.providerRepositoryId ?? "");
    if (!match || match[1]!.toLowerCase() !== row.resource.providerResourceId.toLowerCase() || !/^[1-9][0-9]*$/.test(repositoryId))
      throw forbidden("Invalid GitHub request repository");
    return { ...row, repositoryId, repository: match[1]!, number: Number(match[2]), replyId: match[3] ?? null };
  }
  /** A later request whose message nobody removed owns the pull request's one comment. */
  async function overtaken(source: Source, group: { deliveryIds: string[] }) {
    if (!isMainPullResponse(source)) return false;
    const [newer] = await db.select({ id: chatActions.id }).from(chatActions)
      .innerJoin(chatDeliveries, and(eq(chatDeliveries.id, chatActions.deliveryId), eq(chatDeliveries.companyId, chatActions.companyId)))
      .where(and(eq(chatActions.companyId, source.endpoint.companyId), eq(chatActions.endpointId, source.endpoint.id),
        eq(chatActions.conversationId, source.conversation.id), sql`${chatActions.kind} = 'inbound_wakeup'`,
        sql`${chatActions.payload}->>'issueId' = ${source.conversation.issueId}`,
        notInArray(chatActions.deliveryId, group.deliveryIds), gt(chatDeliveries.createdAt, source.delivery.createdAt), liveSourceComment)).limit(1);
    return Boolean(newer);
  }
  async function acknowledge(deliveryId: string, finalBody?: string, assertRun?: () => Promise<void>, canContinue = () => true) {
    if (!canContinue()) return;
    const source = await context(deliveryId);
    // Persist before competing for the publication lane. A busy lane leaves
    // durable acknowledgement work for maintenance instead of losing it.
    await stageResponse(db, source);
    if (!canContinue()) return;
    return withGitHubPublicationLease(db, { companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
      repositoryId: source.repositoryId, number: source.number }, (input, init) => {
      if (!canContinue()) throw stoppedAcknowledgement;
      return fetchImpl(input, init);
    }, async lease => {
      const assertCurrent = async () => {
        await assertRun?.();
        const current = await context(deliveryId);
        if (generation(current.endpoint) !== generation(source.endpoint) || current.endpoint.assignedAgentId !== source.endpoint.assignedAgentId)
          throw forbidden("GitHub response binding changed");
      };
      await assertCurrent();
      let onlyExisting = false;
      let closingPause = false;
      let outOfTries: Awaited<ReturnType<typeof githubResponseExecution>>["outOfTries"] = null;
      let finalVersionAt: Date | undefined;
      let requestPaused = false;
      let preserveFinal = false;
      let pausedVersion: string | undefined;
      /** The start of the later run that took up this settled request. */
      let revisitedBy: Date | undefined;
      if (finalBody === undefined) {
        const existing = await stageResponse(db, source);
        const execution = await githubResponseExecution(db, {
          companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
          agentId: source.endpoint.assignedAgentId!, issueId: source.conversation.issueId!, deliveryId,
          sourceMessageId: source.sourceMessageId, issueStatus: source.issueStatus,
          checkClosedPause: existing.result?.checkClosedPause === true,
          pausedNoticeVersionAt: existing.result?.id && existing.result.pausedVersion && !existing.result.final
            ? String(existing.result.versionAt ?? source.delivery.createdAt.toISOString()) : undefined,
          deliveryCreatedAt: source.delivery.createdAt, threadId: source.conversation.externalThreadId,
        });
        if (execution.reply === "unsettled") {
          // An acknowledged request waits for its reply to settle without
          // spending delivery retries; the terminal sweep reads it again.
          if (existing.status === "processed" && (existing.result?.id || existing.result?.code === "deferred_until_result"))
            return existing.result?.id ? { id: String(existing.result.id), url: String(existing.result.url) } : undefined;
          throw conflict("GitHub reply is still being resolved");
        }
        if (execution.presentationPending) return;
        // A status notice settles the request only for the run it reports on;
        // a later run of the same request settles it again, once per run.
        const laterRun = takesUpSettledRequest(existing.result, execution.runCreatedAt);
        revisitedBy = laterRun ? execution.runCreatedAt : undefined;
        if (isMainPullResponse(source) && execution.passiveResponseWait) {
          // Preserve the shared assessment when this exact run intentionally waits
          // without publishing. Retire only its request acknowledgement, or, for
          // a revisited status notice, park this run version without a write.
          await lease.commit(async tx => {
            await notifyChatResponseAvailability(tx, { companyId: source.endpoint.companyId, deliveryId });
            if (revisitedBy) { await parkRevisit(tx, existing, revisitedBy); return; }
            await tx.update(chatActions).set({ status: "cancelled",
              result: { ...existing.result, final: true, code: "passive_response_wait" }, updatedAt: new Date(),
            }).where(and(eq(chatActions.id, existing.id), eq(chatActions.companyId, source.endpoint.companyId),
              sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`));
            await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
              companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
              conversationId: source.conversation.id, deliveryId: source.delivery.id,
            });
          });
          return;
        }
        if (existing.result?.final === true && !laterRun) return existing.result.id ? { id: String(existing.result.id), url: String(existing.result.url) } : undefined;
        if (execution.paused && existing.status === "processed" && existing.result?.id && existing.result?.pausedVersion === execution.version)
          return existing.result.id ? { id: String(existing.result.id), url: String(existing.result.url) } : undefined;
        pausedVersion = execution.paused ? execution.version : undefined;
        requestPaused = execution.paused;
        preserveFinal = execution.reply === "confirmed" || execution.reviewCheck;
        closingPause = execution.closingPause;
        outOfTries = execution.outOfTries;
        onlyExisting = (closingPause || preserveFinal) && !existing.result?.id;
        finalBody = execution.body;
        finalVersionAt = execution.versionAt;
        if (finalBody === undefined && existing.result?.id && (!isMainPullResponse(source) ||
            (await stagePullResponse(db, source)).result?.id === existing.result.id)) {
          await lease.commit(async tx => { await tx.update(chatActions).set({
            status: ["received", "failed"].includes(existing.status) ? "processed" : existing.status,
            updatedAt: new Date(),
          }).where(and(eq(chatActions.id, existing.id), eq(chatActions.status, existing.status))); });
          return { id: String(existing.result.id), url: String(existing.result.url) };
        }
        if (finalBody === undefined) {
          const [fast] = await db.select({ request: fastResponseRequests, publicationState: chatPublications.state })
            .from(fastResponseRequests).leftJoin(chatPublications, and(
              eq(chatPublications.companyId, fastResponseRequests.companyId),
              eq(chatPublications.commentId, fastResponseRequests.commentId),
              eq(chatPublications.endpointId, fastResponseRequests.endpointId),
              eq(chatPublications.conversationId, fastResponseRequests.conversationId),
            )).where(and(eq(fastResponseRequests.companyId, source.endpoint.companyId),
              eq(fastResponseRequests.endpointId, source.endpoint.id),
              eq(fastResponseRequests.deliveryId, deliveryId))).limit(1);
          if (fast && ["published", "delivery_unknown"].includes(fast.publicationState ?? "")) {
            await lease.commit(async tx => { await tx.update(chatActions).set({
              status: "processed", result: { code: "fast_response_superseded" }, updatedAt: new Date(),
            }).where(eq(chatActions.id, existing.id)); });
            return;
          }
          // Keep durable fallback work pending while the contextual receipt can
          // still arrive. Never race an in-flight or ambiguous external send.
          if (fast && (fast.publicationState === "streaming" ||
              (fast.request.expiresAt.getTime() > Date.now() &&
                (["pending", "running"].includes(fast.request.status) ||
                  ["pending", "retry"].includes(fast.publicationState ?? ""))))) return;
          // Do not post a placeholder "Working on this…" / "Review queued…"
          // comment on GitHub. Automatic PR reviews report live status through
          // the GitHub Check Run, and explicit @mentions use the eyes receipt
          // reaction; the first comment is posted only when results (or a
          // terminal status notice) are ready so subscribers get notified once.
          await lease.commit(async tx => {
            await tx.update(chatActions).set({
              status: "processed",
              result: {
                ...existing.result,
                final: false,
                code: "deferred_until_result",
                versionAt: source.delivery.createdAt.toISOString(),
              },
              updatedAt: new Date(),
            }).where(and(eq(chatActions.id, existing.id), eq(chatActions.companyId, source.endpoint.companyId), sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`));
            await reconcileLateAcknowledgement(tx, source);
          });
          return existing.result?.id ? { id: String(existing.result.id), url: String(existing.result.url) } : undefined;
        }
      }
      const repositoryApi = async (): Promise<Api> => {
        const github = await githubBotRepositoryClient(db, source.endpoint.companyId, source.endpoint.id, source.repositoryId, lease.fetch);
        const prefix = `/repos/${source.repository.split("/").map(encodeURIComponent).join("/")}`;
        return { request: (path, options) => github(`${prefix}${path}`, options) };
      };
      // For a skipped request, a newer staged acknowledgement alone does not
      // own the shared comment. The writer checks its marker and version instead.
      if (isMainPullResponse(source) && !closingPause) {
        const versionAt = finalVersionAt ?? new Date();
        const [newer] = await db.select({ id: chatActions.id }).from(chatActions)
          .innerJoin(chatDeliveries, and(eq(chatDeliveries.id, chatActions.deliveryId), eq(chatDeliveries.companyId, chatActions.companyId)))
          .where(and(
            eq(chatActions.companyId, source.endpoint.companyId),
            eq(chatActions.endpointId, source.endpoint.id),
            eq(chatActions.conversationId, source.conversation.id),
            // Literal, so that a generic plan can use the partial index on conversation_id.
            sql`${chatActions.kind} = 'github_response_comment'`,
            ne(chatActions.deliveryId, deliveryId),
            gt(chatDeliveries.createdAt, source.delivery.createdAt),
          )).limit(1);
        if (newer) {
          const existing = await stageResponse(db, source);
          // Before the sweep, a retry can still own the visible pause even if
          // its POST receipt was lost. A settled request no longer owns it.
          const visible = !revisitedBy && requestPaused ? await findResponseComment(source, await repositoryApi()) : null;
          if (visible && isRequestPause(source, visible)) {
            const receipt = { id: String(visible.id), url: visible.html_url };
            await assertCurrent();
            await lease.commit(async tx => {
              await tx.update(chatActions).set({ status: "processed", updatedAt: new Date(), result: {
                ...receipt, final: false, pausedVersion, versionAt: providerResponseVersion(visible) ?? versionAt.toISOString(),
              } }).where(and(eq(chatActions.id, existing.id), eq(chatActions.companyId, source.endpoint.companyId), sql`${chatActions.result}->>'final' is distinct from 'true'`));
              await reconcileLateAcknowledgement(tx, source);
            });
            return receipt;
          }
          await lease.commit(async tx => {
            // A settled request needs no new notice, but its eyes receipt may still be there.
            if (revisitedBy) await parkRevisit(tx, existing, revisitedBy);
            else await tx.update(chatActions).set({
              status: "processed",
              result: { ...existing.result, final: true, code: "status_superseded", versionAt: versionAt.toISOString() },
              updatedAt: new Date(),
            }).where(and(eq(chatActions.id, existing.id), eq(chatActions.companyId, source.endpoint.companyId), sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`));
            await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
              companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
              conversationId: source.conversation.id, deliveryId: source.delivery.id,
            });
          });
          return existing.result?.id ? { id: String(existing.result.id), url: String(existing.result.url) } : undefined;
        }
      }
      const api = await repositoryApi();
      const superseded = outOfTries && !outOfTries.removed &&
        !await ownsExhaustionNotice(source, api, outOfTries, finalBody);
      const recovered = onlyExisting && !superseded ? await findResponseComment(source, api) : null;
      // Fork: GitHub shows no pause for this request that could say it, so the notice is a comment of its own.
      if (outOfTries && !outOfTries.removed && !superseded && onlyExisting && closingPause && !(recovered && isRequestPause(source, recovered))
        && (!recovered || isMainPullResponse(source)) && !await overtaken(source, outOfTries))
        return writeGitHubResponseComment(db, source, api, lease,
          { body: finalBody, final: true, status: true, notStarted: true, versionAt: new Date() }, assertCurrent);
      if (superseded || (onlyExisting && (!recovered || (closingPause && !isRequestPause(source, recovered))))) {
        const existing = await stageResponse(db, source);
        await lease.commit(async tx => {
          if (revisitedBy) await parkRevisit(tx, existing, revisitedBy);
          else await tx.update(chatActions).set({ status: closingPause ? "processed" : "cancelled", updatedAt: new Date(),
            result: superseded ? { ...existing.result, final: true, statusNotice: false, code: "status_superseded" }
              : closingPause ? { final: true, statusNotice: false, code: "task_closed" } : { final: true, code: "run_already_answered" },
          }).where(and(eq(chatActions.id, existing.id), eq(chatActions.companyId, source.endpoint.companyId), sql`${chatActions.result}->>'final' is distinct from 'true'`));
          await stageGitHubDeliveryReceiptRemoval(tx as unknown as Db, {
            companyId: source.endpoint.companyId, endpointId: source.endpoint.id,
            conversationId: source.conversation.id, deliveryId: source.delivery.id,
          });
        });
        return;
      }
      if (closingPause && recovered) {
        const version = Date.parse(providerResponseVersion(recovered) ?? "");
        if (Number.isFinite(version)) finalVersionAt = new Date(version);
      }
      try {
        return await writeGitHubResponseComment(db, source, api, lease,
          { body: finalBody, final: !requestPaused, closingPause,
            acknowledgement: false, status: true, preserveFinal, pausedVersion,
            versionAt: finalVersionAt ?? new Date() }, async phase => {
            await assertCurrent();
            if (phase === "write") await assertResponseHead(source, api);
          });
      } catch (error) {
        if (error !== staleResponse) throw error;
        await cancelStaleResponse(lease, source);
      }
    });
  }
  async function requestsForRun(input: { companyId: string; endpointId: string; issueId: string; runId: string }) {
    const [run] = await db.select(responseRunColumns).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    if (!run || boundRunIssueId(run) !== input.issueId) throw forbidden("GitHub run has no request binding");
    const originMessageId = await chatRunSourceMessageId(db, run, { allowLegacyWakeComment: true, provider: "github" });
    const ids = [...new Set([originMessageId, run.contextSnapshot?.wakeCommentId, ...(Array.isArray(run.contextSnapshot?.wakeCommentIds) ? run.contextSnapshot.wakeCommentIds : [])].filter((id): id is string => typeof id === "string"))];
    if (!ids.length) throw forbidden("GitHub run has no request binding");
    const links = await db.select({ deliveryId: chatMessageLinks.deliveryId }).from(chatMessageLinks)
      .innerJoin(chatConversations, and(eq(chatConversations.id, chatMessageLinks.conversationId), eq(chatConversations.companyId, input.companyId),
        eq(chatConversations.endpointId, input.endpointId), eq(chatConversations.issueId, input.issueId)))
      .where(and(eq(chatMessageLinks.companyId, input.companyId), eq(chatMessageLinks.endpointId, input.endpointId),
        inArray(chatMessageLinks.commentId, ids), eq(chatMessageLinks.direction, "inbound")))
      .orderBy(asc(chatMessageLinks.createdAt));
    return { run, links };
  }
  async function finishRun(input: { companyId: string; endpointId: string; issueId: string; runId: string; closePrimary?: boolean },
    primary: Source, receipt: { id: string; url: string }, api: Api, lease: Lease, assertCurrent: ResponseGuard) {
    const { run, links } = await requestsForRun(input);
    if (run.agentId !== primary.endpoint.assignedAgentId) throw forbidden("GitHub response authority changed");
    for (const link of links) {
      if (!link.deliveryId || (link.deliveryId === primary.delivery.id && !input.closePrimary)) continue;
      const sibling = await context(link.deliveryId);
      if (sibling.endpoint.id !== primary.endpoint.id || sibling.number !== primary.number || sibling.replyId !== primary.replyId || sibling.conversation.id !== primary.conversation.id)
        throw forbidden("Coalesced GitHub response belongs to another conversation");
      const [response] = await db.select().from(chatActions).where(and(eq(chatActions.deliveryId, link.deliveryId), eq(chatActions.kind, "github_response_comment")));
      if (!response || response.result?.final === true) continue;
      const assertSibling: ResponseGuard = async phase => {
        await context(sibling.delivery.id);
        await assertCurrent(phase);
        if (phase === "write") await assertResponseHead(sibling, api, automaticResponseHead(primary));
      };
      const shared = isMainPullResponse(primary) && !input.closePrimary;
      // Never create a sibling placeholder just to close it. Mark a failed
      // acknowledgement settled so its maintenance retry cannot post later.
      if (!shared && !response.result?.id && !(await findResponseComment(sibling, api))) {
        await lease.commit(async tx => { await tx.update(chatActions).set({ status: "cancelled", result: { final: true, code: "run_already_answered" }, updatedAt: new Date() }).where(eq(chatActions.id, response.id)); });
        continue;
      }
      try {
        if (shared) {
          // Settle against the main comment without replacing it with a link to itself.
          await retireLegacyResponsePlaceholder(sibling, response.result, receipt, api, assertSibling);
          await lease.commit(async tx => { await tx.update(chatActions).set({ status: "processed",
            result: { ...response.result, ...receipt, final: true }, updatedAt: new Date(),
          }).where(eq(chatActions.id, response.id)); });
          continue;
        }
        await writeGitHubResponseComment(db, sibling, api, lease, {
          body: link.deliveryId === primary.delivery.id
            ? `Review complete. See the [review finding](${receipt.url}).`
            : `Handled with the [response to this request](${receipt.url}).`, final: true, versionAt: new Date(),
        }, assertSibling);
      } catch (error) {
        if (error === staleResponse) {
          await cancelStaleResponse(lease, sibling);
          continue;
        }
        const details = error instanceof HttpError ? error.details as { code?: string; providerStatus?: number } | undefined : undefined;
        const deleted = responseCommentDeleted(error) || (details?.code === "github_bot_operation_failed" && details.providerStatus === 404);
        if (!response.result?.id || !deleted) throw error;
        // A human can delete an earlier working comment while the coalesced
        // review runs. Settle that exact receipt without recreating the comment
        // or blocking the current response and check publication.
        await assertCurrent();
        await context(link.deliveryId);
        await lease.commit(async tx => { await tx.update(chatActions).set({ status: "cancelled",
          result: { ...response.result, final: true, code: "response_deleted" }, updatedAt: new Date(),
        }).where(and(eq(chatActions.id, response.id), eq(chatActions.companyId, input.companyId),
          eq(chatActions.endpointId, input.endpointId))); });
      }
    }
  }
  async function failRun(input: { companyId: string; endpointId: string; issueId: string; runId: string; body: string }) {
    const { run, links } = await requestsForRun(input);
    let receipt: { id: string; url: string } | undefined;
    for (const link of links) {
      if (!link.deliveryId) continue;
      const responseForRequest = async () => (await db.select({ result: chatActions.result }).from(chatActions).where(and(
        eq(chatActions.companyId, input.companyId), eq(chatActions.endpointId, input.endpointId),
        eq(chatActions.deliveryId, link.deliveryId!), eq(chatActions.kind, "github_response_comment"),
      )).limit(1))[0];
      if ((await responseForRequest())?.result?.final === true) continue;
      const assertRun = async () => {
        const source = await context(link.deliveryId!);
        const [current] = await db.select(responseRunColumns).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
        if (!current || current.agentId !== source.endpoint.assignedAgentId ||
            !(FINISHED_RUN_STATUSES as readonly string[]).includes(current.status) ||
            source.endpoint.id !== input.endpointId || source.conversation.issueId !== input.issueId ||
            boundRunIssueId(current) !== input.issueId)
          throw forbidden("GitHub failure authority changed");
        const [latest] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, source.endpoint.assignedAgentId),
          sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`,
        )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
        if (latest?.id !== run.id) throw forbidden("A newer GitHub run owns the response");
        if ((await responseForRequest())?.result?.final === true) throw forbidden("GitHub request already has a final response");
        if (current.nativePresentationPending) throw conflict("GitHub native response presentation is still being resolved");
        if (awaitsAutomaticContinuation(current, true)) throw conflict("GitHub run continues automatically");
        if (isMainPullResponse(source) && current.passiveResponseWait) throw forbidden("GitHub run intentionally yielded without a new response");
        if (await githubRunReplyState(db, input) !== "none") throw conflict("GitHub reply is still being resolved");
      };
      const source = await context(link.deliveryId);
      const notice = await latestResponseNotice(db, { companyId: input.companyId,
        endpointId: input.endpointId, issueId: input.issueId, since: source.delivery.createdAt, threadId: source.conversation.externalThreadId });
      // A run that published this request's review check has handled it, as githubResponseExecution says.
      const handled = await githubRunPublishedReviewCheck(db, { companyId: input.companyId, endpointId: input.endpointId,
        issueId: input.issueId, runId: run.id, deliveryId: link.deliveryId });
      receipt = await acknowledge(link.deliveryId, handled ? GITHUB_HANDLED_CHECK_STATUS_TEXT : notice ?? input.body, assertRun);
    }
    if (!receipt) throw forbidden("GitHub failure has no request binding");
    return receipt;
  }
  async function hasWorkingResponseForRun(input: { companyId: string; endpointId: string; issueId: string; runId: string }) {
    const { links } = await requestsForRun(input);
    const ids = links.map(link => link.deliveryId).filter((id): id is string => !!id);
    if (!ids.length) return false;
    const responses = await db.select({ result: chatActions.result }).from(chatActions).where(and(
      eq(chatActions.companyId, input.companyId), eq(chatActions.endpointId, input.endpointId),
      inArray(chatActions.deliveryId, ids), eq(chatActions.kind, "github_response_comment")));
    return responses.some(response => response.result?.final !== true);
  }
  async function processPending(limit = 10) {
    const rows = await db.select().from(chatActions).where(and(eq(chatActions.kind, "github_response_comment"),
      or(eq(chatActions.status, "received"), and(eq(chatActions.status, "failed"), sql`${chatActions.result}->>'retryable' = 'true'`,
        sql`(${chatActions.result}->>'retryAt')::timestamptz <= now()`)))).orderBy(asc(chatActions.createdAt)).limit(limit);
    for (const row of rows) if (row.deliveryId) await tryAcknowledge(row.deliveryId);
    return rows.length + await processTerminalResponses(limit);
  }
  async function processTerminalResponses(limit = 10) {
    // Recovery can stop execution before a milestone publication is staged.
    // Revisit acknowledged requests with terminal execution, even after a
    // restart; successful acknowledgement is not successful task completion.
    const stopped = await db.select({ deliveryId: chatActions.deliveryId }).from(chatActions)
      .innerJoin(chatConversations, and(eq(chatConversations.id, chatActions.conversationId), eq(chatConversations.companyId, chatActions.companyId)))
      .innerJoin(chatEndpoints, and(eq(chatEndpoints.id, chatActions.endpointId), eq(chatEndpoints.companyId, chatActions.companyId)))
      .innerJoin(issues, and(eq(issues.id, chatConversations.issueId), eq(issues.companyId, chatActions.companyId)))
      .where(and(eq(chatActions.kind, "github_response_comment"), eq(chatActions.status, "processed"),
        sql`exists (select 1 from ${heartbeatRuns} r where r.company_id = ${chatActions.companyId}
          and (coalesce(${chatActions.result}->>'final', 'false') <> 'true' or (
            -- A status notice settled the request before this run of it started,
            -- and no failed revisit asked to wait.
            coalesce(${chatActions.result}->>'statusNotice', 'true') <> 'false'
            and coalesce((${chatActions.result}->>'revisitAfter')::timestamptz, '-infinity'::timestamptz) <= now()
            and r.created_at > (${chatActions.result}->>'versionAt')::timestamptz
            -- The parked run version is saved at millisecond precision.
            and date_trunc('milliseconds', r.created_at) > coalesce((${chatActions.result}->>'revisitParkedAt')::timestamptz, '-infinity'::timestamptz)
            and ${runRevisitsRequest(sql`r`, { companyId: sql`${chatActions.companyId}`, endpointId: sql`${chatActions.endpointId}`, deliveryId: sql`${chatActions.deliveryId}`, issueId: sql`${chatConversations.issueId}` })}))
          and r.agent_id = ${chatEndpoints.assignedAgentId}
          and coalesce(r.native_issue_id::text, r.context_snapshot->>'issueId') = ${chatConversations.issueId}::text
          and ${finishedRunStatusSql(sql`r.status`)}
          and not exists (select 1 from ${heartbeatRuns} newer where newer.company_id = r.company_id
            and newer.agent_id = r.agent_id
            and coalesce(newer.native_issue_id::text, newer.context_snapshot->>'issueId') = ${chatConversations.issueId}::text
            and (newer.created_at, newer.id) > (r.created_at, r.id))
          and (${issues.status} = 'blocked' or r.active_identity_context_id is not null or exists (select 1 from ${chatMessageLinks} l
            join ${heartbeatRuns} q on q.company_id = r.company_id and q.agent_id = r.agent_id
              and ${runBoundToIssue(sql`q`, sql`${chatConversations.issueId}`)}
              and ${finishedRunStatusSql(sql`q.status`)}
            where l.company_id = ${chatActions.companyId} and l.endpoint_id = ${chatActions.endpointId}
              and l.delivery_id = ${chatActions.deliveryId} and l.direction = 'inbound'
              -- The run that woke for this request; a newer run may follow it.
              and ${runWokeForComment(sql`q`, sql`l.comment_id`)})))`,
      )).orderBy(asc(chatActions.updatedAt)).limit(limit);
    for (const row of stopped) if (row.deliveryId) await tryAcknowledge(row.deliveryId);
    return stopped.length;
  }
  async function tryAcknowledge(deliveryId: string, canContinue = () => true) {
    try { return await acknowledge(deliveryId, undefined, undefined, canContinue); }
    catch (error) {
      if (error === stoppedAcknowledgement || !canContinue()) return;
      const [row] = await db.select().from(chatActions).where(and(eq(chatActions.kind, "github_response_comment"), eq(chatActions.deliveryId, deliveryId)));
      if (!row) return;
      const denied = error instanceof Error && "status" in error && error.status === 403;
      if (row.result?.final === true) {
        // A revisit of a status-settled request that could not write settles
        // here, so it never loops: a deleted comment or a refusal ends the
        // revisit; other failures retry with backoff, at most 3 times.
        if (!mayHoldStatusNotice(row.result)) return;
        const gone = Boolean(row.result.id) && responseCommentDeleted(error);
        const revisitAttempts = Number(row.result.revisitAttempts ?? 0) + 1;
        const stop = gone || denied || revisitAttempts >= GITHUB_STATUS_REVISIT_MAX_ATTEMPTS;
        await db.transaction(async tx => {
          await notifyChatResponseAvailability(tx, { companyId: row.companyId, deliveryId });
          await tx.update(chatActions).set({ status: gone || denied ? "cancelled" : row.status, result: {
            ...row.result, revisitAttempts,
            ...(stop
              ? { statusNotice: false, code: gone ? "response_deleted" : denied ? "authorization_changed" : "revisit_unconfirmed" }
              : { revisitAfter: new Date(Date.now() + 60_000 * 2 ** revisitAttempts).toISOString() }),
          }, updatedAt: new Date() }).where(and(eq(chatActions.id, row.id), eq(chatActions.status, row.status),
            sql`${chatActions.result}->>'final' = 'true'`));
        });
        return;
      }
      const attempts = Number(row.result?.attempts ?? 0) + 1;
      const details = error instanceof HttpError ? error.details as { code?: string; retryable?: boolean } | undefined : undefined;
      if (row.result?.id && responseCommentDeleted(error)) {
        // Someone deleted the posted comment. Settle the request without
        // recreating it, as finishRun does for coalesced requests.
        await db.transaction(async tx => {
          await notifyChatResponseAvailability(tx, { companyId: row.companyId, deliveryId });
          await tx.update(chatActions).set({ status: "cancelled", result: { ...row.result, final: true, code: "response_deleted" },
            updatedAt: new Date() }).where(and(eq(chatActions.id, row.id), sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`));
        });
        return;
      }
      await db.transaction(async tx => {
        await notifyChatResponseAvailability(tx, { companyId: row.companyId, deliveryId });
        await tx.update(chatActions).set({ status: denied ? "cancelled" : "failed", result: {
          // Temporary failures (network, rate limit, 5xx) keep retrying with
          // backoff up to 5 minutes, then hourly. An error GitHub calls
          // permanent stops after 8 attempts, since retrying cannot fix it.
          ...row.result, attempts, retryable: !denied && (details?.retryable !== false || attempts < 8),
          retryAt: new Date(Date.now() + (attempts < 8 ? Math.min(300000, 1000 * 2 ** attempts) : 3_600_000)).toISOString(),
          code: denied ? "authorization_changed" : "acknowledgement_unconfirmed",
        }, updatedAt: new Date() }).where(and(eq(chatActions.id, row.id), sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'`));
      });
    }
  }
  return { tryAcknowledge, processPending, processTerminalResponses, failRun, finishRun, hasWorkingResponseForRun,
    registerTerminalResponseWork: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) =>
      registerGitHubTerminalResponseWork(db, coordinator, tryAcknowledge, canRun),
    registerAcknowledgementWork: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) =>
      registerGitHubAcknowledgementWork(db, coordinator, tryAcknowledge, canRun),
  };
}
