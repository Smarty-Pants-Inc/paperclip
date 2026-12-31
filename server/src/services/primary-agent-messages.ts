import { createHash } from "node:crypto";
import { and, eq, like, sql } from "drizzle-orm";
import { agents, companies, issueComments, issues, type Db } from "@paperclipai/db";
import { conflict, forbidden, notFound, tooManyRequests, unprocessable } from "../errors.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { authorizationService, type AuthorizationActor } from "./authorization.js";
import { crossIssueInfluenceLimitError, observeCrossIssueInfluence } from "./cross-issue-influence-limit.js";
import { issueService } from "./issues.js";
import { PRIMARY_AGENT_MESSAGE_REQUEST_PREFIX } from "./primary-agent-message-key.js";
import { primaryAgentOf } from "./primary-agent.js";
import { resolveActorSourceTrustForIssue } from "./source-trust.js";
import { resolveTaskWatchdogMutationScope } from "./task-watchdog-scope.js";

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

export interface PrimaryAgentMessageReceipt {
  commentId: string;
  replayed: boolean;
  /** Server-only, and only for a new message (a replay wakes nothing): the caller's receipt names neither. */
  delivery: { agentId: string; conversationId: string; projectId: string | null } | null;
}

/**
 * A primary agent writes to another person's primary agent, addressed by the person. The message goes into that
 * person's chat with their primary agent, as a message from another agent, and the chat is opened when it does not
 * exist yet. The person's primary agent is resolved here, not from the list of who is whose primary agent, so a
 * person's choice to leave their agent off that list does not stop delivery.
 *
 * The caller checks that the sender is a primary agent. The checks of a message in another agent's chat still apply:
 * the sender's own running run, a source task that is not private, the interaction switches (all in addComment), the
 * comment permission and the shared cross-issue run cap. The wake is the caller's, after the commit.
 */
export async function sendPrimaryAgentMessage(
  db: Db,
  actor: AuthorizationActor,
  input: { companyId: string; userId: string; body: string; idempotencyKey: string; note?: boolean },
): Promise<PrimaryAgentMessageReceipt> {
  const { companyId, userId, body } = input;
  const senderId = actor.type === "agent" ? actor.agentId : undefined;
  const runId = actor.runId;
  if (actor.type !== "agent" || !senderId || !runId) throw forbidden("Send this message from your own task run.");
  const targetId = await primaryAgentOf(db, companyId, userId);
  if (!targetId) throw notFound("This person has no primary agent in this company.");
  if (targetId === senderId) throw unprocessable("This person's primary agent is you.");
  // A message wakes the agent: the rule the board's own chat opening applies (routes/issues.ts, POST chats).
  const wakeDenial = await authorizationService(db).decidePrimaryAgentControl({ actor, action: "agent:wake", companyId, agentId: targetId });
  if (wakeDenial) throw forbidden(wakeDenial.explanation);
  if ((await resolveTaskWatchdogMutationScope(db, actor)).kind !== "none") {
    throw forbidden("A task watchdog run cannot message another person's primary agent.");
  }

  const publications: ActivityPublication[] = [];
  // The key names one message to this person, whichever agent and chat are theirs when it is sent: a retry after
  // their primary agent changed is still the first message. The same key with other text is refused, not sent.
  const keyPrefix = `${PRIMARY_AGENT_MESSAGE_REQUEST_PREFIX}${sha256(`${userId}\n${input.idempotencyKey}`)}:`;
  const requestId = `${keyPrefix}${sha256(body)}`;
  const receipt = await db.transaction(async (transaction) => {
    const tx = transaction as unknown as Db;
    // The lock order of sendAgentChatMessage, which also opens a chat: the company row, the company privacy tree,
    // then the chat's row. A refused message rolls back a chat it opened.
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${companyId}`}, 0))`);
    // One send per sender, person and key at a time, across every chat of that person.
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${companyId}:${senderId}:${keyPrefix}`}, 0))`);
    const [prior] = await tx.select({ id: issueComments.id, clientRequestId: issueComments.clientRequestId })
      .from(issueComments)
      .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId)))
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.authorAgentId, senderId),
        eq(issues.conversationUserId, userId), like(issueComments.clientRequestId, `${keyPrefix}%`)))
      .limit(1);
    if (prior) {
      if (prior.clientRequestId !== requestId) throw conflict("This idempotencyKey was already used for a different message.");
      return { commentId: prior.id, replayed: true, delivery: null };
    }
    const svc = issueService(tx);
    let chat = await svc.getConversation(companyId, targetId, userId);
    if (!chat) {
      const [target] = await tx.select({ name: agents.name }).from(agents)
        .where(and(eq(agents.id, targetId), eq(agents.companyId, companyId)));
      if (!target) throw notFound("This person has no primary agent in this company.");
      // The chat belongs to the person and their primary agent; the sender only opened it.
      const opened = await svc.create(companyId, {
        title: `Chat with ${target.name}`, generateConversationTitle: true, assigneeAgentId: targetId,
        conversationAgentId: targetId, conversationUserId: userId, conversationState: "waiting", status: "in_review",
        createdByAgentId: senderId, responsibleUserId: userId, trustExplicitResponsibleUserId: true,
      });
      const activity = await persistActivity(tx, { companyId, actorType: "agent", actorId: senderId, agentId: senderId, runId,
        action: "issue.conversation_opened", entityType: "issue", entityId: opened.id, details: { agentId: targetId, conversationUserId: userId } });
      publications.push(activity.publication);
      chat = opened;
    }
    const chatId = chat.id;
    const [locked] = await tx.select().from(issues).where(and(eq(issues.id, chatId), eq(issues.companyId, companyId))).for("update");
    if (!locked || locked.conversationAgentId !== targetId || locked.conversationUserId !== userId) {
      throw conflict("This person's primary agent changed. Send the message again.");
    }
    const decision = await authorizationService(tx).decide({ actor, action: "issue:comment", resource: {
      type: "issue", companyId, issueId: chatId, projectId: locked.projectId, parentIssueId: locked.parentId,
      assigneeAgentId: locked.assigneeAgentId, assigneeUserId: locked.assigneeUserId, status: locked.status,
    } });
    if (!decision.allowed) throw forbidden(decision.explanation);
    const influence = await observeCrossIssueInfluence(tx, { companyId, runId, agentId: senderId,
      responsibleUserId: actor.onBehalfOfUserId ?? null, targetIssueId: chatId, kind: "comment" });
    if (influence && !influence.allowed) {
      // The denial names no task: the chat's identifier stays with its person.
      const denial = crossIssueInfluenceLimitError(influence, {});
      throw tooManyRequests(denial.error, denial.details);
    }
    const sourceTrust = await resolveActorSourceTrustForIssue({ db: tx, issue: locked,
      actor: { actorType: "agent", actorId: senderId, agentId: senderId, runId } });
    const comment = await issueService(tx).addComment(chatId, body,
      { agentId: senderId, runId, onBehalfOfUserId: actor.onBehalfOfUserId ?? null },
      { clientRequestId: requestId, sourceTrust, message: { note: input.note } }, tx);
    // addComment keys its same-run dedupe on this request id (primary-agent-message-key.ts): anything else is
    // another message, and it must not be woken or answered as this one.
    if (comment.clientRequestId !== requestId) throw conflict("This message could not be saved as its own message. Send it again.");
    const activity = await persistActivity(tx, { companyId, actorType: "agent", actorId: senderId, agentId: senderId, runId,
      action: "issue.comment_added", entityType: "issue", entityId: chatId,
      details: { commentId: comment.id, identifier: locked.identifier, conversationUserId: userId, conversationAgentId: targetId } });
    publications.push(activity.publication);
    return { commentId: comment.id, replayed: false, delivery: { agentId: targetId, conversationId: chatId, projectId: locked.projectId ?? null } };
  });
  for (const publication of publications) publishActivity(publication);
  return receipt;
}
