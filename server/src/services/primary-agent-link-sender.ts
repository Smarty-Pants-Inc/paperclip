import { and, asc, eq, gte, inArray, isNull, lte, ne, notInArray, or, sql } from "drizzle-orm";
import {
  agentApiKeys,
  agentSessionGoalActions,
  agentTaskSessions,
  agentWakeupRequests,
  agents,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunResults,
  primaryAgentLinks,
  runIdentityContexts,
  type Db,
} from "@paperclipai/db";
import {
  PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES as ACT_CODES,
  PRIMARY_AGENT_LINK_ORIGIN_KIND,
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  agentApiKeyScopeSchema,
  isUuidLike,
  type AgentApiKeyScope,
  type PrimaryAgentLinkForAgent,
} from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { agentRunWritesRevoked } from "../agent-run-cancellation.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { canActorReadIssuePrivacy, currentPrimaryAgentLinkSender, primaryAgentOwners, type AuthorizationActor } from "./authorization.js";
import { credentialIsSignedInPerson } from "./message-credential.js";
import { readNativeReviewAssignmentContext } from "./native-runtime/native-review-participant.js";
import { nativeRunKeyScope } from "./native-runtime/native-skill-test-scope.js";
import type { PrimaryAgentLinkRow } from "./primary-agent-link-trust.js";
import { evaluatePrimaryAgentLink, type PrimaryAgentLinkEvaluation } from "./primary-agent-links.js";
import { isPersonalDashboardConversation } from "./responsibility-privacy.js";
import { resolveActorSourceTrustForIssue } from "./source-trust.js";

/**
 * The sending side's checks for every call a primary agent makes over one of its person's links, in one module that
 * messages and acts share. The run, person, credential, source and list checks are moved here as the messaging layer
 * has them, so that layer takes them by import: a standard credential (`standardScope`); a live, task-bound run
 * (`liveRun`); the run's one responsible person, for whom this agent is now the primary agent (`bindPerson`); where a
 * message may come from (`primaryAgentLinkSourceAllowed`); the refusal for a half that cannot be used
 * (`blockedRefusal`); and the agent's own list of its person's links (`listPrimaryAgentLinksForAgent`).
 * `checkPrimaryAgentLinkSender` runs them in order with the checks repeated after the half's lock, the finished-run
 * check and the source-trust check. Acts add where they may start (`primaryAgentLinkActOrigin`).
 */

/** The calling agent as the request authenticated it. */
export type PrimaryAgentLinkSenderActor = {
  companyId: string;
  agentId: string;
  runId: string;
  agentApiKeyId?: string | null;
  keyScope?: AgentApiKeyScope | null;
  onBehalfOfUserId?: string | null;
  authorizingUserId?: string | null;
  source?: AuthorizationActor["source"];
};
/** The messaging layer's name for the same actor. */
export type PrimaryAgentLinkMessageActor = PrimaryAgentLinkSenderActor;

/** A refusal of an agent's own link route, answered as `{ error, code }`. */
export class PrimaryAgentLinkSenderRefusal extends HttpError {
  constructor(status: number, readonly code: string, message: string) {
    super(status, message, { code });
  }
}

export const refusePrimaryAgentLinkSender = (status: number, code: string, message: string) =>
  new PrimaryAgentLinkSenderRefusal(status, code, message);
const refuse = refusePrimaryAgentLinkSender;

function runTask(run: typeof heartbeatRuns.$inferSelect) {
  return run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId ?? run.contextSnapshot?.taskId;
}

export function standardScope(actor: PrimaryAgentLinkSenderActor) {
  const scope = agentApiKeyScopeSchema.safeParse(actor.keyScope ?? { kind: "standard" });
  if (!scope.success || scope.data.kind !== "standard") {
    throw refuse(403, CODES.scopedCredential, "Only a standard agent credential can use primary agent links.");
  }
  return scope.data;
}

export type RunContext = {
  run: typeof heartbeatRuns.$inferSelect;
  agent: typeof agents.$inferSelect;
  source: typeof issues.$inferSelect;
  responsibleUserId: string;
};

/** The live, task-bound run this call comes from, checked as a chat send checks it (a conversation source is allowed). */
export async function liveRun(tx: Db, actor: PrimaryAgentLinkSenderActor, lock: boolean): Promise<RunContext> {
  if (![actor.companyId, actor.agentId, actor.runId].every(isUuidLike)) {
    throw refuse(403, CODES.runNotTaskBound, "An authenticated task run is required.");
  }
  const runWhere = and(eq(heartbeatRuns.id, actor.runId), eq(heartbeatRuns.companyId, actor.companyId), eq(heartbeatRuns.agentId, actor.agentId));
  const query = tx.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(runWhere);
  const [context] = lock ? await query.for("no key update") : await query;
  const sourceId = context && runTask(context.run);
  if (!context || typeof sourceId !== "string" || !isUuidLike(sourceId)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent link messages require a task-bound run.");
  }
  const sourceQuery = tx.select().from(issues).where(and(eq(issues.id, sourceId), eq(issues.companyId, actor.companyId)));
  const [source] = lock ? await sourceQuery.for("update") : await sourceQuery;
  if (!source || context.run.status !== "running" || agentRunWritesRevoked(context.run)
    || source.assigneeAgentId !== actor.agentId || source.executionRunId !== actor.runId
    || (source.checkoutRunId && source.checkoutRunId !== actor.runId)
    || ["paused", "terminated", "pending_approval", "error"].includes(context.agent.status)) {
    throw refuse(403, CODES.runNotTaskBound, "This run no longer owns its task.");
  }
  if (nativeRunKeyScope({ contextSnapshot: context.run.contextSnapshot, issueId: source.id, workMode: source.workMode }).kind === "skill_test"
    || source.workMode !== "standard" || ["done", "cancelled"].includes(source.status)
    || readNativeReviewAssignmentContext(context.run.contextSnapshot)) {
    throw refuse(403, CODES.runNotTaskBound, "Primary agent link messages require an ordinary task in standard execution mode.");
  }
  const responsibleUserId = context.run.responsibleUserId?.trim() || null;
  if (!responsibleUserId) throw refuse(403, CODES.notAPrimaryAgent, "This run works for no one; only a person's primary agent can use their links.");
  return { run: context.run, agent: context.agent, source, responsibleUserId };
}

/**
 * The run's one responsible person, for whom this agent is now the primary agent, with the credential matching:
 * standard scope, issued for that person, not narrowed to anyone else, and (for a key) still live.
 */
export async function bindPerson(tx: Db, actor: PrimaryAgentLinkSenderActor, context: RunContext, scope: AgentApiKeyScope, lockKey: boolean) {
  const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
  if (owners.length === 0) throw refuse(403, CODES.notAPrimaryAgent, "Only a person's primary agent can use their links.");
  const person = context.responsibleUserId;
  if (!owners.some((owner) => owner.userId === person)
    || (actor.onBehalfOfUserId && actor.onBehalfOfUserId !== person)
    || (actor.authorizingUserId && actor.authorizingUserId !== person)) {
    throw refuse(403, CODES.responsiblePersonMismatch, "This run works for someone this agent is not the primary agent of.");
  }
  if (actor.agentApiKeyId) {
    const query = tx.select().from(agentApiKeys).where(and(eq(agentApiKeys.id, actor.agentApiKeyId),
      eq(agentApiKeys.companyId, actor.companyId), eq(agentApiKeys.agentId, actor.agentId), isNull(agentApiKeys.revokedAt)));
    const [key] = lockKey ? await query.for("share") : await query;
    const keyScope = key && agentApiKeyScopeSchema.safeParse(key.scopeConfig ?? { kind: "standard" });
    if (!key || !keyScope?.success || JSON.stringify(keyScope.data) !== JSON.stringify(scope)) {
      throw refuse(403, CODES.scopedCredential, "The agent key was revoked or its authority changed.");
    }
    if ((key.responsibleUserId?.trim() || null) !== person) {
      throw refuse(403, CODES.responsiblePersonMismatch, "The agent key works for another person than this run.");
    }
  }
  return person;
}

export function authorizationActor(actor: PrimaryAgentLinkSenderActor, scope: AgentApiKeyScope): AuthorizationActor {
  return { type: "agent", companyId: actor.companyId, agentId: actor.agentId, runId: actor.runId, keyId: actor.agentApiKeyId,
    keyScope: scope, source: actor.source ?? "agent_jwt", onBehalfOfUserId: actor.onBehalfOfUserId ?? undefined,
    authorizingUserId: actor.authorizingUserId ?? undefined } as AuthorizationActor;
}

/**
 * Where a message may come from: (a) a public task, (b) the person's own chat with this primary agent, (c) this
 * link's own thread. Personal kinds, other chats and other link threads are classified first and refused.
 */
export async function primaryAgentLinkSourceAllowed(tx: Db, input: {
  source: typeof issues.$inferSelect; link: PrimaryAgentLinkRow; agentId: string;
}): Promise<boolean> {
  const { source, link, agentId } = input;
  if (source.originKind === PRIMARY_AGENT_LINK_ORIGIN_KIND) return link.threadIssueId === source.id;
  if (source.conversationAgentId) return source.conversationAgentId === agentId && source.conversationUserId === link.userId;
  if (isPersonalDashboardConversation(source.originKind)) return false;
  return canActorReadIssuePrivacy(tx, { type: "none" }, source);
}

export function blockedRefusal(evaluation: PrimaryAgentLinkEvaluation) {
  const blocks = evaluation.blocks;
  if (blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block))) {
    return refuse(409, CODES.linkStopped, "This link is stopped.");
  }
  if (blocks.length === 1 && blocks[0] === "needs_reissue") return refuse(409, CODES.needsReissue, "This link needs an instance admin to re-issue it.");
  return refuse(409, CODES.linkPaused, "This link is paused.");
}

/** The calling primary agent's own links, for the run's one responsible person. */
export async function listPrimaryAgentLinksForAgent(db: Db, actor: PrimaryAgentLinkSenderActor): Promise<PrimaryAgentLinkForAgent[]> {
  const scope = standardScope(actor);
  const context = await liveRun(db, actor, false);
  const person = await bindPerson(db, actor, context, scope, false);
  const rows = await db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
    eq(primaryAgentLinks.companyId, actor.companyId), eq(primaryAgentLinks.userId, person),
  )).orderBy(asc(primaryAgentLinks.madeAt), asc(primaryAgentLinks.id));
  const links: PrimaryAgentLinkForAgent[] = [];
  for (const { id } of rows) {
    const evaluation = await evaluatePrimaryAgentLink(db, actor.companyId, id, { record: false });
    if (!evaluation || evaluation.link.primaryAgentId !== actor.agentId) continue;
    const { link, blocks } = evaluation;
    const stopped = blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block));
    const state: PrimaryAgentLinkForAgent["state"] = stopped ? "stopped"
      : blocks.some((block) => block !== "needs_reissue") ? "paused"
        : blocks.includes("needs_reissue") ? "needs_reissue"
          : link.peerRefusal ? (link.peerRefusal === "stopped" ? "stopped" : "paused")
            : evaluation.pairConfirmed ? "open" : "waiting_for_peer";
    links.push({ linkId: link.id, peerCompanyLabel: link.peerCompanyLabel, state, threadIssueId: link.threadIssueId });
  }
  return links;
}

export type PrimaryAgentLinkSenderCheck = {
  context: RunContext;
  person: string;
  evaluation: PrimaryAgentLinkEvaluation;
  scope: AgentApiKeyScope;
};

/**
 * Every sending check, inside the caller's transaction, with the half's row lock held at the end: the run, the person
 * and the credential; the link is this person's (else `not_link_person` or `responsible_person_mismatch`); then, after
 * the lock, the run, the person, the credential and the current sender again; a run that has not finished; and a
 * source that is not low trust. `afterLock` runs between the lock and the rest (an act's origin, checked again). The
 * half's own state (usable, confirmed) is left to the caller, which decides whether a repeat may still be answered.
 */
export async function checkPrimaryAgentLinkSender(
  tx: Db, actor: PrimaryAgentLinkSenderActor, linkId: string, scope: AgentApiKeyScope,
  hooks: { beforeLock?: (context: RunContext, person: string) => Promise<unknown>; afterLock?: (context: RunContext, person: string) => Promise<unknown> } = {},
): Promise<PrimaryAgentLinkSenderCheck> {
  const initial = await liveRun(tx, actor, false);
  const initialPerson = await bindPerson(tx, actor, initial, scope, false);
  const [linkRow] = await tx.select().from(primaryAgentLinks).where(and(eq(primaryAgentLinks.id, linkId), eq(primaryAgentLinks.companyId, actor.companyId)));
  if (!linkRow) throw refuse(404, "not_found", "Link not found.");
  if (linkRow.userId !== initial.responsibleUserId) {
    const owners = await primaryAgentOwners(tx, actor.companyId, actor.agentId);
    if (!owners.some((owner) => owner.userId === linkRow.userId)) throw refuse(403, CODES.notLinkPerson, "This link belongs to a person this agent is not the primary agent of.");
    throw refuse(403, CODES.responsiblePersonMismatch, "This run works for another person than the link's.");
  }
  if (hooks.beforeLock) await hooks.beforeLock(initial, initialPerson);
  const evaluation = await evaluatePrimaryAgentLink(tx, actor.companyId, linkId, { lock: true });
  if (!evaluation) throw refuse(404, "not_found", "Link not found.");
  // After the lock: the run, the person, the credential and the sender, again.
  const context = await liveRun(tx, actor, true);
  const person = await bindPerson(tx, actor, context, scope, true);
  if (person !== evaluation.link.userId
    || !await currentPrimaryAgentLinkSender(tx, authorizationActor(actor, scope), actor.companyId, evaluation.link)) {
    throw refuse(403, CODES.notLinkPerson, "This agent is not the current primary agent of the link's person.");
  }
  if (hooks.afterLock) await hooks.afterLock(context, person);
  const [finished] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, actor.companyId), eq(nativeRunResults.runId, actor.runId), eq(nativeRunResults.schemaStatus, "accepted"),
  )).limit(1);
  if (finished) throw refuse(403, CODES.runNotTaskBound, "Use the link before finishing the run.");
  const sourceTrust = await resolveActorSourceTrustForIssue({ db: tx, issue: context.source,
    actor: { actorType: "agent", actorId: actor.agentId, agentId: actor.agentId, runId: actor.runId } });
  if (sourceTrust) throw refuse(403, CODES.sourcePrivate, "Output of a low-trust run cannot be sent to another company.");
  return { context, person, evaluation, scope };
}

// ---- Where an act may start: the origin predicate ----

const CONVERSATION_COMMENT_KEY = "conversation-comment:";
/** Requests of the provider that take only a decision. */
const APPROVAL_REQUESTS: ReadonlySet<string> = new Set(["command_approval", "file_approval", "permission_approval"]);

type WakeReceipt = typeof agentWakeupRequests.$inferSelect;
type Comment = typeof issueComments.$inferSelect;

/**
 * Test 3: one request is the chat's delivery of one comment, asked for by the person, for this chat. Returns the comment id.
 * Every other field here can come from a caller of the agent's wake routes, who may name an old message. The saved context is
 * the server's own, and only the delivery of a comment has this source; a wake by hand carries its own mark.
 */
function personChatRequest(request: WakeReceipt, chatId: string, person: string): string | null {
  const commentId = typeof request.payload?.commentId === "string" ? request.payload.commentId : null;
  if (!commentId || !isUuidLike(commentId)) return null;
  if (request.source !== "on_demand" || request.reason !== "issue_commented") return null;
  if (request.requestedByActorType !== "user" || request.requestedByActorId !== person) return null;
  const context = request.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | null | undefined;
  if (context?.source !== "issue.comment" || request.payload?.manualUserWake === true) return null;
  if (request.payload?.issueId !== chatId || request.idempotencyKey !== `${CONVERSATION_COMMENT_KEY}${commentId}`) return null;
  return commentId;
}

/**
 * Test 4: the comment is the person's own, written by the person in this chat, by the server's own definition of a direct
 * human message, and sent while signed in. An assistant connection, a board key and a support login write as the person
 * too; only the mark the server saved with the message tells them apart, and a message with no mark is refused.
 */
function personWrote(comment: Comment | undefined, chatId: string, companyId: string, person: string) {
  if (!comment) return false;
  const metadata = comment.metadata as Record<string, unknown> | null;
  return comment.companyId === companyId && comment.issueId === chatId && comment.authorUserId === person
    && !comment.authorAgentId && !comment.derivedAuthorAgentId && !comment.createdByRunId
    && (comment.authorType === "user" || !comment.authorType) && credentialIsSignedInPerson(comment.senderCredential)
    && !(metadata && typeof metadata === "object" && "sourceChannel" in metadata && metadata.sourceChannel);
}

/**
 * Where an act may start: only when the server's own records show that this run's initiating delivery was a message
 * the person wrote in the person's own chat with this primary agent, in this company.
 * 1. The run's task is the person's chat with this agent (`origin_not_person` otherwise).
 * 2. The run has a recorded start (`origin_unproven` otherwise).
 * 3. The initiating request is the chat's delivery of one comment, asked for by the person, for this chat.
 * 4. That comment is the person's own direct message in the chat, sent signed in (3 or 4 failing: `origin_not_person`).
 * 5. Every other request joined to the run passes 3 and 4 too, and 6. every comment the run's context names is one
 *    of those (`origin_mixed` otherwise). A steer the person sent into the run counts as theirs.
 * 7. Everything steered into the live turn is a message that passes 4 too (`origin_mixed` otherwise).
 * 8. Nothing else could bring words into the turn: no question was asked in it, and the chat's session has no goal but one
 *    that was complete before the run, by a record from before the run (`origin_mixed` otherwise, the person's own answer or goal too). Neither a question's
 *    answer nor a goal says who sent the words.
 * A missing row or a form the check does not know refuses (`origin_unproven`). The predicate proves that the person's
 * message started the run; it does not prove that they asked for the particular call.
 */
export async function primaryAgentLinkActOrigin(tx: Db, input: { context: RunContext; agentId: string; person: string }) {
  const { run, source } = input.context;
  const notPerson = () => refuse(403, ACT_CODES.originNotPerson, "This run was not started by a message that the person sent signed in and the chat delivered in this turn; ask them again in their chat with you.");
  const waitedBehind = () => refuse(403, ACT_CODES.originNotPerson, "This turn started only after it had waited behind another one, so it can't act on the other server. Finish it, and ask the person to write again in their chat.");
  const mixed = () => refuse(403, ACT_CODES.originMixed, "This run also holds input the person did not write signed in; ask them again in their chat.");
  const steeredByOther = () => refuse(403, ACT_CODES.originMixed, "A message that the person did not send signed in arrived while this turn was running, so this turn can't act on the other server. Finish the turn, and ask the person to write again after it.");
  const askedInTurn = () => refuse(403, ACT_CODES.originMixed, "A question was asked in this turn, so this turn can't act on the other server. Finish the turn, and ask the person in the chat, not with a question tool or a card; their next message counts.");
  const goalInTurn = () => refuse(403, ACT_CODES.originMixed, "This chat's session has a goal that isn't complete, or a goal was changed while this turn was running, so this turn can't act on the other server. Finish the turn, and ask the person to clear the goal if there is one and to write again in the chat; that message counts.");
  const sessionReset = () => refuse(403, ACT_CODES.originMixed, "This chat's session was reset since its last turn, so the server can't tell whether a goal steers this turn, and it can't act on the other server. Finish the turn, and ask the person to write again in the chat; that message counts.");
  const unproven = () => refuse(403, ACT_CODES.originUnproven, "This run's start is not recorded; ask the person again in their chat.");
  if (source.companyId !== run.companyId || source.conversationAgentId !== input.agentId || source.conversationUserId !== input.person) throw notPerson();
  if (!run.wakeupRequestId) throw unproven();
  const requests = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
  )).orderBy(asc(agentWakeupRequests.requestedAt));
  const initiating = requests.find((request) => request.id === run.wakeupRequestId);
  if (!initiating) throw unproven();
  const comments = new Map<string, Comment>();
  const readComment = async (id: string) => {
    if (!comments.has(id)) {
      // Read only in the run's own company: a comment id from another company is not found here.
      const [row] = await tx.select().from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.id, id)));
      if (row) comments.set(id, row);
    }
    return comments.get(id);
  };
  // A wake that waited behind another turn gets this reason when its own turn comes.
  if (initiating.reason === "issue_execution_promoted") throw waitedBehind();
  const initialComment = personChatRequest(initiating, source.id, input.person);
  if (!initialComment || !personWrote(await readComment(initialComment), source.id, run.companyId, input.person)) throw notPerson();
  const verified = new Set<string>([initialComment]);
  for (const request of requests) {
    if (request.id === initiating.id) continue;
    const commentId = personChatRequest(request, source.id, input.person);
    if (!commentId || !personWrote(await readComment(commentId), source.id, run.companyId, input.person)) throw mixed();
    verified.add(commentId);
  }
  const named = [run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.wakeCommentId].flat()
    .filter((value) => value !== undefined && value !== null);
  for (const id of named) {
    if (typeof id !== "string" || !isUuidLike(id)) throw unproven();
    if (!verified.has(id)) throw mixed();
  }
  // A message steered into the live turn is on no request of the run. Its record is the identity the run reserves for it
  // before it is sent; a card's answer reserves one too, and is not a message. An acknowledged steer has one as well.
  const steered = await tx.select({ messageId: runIdentityContexts.messageId }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, run.companyId), eq(runIdentityContexts.runId, run.id),
    eq(runIdentityContexts.cause, "steering"), ne(runIdentityContexts.status, "rejected"),
  ));
  const acknowledged = Object.keys((run.resultJson?.queuedSteeringAcknowledgements ?? {}) as Record<string, unknown>);
  if (acknowledged.some((id) => !steered.some(({ messageId }) => messageId === id))) throw steeredByOther();
  for (const { messageId } of steered) {
    const comment = messageId ? await readComment(messageId) : undefined;
    if (!personWrote(comment, source.id, run.companyId, input.person)) throw steeredByOther();
  }
  // The answer to a question goes into the turn as the provider's own request, from a card or from the run. The run's events
  // have the question before anyone can answer. An approval carries no words; every other kind of request does, a kind this
  // check does not know too.
  const inTurn = await tx.select({
    eventType: heartbeatRunEvents.eventType,
    requestKind: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,request,requestKind}'`,
    hasGoal: sql<boolean>`coalesce(jsonb_typeof(${heartbeatRunEvents.payload} #> '{prpEvent,payload,goal}') = 'object', false)`,
    goalStatus: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,goal,status}'`,
    goalCompletedAt: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,goal,completedAt}'`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["runtime_request.created", "session.goal.snapshot", "session.goal.updated", "session.goal.cleared"])));
  if (inTurn.some((event) => event.eventType === "runtime_request.created" && !APPROVAL_REQUESTS.has(event.requestKind ?? ""))) throw askedInTurn();
  // A goal's words go to the session, and while it is worked on each comment in the chat goes into the turn with no steer
  // record (automatic-goal-comment-steering.ts), another agent's too. So no goal but one that was complete before the run.
  const sessions = await tx.select({ id: agentTaskSessions.id, createdAt: agentTaskSessions.createdAt, goalStatus: agentTaskSessions.goalStatus,
    goalCompletedAt: sql<string | null>`${agentTaskSessions.goalJson} ->> 'completedAt'`,
    hasGoal: sql<boolean>`${agentTaskSessions.goalJson} is not null or ${agentTaskSessions.goalStatus} is not null` }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId), eq(agentTaskSessions.taskKey, source.id)));
  // A provider may give whole seconds, so the run's start is rounded down to its second.
  const startSecond = Math.floor(run.createdAt.getTime() / 1000) * 1000;
  const inThisRun = (completedAt: string | null) => !(Date.parse(completedAt ?? "") < startSecond);
  if (inTurn.some((event) => event.eventType === "session.goal.cleared"
    || (event.eventType === "session.goal.updated" && event.hasGoal && inThisRun(event.goalCompletedAt)))
    || [...inTurn, ...sessions].some((entry) => entry.hasGoal
      && (entry.goalStatus !== "complete" || (entry.goalCompletedAt !== null && inThisRun(entry.goalCompletedAt))))) throw goalInTurn();
  const [goalAction] = sessions.length ? await tx.select({ id: agentSessionGoalActions.id }).from(agentSessionGoalActions).where(and(
    eq(agentSessionGoalActions.companyId, run.companyId), inArray(agentSessionGoalActions.sessionId, sessions.map((session) => session.id)),
    or(notInArray(agentSessionGoalActions.status, ["completed", "failed"]), gte(agentSessionGoalActions.createdAt, run.createdAt)))).limit(1) : [];
  if (goalAction) throw goalInTurn();
  // A change of the agent's model or provider deletes the session's row, with its goal and goal actions, and the run's own
  // snapshot may be of another session. So a chat that had a session before this run needs the row from before it.
  if (!sessions.some((session) => session.createdAt <= run.createdAt)) {
    const generation = sql<unknown>`${heartbeatRuns.contextSnapshot} -> 'conversationSessionGeneration'`;
    const [earlier] = run.sessionIdBefore ? [run] : await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.runtimeMode, "native"),
      or(eq(heartbeatRuns.nativeIssueId, source.id), eq(heartbeatRuns.issueId, source.id)), ne(heartbeatRuns.id, run.id),
      lte(heartbeatRuns.createdAt, run.createdAt),
      sql`${generation} is not distinct from (select this_run.context_snapshot -> 'conversationSessionGeneration' from heartbeat_runs this_run where this_run.id = ${run.id} and this_run.company_id = ${run.companyId})`,
    )).limit(1);
    if (earlier) throw sessionReset();
  }
  return { originCommentId: initialComment };
}
