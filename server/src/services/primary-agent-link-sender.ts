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
  PRIMARY_AGENT_LINK_REFUSAL_CODES as CODES,
  PRIMARY_AGENT_LINK_STORED_BLOCKS,
  agentApiKeyScopeSchema,
  isUuidLike,
  type AgentApiKeyScope,
} from "@paperclipai/shared";
import { HttpError } from "../errors.js";
import { agentRunWritesRevoked } from "../agent-run-cancellation.js";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { currentPrimaryAgentLinkSender, primaryAgentOwners, type AuthorizationActor } from "./authorization.js";
import { credentialIsSignedInPerson, endedByStop } from "./message-credential.js";
import { decidedSince, DELETED_DOCUMENT, DELETED_TASK } from "./person-decided-since.js";
import { readNativeReviewAssignmentContext } from "./native-runtime/native-review-participant.js";
import { nativeRunKeyScope } from "./native-runtime/native-skill-test-scope.js";
import { evaluatePrimaryAgentLink, type PrimaryAgentLinkEvaluation } from "./primary-agent-links.js";
import { resolveActorSourceTrustForIssue } from "./source-trust.js";

/** Act-specific admission. Messages and the link list keep their own thread and task-lock rules. */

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

export function blockedRefusal(evaluation: PrimaryAgentLinkEvaluation) {
  const blocks = evaluation.blocks;
  if (blocks.some((block) => PRIMARY_AGENT_LINK_STORED_BLOCKS.includes(block))) {
    return refuse(409, CODES.linkStopped, "This link is stopped.");
  }
  if (blocks.length === 1 && blocks[0] === "needs_reissue") return refuse(409, CODES.needsReissue, "This link needs an instance admin to re-issue it.");
  return refuse(409, CODES.linkPaused, "This link is paused.");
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
/**
 * The run's own marks of a Stop or a Pause. Each is set at the press or right after it, while the run may go on until its turn is
 * interrupted. The marks that only say that a later run took over the stopped input are not among them.
 */
const STOP_MARKS = ["personStop", "personStopHeld", "pauseTurnStop", "pauseStop", "treeHoldTurnStop"];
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
 * too; only the mark the server saved with the message tells them apart, and a message with no mark is refused. One that the
 * person has deleted is nobody's word any more.
 */
function personWrote(comment: Comment | undefined, chatId: string, companyId: string, person: string) {
  if (!comment || comment.deletedAt) return false;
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
 * 8. Check recorded runtime requests, goal events, saved session goals and goal actions. Non-approval
 *    questions and goals not known to have ended before this run refuse it (`origin_mixed`), even the person's own.
 * 9. The prepared wake records no app note. Neither this nor the other checks establishes who wrote all
 *    the context, such as titles, quoted history or an app's note from a previous turn.
 * 10. Nobody has stopped or paused the turn, by the run's own marks and by its messages' (beforeTurnStops): the press counts,
 *    also when the interrupt fails and the run goes on (`origin_not_person`).
 * A missing row or a form the check does not know refuses (`origin_unproven`). The predicate proves that the person's
 * message started the run; it does not prove that they asked for the particular call.
 */
export async function primaryAgentLinkActOrigin(tx: Db, input: { context: RunContext; agentId: string; person: string }) {
  const { run, source } = input.context;
  const notPerson = () => refuse(403, ACT_CODES.originNotPerson, "This run was not started by a message that the person sent signed in and the chat delivered in this turn; ask them again in their chat with you.");
  const waitedBehind = () => refuse(403, ACT_CODES.originNotPerson, "This turn started only after it had waited behind another one, so it can't act on the other server. Finish it, and ask the person to write again in their chat.");
  const mixed = () => refuse(403, ACT_CODES.originMixed, "This run also holds input the person did not write signed in; ask them again in their chat.");
  const steeredByOther = () => refuse(403, ACT_CODES.originMixed, "A message that the person did not send signed in arrived while this turn was running, so this turn can't act on the other server. Finish the turn, and ask the person to write again after it.");
  const askedInTurn = () => refuse(403, ACT_CODES.originMixed, "A question was asked in this turn, so this turn can't act on the other server. Finish the turn, and ask the person in the chat, not with a question tool or a card; what they write there after this turn has ended counts.");
  const goalInTurn = () => refuse(403, ACT_CODES.originMixed, "This chat's session has a goal that isn't complete, or a goal was changed while this turn was running, so this turn can't act on the other server. Finish the turn, and ask the person to clear the goal if there is one and to write again in the chat after this turn has ended; that message counts.");
  const sessionReset = () => refuse(403, ACT_CODES.originMixed, "This chat's session was reset since its last turn, so the server can't tell whether a goal steers this turn, and it can't act on the other server. Finish the turn, and ask the person to write again in the chat after it has ended; that message counts.");
  const deleted = () => refuse(403, ACT_CODES.originNotPerson, "The person has deleted a message that this turn began with, so this turn can't act on the other server any more. Finish it. If they want the change after all, they have to write again in the chat after this turn has ended; that message counts.");
  const stopped = () => refuse(403, ACT_CODES.originNotPerson, "This turn was stopped or paused, or it holds a message from a turn that was, so it can't act on the other server. Finish it. If the person wants the change after all, they have to write again in the chat after this turn has ended; that message counts.");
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
  if (initialComment && STOP_MARKS.some((mark) => run.resultJson?.[mark])) throw stopped();
  if (initialComment && (await readComment(initialComment))?.deletedAt) throw deleted();
  if (initialComment && endedByStop((await readComment(initialComment))?.senderCredential)) throw stopped();
  if (!initialComment || !personWrote(await readComment(initialComment), source.id, run.companyId, input.person)) throw notPerson();
  const verified = new Set<string>([initialComment]);
  const dropped = new Set<string>();
  for (const request of requests) {
    if (request.id === initiating.id) continue;
    const commentId = personChatRequest(request, source.id, input.person);
    const takenBack = commentId ? (await readComment(commentId))?.deletedAt : null;
    // Taken back while the turn still waited: the turn never had it.
    if (takenBack && run.startedAt && takenBack < run.startedAt) {
      dropped.add(commentId!);
      continue;
    }
    if (takenBack) throw deleted();
    if (commentId && endedByStop((await readComment(commentId))?.senderCredential)) throw stopped();
    if (!commentId || !personWrote(await readComment(commentId), source.id, run.companyId, input.person)) throw mixed();
    verified.add(commentId);
  }
  const named = [run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.wakeCommentId].flat()
    .filter((value) => value !== undefined && value !== null);
  for (const id of named) {
    if (typeof id !== "string" || !isUuidLike(id)) throw unproven();
    if (!verified.has(id) && !dropped.has(id)) throw mixed();
  }
  // A joined wake can remove the preparation record. Check its origin first, then require
  // an explicit null at preparation: the app may have changed or cleared its note since.
  const wake = run.contextSnapshot?.paperclipWake;
  if (!wake || typeof wake !== "object" || !("mcpAppContext" in wake)) throw unproven();
  if (typeof wake.mcpAppContext === "string") {
    throw refuse(403, ACT_CODES.originMixed, "An app window in this chat left a note for this turn. You can act again in a new turn once the app has cleared it.");
  }
  if (wake.mcpAppContext !== null) throw unproven();
  // A message steered into the live turn is on no request of the run. Its record is the identity the run reserves for it
  // before it is sent; a card's answer reserves one too, and is not a message. An acknowledged steer has one as well.
  const steers = await tx.select({ messageId: runIdentityContexts.messageId, status: runIdentityContexts.status }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, run.companyId), eq(runIdentityContexts.runId, run.id), eq(runIdentityContexts.cause, "steering"),
  ));
  const steered = steers.filter(({ status }) => status !== "rejected");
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
    goalProbeFailed: sql<boolean>`(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,error}' = 'codex_goal_probe_failed'
      or ${heartbeatRunEvents.payload} ->> 'error' = 'codex_goal_probe_failed') is true`,
    hasGoal: sql<boolean>`coalesce(jsonb_typeof(${heartbeatRunEvents.payload} #> '{prpEvent,payload,goal}') = 'object', false)`,
    goalStatus: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,goal,status}'`,
    goalCompletedAt: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,goal,completedAt}'`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["runtime_request.created", "session.goal.snapshot", "session.goal.updated", "session.goal.cleared"])));
  if (inTurn.some((event) => event.eventType === "runtime_request.created" && !APPROVAL_REQUESTS.has(event.requestKind ?? ""))) throw askedInTurn();
  // A failed opening probe can leave an empty goal. A later snapshot cannot establish how this turn opened.
  if (inTurn.some((event) => event.eventType === "session.goal.snapshot" && event.goalProbeFailed)) {
    throw refuse(403, ACT_CODES.originMixed, "The server could not check this chat's goal for this turn. Finish the turn and ask the person to write again in the chat.");
  }
  // A goal's words go to the session, and while it is worked on each comment in the chat goes into the turn with no steer
  // record (automatic-goal-comment-steering.ts), another agent's too. So no goal but one that was complete before the run.
  const sessions = await tx.select({ id: agentTaskSessions.id, createdAt: agentTaskSessions.createdAt, goalStatus: agentTaskSessions.goalStatus,
    goalCompletedAt: sql<string | null>`${agentTaskSessions.goalJson} ->> 'completedAt'`,
    hasGoal: sql<boolean>`${agentTaskSessions.goalJson} is not null or ${agentTaskSessions.goalStatus} is not null` }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId), eq(agentTaskSessions.taskKey, source.id)));
  // A provider may give whole seconds, so the run's start is rounded down to its second.
  const startSecond = Math.floor(run.createdAt.getTime() / 1000) * 1000;
  // An empty initial snapshot is normal. An empty update cannot prove what changed.
  if (inTurn.some((event) => event.eventType === "session.goal.cleared"
    || (event.eventType === "session.goal.updated" && !event.hasGoal))
    || [...inTurn, ...sessions].some((entry) => entry.hasGoal
      && !(entry.goalStatus === "complete" && Date.parse(entry.goalCompletedAt ?? "") < startSecond))) throw goalInTurn();
  const [goalAction] = sessions.length ? await tx.select({ id: agentSessionGoalActions.id }).from(agentSessionGoalActions).where(and(
    eq(agentSessionGoalActions.companyId, run.companyId), inArray(agentSessionGoalActions.sessionId, sessions.map((session) => session.id)),
    or(notInArray(agentSessionGoalActions.status, ["completed", "failed"]), gte(agentSessionGoalActions.createdAt, run.createdAt),
      gte(agentSessionGoalActions.updatedAt, run.createdAt)))).limit(1) : [];
  if (goalAction) throw goalInTurn();
  // A change of the agent's model or provider deletes the session's row, with its goal and goal actions, and the run's own
  // snapshot may be of another session. So a chat that had a session before this run needs the row from before it.
  if (!sessions.some((session) => session.createdAt <= run.createdAt)) {
    // A run that names none belongs to the chat's first session, as everywhere else.
    const generation = sql`coalesce(${heartbeatRuns.contextSnapshot} ->> 'conversationSessionGeneration', '0')`;
    const [earlier] = run.sessionIdBefore ? [run] : await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.runtimeMode, "native"),
      or(eq(heartbeatRuns.nativeIssueId, source.id), eq(heartbeatRuns.issueId, source.id)), ne(heartbeatRuns.id, run.id),
      lte(heartbeatRuns.createdAt, run.createdAt),
      sql`${generation} = (select coalesce(this_run.context_snapshot ->> 'conversationSessionGeneration', '0') from heartbeat_runs this_run where this_run.id = ${run.id} and this_run.company_id = ${run.companyId})`,
    )).limit(1);
    if (earlier) throw sessionReset();
  }
  // The agent has a steered message only once its record says accepted. One that is still on its way, or was refused and
  // waits, is not part of this turn, even when its own request is joined to the run.
  const read = steers.flatMap(({ messageId, status }) => messageId && status === "accepted" ? [messageId] : []);
  const unread = steers.flatMap(({ messageId }) => messageId && !read.includes(messageId) ? [messageId] : []);
  return { originCommentId: initialComment, began: [...verified].filter((id) => id === initialComment || !unread.includes(id)), read };
}

/**
 * The person's newest word comes first: no act leaves while their chat holds a message of theirs that is as new as the
 * newest one this turn began with, or newer. Every message under their name counts, whoever's sign-in sent it, since it
 * may be a "Stop" from elsewhere and only refuses more. Another agent's or the server's message does not, nor one that
 * was deleted, nor the person's own message that the agent has read as a steer in this turn. Asked only where an act would
 * really be sent: what became of an earlier one is always answered.
 */
export async function assertPersonHasNotWrittenSince(
  tx: Db, chat: { companyId: string; id: string }, person: string, turn: { began: string[]; read: string[] },
) {
  const inChat = and(eq(issueComments.companyId, chat.companyId), eq(issueComments.issueId, chat.id));
  const newest = tx.select({ at: sql`max(${issueComments.createdAt})` }).from(issueComments)
    .where(and(inChat, inArray(issueComments.id, turn.began)));
  const [newer] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    inChat, eq(issueComments.authorUserId, person), isNull(issueComments.authorAgentId), isNull(issueComments.derivedAuthorAgentId),
    or(isNull(issueComments.authorType), eq(issueComments.authorType, "user")), isNull(issueComments.deletedAt),
    notInArray(issueComments.id, [...turn.began, ...turn.read]), sql`${issueComments.createdAt} >= (${newest})`,
  )).limit(1);
  if (newer) {
    throw refuse(409, ACT_CODES.personWroteAgain, "The person has written again since this turn began, so this turn can't act on the other server. Finish it: their message comes next. That turn can't act either, because the message had waited. Ask them there to write once more after it has ended; that message counts.");
  }
}

/**
 * What the person decided or wrote on something that this agent asked them is newer than the message the turn began with, also
 * when an earlier turn asked it, and whether or not the agent has seen it yet. What leaves the turn standing is named at
 * decidedSince. Asked where the person's newest word is, for the same acts.
 */
export async function assertPersonHasNotDeclined(tx: Db, context: RunContext, person: string, turn: { began: string[]; read: string[] }) {
  const { run, source } = context;
  const place = await decidedSince(tx, { companyId: run.companyId, agentId: run.agentId, personUserId: person }, source.id, run, [...turn.began, ...turn.read]);
  if (place === DELETED_TASK) {
    throw refuse(409, ACT_CODES.personDeclined, "A task on which you may have asked the person something was deleted since this turn began, and the server can't tell what they had answered there, so this turn can't act on the other server any more. Finish it, and ask them in the chat whether they still want the change; what they write there after this turn has ended counts.");
  }
  if (place === DELETED_DOCUMENT) {
    throw refuse(409, ACT_CODES.personDeclined, "A document that you may have written was deleted since this turn began, and the person deleted it, had written on it, or the server can't tell, so this turn can't act on the other server any more. Finish it, and ask them in the chat whether they still want the change; what they write there after this turn has ended counts.");
  }
  if (place) {
    throw refuse(409, ACT_CODES.personDeclined, `The person said No, or gave or wrote more than a plain yes, on something that you asked them (${place}), so this turn can't act on the other server any more. Read it there and finish the turn. If they want the change after all, they have to write again in the chat after this turn has ended; that message counts.`);
  }
}
