import { and, eq, exists, gt, gte, inArray, isNotNull, isNull, lte, ne, notInArray, or, sql } from "drizzle-orm";
import {
  activityLog,
  agents,
  approvals,
  agentSessionGoalActions,
  agentTaskSessions,
  agentWakeupRequests,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueQuestionResponseDeliveries,
  issueThreadInteractions,
  issues,
  runIdentityContexts,
  type Db,
} from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { credentialMayAnswer } from "./message-credential.js";
import { hasOwnerChatInstructionAuthority } from "./owner-chat-instruction-authority.js";

/**
 * Whether a run was started by the person's own message in the person's own chat with this agent, and by nothing else.
 *
 * Taken from the server's existing test of a direct owner-chat turn (`hasOwnerChatInstructionAuthority`): the run's
 * task is this agent's chat with the person; the run's responsible person and its accepted identity are the person's;
 * the chat session has not been reset; and the person's own Agent Chat message (written by them, not deleted, after any
 * reset boundary) started the run through the chat outbox's own wake (`conversation-comment:<message id>`, on demand),
 * or a server-linked retry of that run carried the same accepted identity.
 *
 * A message the person sends while the agent is in the middle of a turn waits behind that turn. When its own turn
 * starts, the queue promotes the same wake row in place (`issue_execution_promoted`), keeping every other field. Only a
 * caller that asks for it (`promotedChatMessage: true`) reads that row as the person's chat message; with no option the
 * row is refused as before. When asked, the reason is read from the row and never from the run's context; every message
 * the row carries from its wait passes the same tests as the first one, in this chat's session, after any reset
 * boundary; and a row promoted after another person's Stop (`promotedAfterPersonStopRunId`) is not the person's.
 *
 * Added here:
 * - every message came from the person's own sign-in with authority to answer, by the mark the server saved on it
 *   (message-credential.ts), also when it was edited or given a file while it waited; a message with no mark does not count;
 * - nothing else joined the run: every other wake request with this run's id is the same person's own chat message
 *   in the same chat, written by them;
 * - every message that the run's identity records name is one of those, and none was steered into the live turn;
 * - the person has not decided since on a card or an approval that a turn of one of these messages asked for: the server gives a
 *   message back when its turn's own card closes, also when the person rejected that card (leavesMessageStanding);
 * - the agent's session in the chat had no goal during the run, the person's own included: somebody else can set one, its
 *   text goes into the live turn, and no record of the run names who set it;
 * - the run's context agrees: every comment the run was woken for is one of those messages;
 * - a retry counts only with a recorded start of its own;
 * - a run whose person came from the company's default is never the person's own.
 *
 * Missing evidence refuses. The result names the message that started the run; callers record its id, never its text.
 */

export type PersonMessageOriginCode =
  | "origin_not_person"
  | "origin_mixed"
  | "origin_limited_credential"
  | "origin_steered"
  | "origin_goal"
  | "origin_decided_since"
  | "origin_unproven";

export type PersonMessageOriginResult =
  | {
      ok: true;
      issueId: string;
      originCommentId: string;
      /** The message that started the run and those its own wake carried from their wait: the turn began with them. */
      openingCommentIds: string[];
      verifiedCommentIds: string[];
    }
  | { ok: false; code: PersonMessageOriginCode; message: string };

const ORIGIN_MESSAGES: Record<PersonMessageOriginCode, string> = {
  origin_not_person:
    "This run was not started by the person's own message in their chat with this agent (a routine, a monitor, a "
    + "continuation, an assignment, another agent's comment, or a task that is not their chat).",
  origin_mixed: "The person's message was joined in this run by input the person did not write.",
  origin_limited_credential:
    "A connected assistant or a board key with limited rights wrote a message in this turn, not the person, "
    + "or someone used a support login. This turn cannot answer for the person. Finish the turn, and ask the person "
    + "to write in this chat after it, or to answer on the card.",
  origin_steered:
    "A message arrived while this turn was running, so this turn cannot answer for the person. Finish the turn, and ask "
    + "the person to write again after it, or to answer on the card. An answer sent during this turn does not help.",
  origin_goal:
    "Your session in this chat has a goal, or may have had one during this turn. Someone other than the "
    + "person can set a goal, so this turn cannot answer for the person. Ask the person to answer on the card.",
  origin_decided_since:
    "The person has decided on a card or an approval that you asked them about after this message. That is their newer word, so "
    + "the message no longer lets you answer for them. Finish the turn, and ask the person to write in this chat after it, or to "
    + "answer on the card.",
  origin_unproven: "The server cannot prove which message started this run.",
};
const UNMARKED_MESSAGE =
  "The server has no record of how a message in this turn was sent, so it does not count as the person's own. Finish the "
  + "turn, and ask the person to write in this chat after it, or to answer on the card.";

function refuse(code: PersonMessageOriginCode, message = ORIGIN_MESSAGES[code]): PersonMessageOriginResult {
  return { ok: false, code, message };
}

function readString(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value.trim() : null;
}

function readObject(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

type WakeRow = {
  id: string;
  source: string;
  reason: string | null;
  requestedByActorType: string | null;
  requestedByActorId: string | null;
  idempotencyKey: string | null;
  payload: Record<string, unknown> | null;
};

/**
 * Test 3 on one wake request: when it is this person's chat message for this chat, its comment id and the other
 * messages it carries from its wait (a promoted row's queued ids), else null. The chat outbox admits the message as
 * `issue_commented`; the queue rewrites that reason in place to `issue_execution_promoted` when a message that waited
 * behind a running turn starts its own, and that row counts only when the caller asked (`promotedChatMessage`). The
 * reason is the row's: the run's context keeps the reason from before the promotion.
 */
function chatMessageWake(
  row: WakeRow,
  personUserId: string,
  issueId: string,
  promotedChatMessage: boolean,
): { commentId: string; queuedCommentIds: string[] } | null {
  const payload = readObject(row.payload);
  const commentId = readString(payload.commentId);
  const promoted = row.reason === "issue_execution_promoted";
  if (row.source !== "on_demand" || !(row.reason === "issue_commented" || (promoted && promotedChatMessage))) return null;
  // Promoted after another person's Stop of the turn it waited behind: not this person's own turn.
  if (promoted && Object.hasOwn(payload, "promotedAfterPersonStopRunId")) return null;
  if (row.requestedByActorType !== "user" || row.requestedByActorId !== personUserId) return null;
  if (readString(payload.issueId) !== issueId || !commentId) return null;
  if (row.idempotencyKey !== `conversation-comment:${commentId}`) return null;
  return {
    commentId,
    queuedCommentIds: promoted ? queuedCommentIdsFromWakePayload(row.payload).filter((id) => id !== commentId) : [],
  };
}

/**
 * Whether the agent's session in the chat had a goal, or an action on one, at any moment since the run started. The
 * session is the one the goal service uses (runner-goals.ts). A goal that ended during the run shows in the run's own
 * events, which are saved whole or as the event's payload alone; a complete one from an earlier run may be repeated there.
 * A run on a session that an earlier run used found that session's row, so a missing or newer row was removed in the turn,
 * and any goal with it: that counts too.
 */
async function sessionHadGoal(
  db: Db,
  run: { id: string; companyId: string; agentId: string; issueId: string; nativeSessionId: string | null; createdAt: Date;
    since: Date },
): Promise<boolean> {
  const [session] = await db
    .select({ id: agentTaskSessions.id, goal: agentTaskSessions.goalJson, createdAt: agentTaskSessions.createdAt })
    .from(agentTaskSessions)
    .innerJoin(agents, and(
      eq(agents.id, agentTaskSessions.agentId),
      eq(agents.companyId, agentTaskSessions.companyId),
      eq(agents.adapterType, agentTaskSessions.adapterType),
    ))
    .where(and(
      eq(agentTaskSessions.companyId, run.companyId),
      eq(agentTaskSessions.agentId, run.agentId),
      eq(agentTaskSessions.taskKey, run.issueId),
    ))
    .limit(1);
  // Providers may give whole seconds. Only a recorded earlier time rules out a goal during this turn.
  const since = Math.floor(run.since.getTime() / 1000) * 1000;
  const endedBefore = (status: unknown, completedAt: unknown) =>
    status === "complete" && typeof completedAt === "string" && Date.parse(completedAt) < since;
  if (session?.goal && !endedBefore(session.goal.status, session.goal.completedAt)) return true;
  if (session) {
    const [action] = await db
      .select({ id: agentSessionGoalActions.id })
      .from(agentSessionGoalActions)
      .where(and(
        eq(agentSessionGoalActions.companyId, run.companyId),
        eq(agentSessionGoalActions.sessionId, session.id),
        or(
          notInArray(agentSessionGoalActions.status, ["completed", "failed"]),
          gte(agentSessionGoalActions.createdAt, run.since),
          gte(agentSessionGoalActions.updatedAt, run.since),
        ),
      ))
      .limit(1);
    if (action) return true;
  }
  if (run.nativeSessionId && !(session && session.createdAt < run.since)) {
    const [earlier] = await db
      .select({ id: heartbeatRuns.id })
      .from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.companyId, run.companyId),
        eq(heartbeatRuns.agentId, run.agentId),
        eq(heartbeatRuns.nativeSessionId, run.nativeSessionId),
        ne(heartbeatRuns.id, run.id),
        lte(heartbeatRuns.createdAt, run.createdAt),
      ))
      .limit(1);
    if (earlier) return true;
  }
  const goal = sql`coalesce(${heartbeatRunEvents.payload} #> '{prpEvent,payload,goal}', ${heartbeatRunEvents.payload} #> '{goal}')`;
  const events = await db
    .selectDistinct({
      type: heartbeatRunEvents.eventType,
      probeFailed: sql<boolean>`(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,error}' = 'codex_goal_probe_failed'
        or ${heartbeatRunEvents.payload} ->> 'error' = 'codex_goal_probe_failed') is true`,
      present: sql<boolean>`coalesce(jsonb_typeof(${goal}), 'null') <> 'null'`,
      status: sql<string | null>`${goal} ->> 'status'`,
      completedAt: sql<string | null>`${goal} ->> 'completedAt'`,
    })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, run.companyId),
      eq(heartbeatRunEvents.runId, run.id),
      inArray(heartbeatRunEvents.eventType, ["session.goal.updated", "session.goal.snapshot", "session.goal.cleared"]),
    ));
  return events.some(({ type, probeFailed, present, status, completedAt }) => type === "session.goal.cleared"
    || (type === "session.goal.snapshot" && probeFailed)
    || (type === "session.goal.updated" && !present)
    || (present && !endedBefore(status, completedAt)));
}

/**
 * Whether a card that a turn asked on leaves the person's message of that turn standing. Their decision on the card is their
 * newer word: accepted, rejected or answered, it belongs to that card alone, and a confirmation that they closed was no yes. A
 * question that they skipped or closed says nothing, and neither does a card that expired or that the agent or the server
 * withdrew. A close that is not recorded as one of these leaves nothing standing. A card that expired by something the person did
 * to it is their word too (`expiredByThem`): the server saves so their click on a card whose document had changed, and their
 * answer in words on the card's task. Only when that was a message of this turn itself (`closedByMessage`) is it nothing new.
 * What another member did to it, and a task that was closed with the card on it, says nothing.
 * The turn that asked and still runs (`sameTurn`) goes on after a plain yes, and after an answer once it has it (`answerIsHere`):
 * an answer in words can be a No too, and so can what they ticked on a list or decided on one item of a card (`itemDecided`).
 */
function leavesMessageStanding(card: { kind: string; status: string; dismissedAt: Date | null; resolvedByUserId: string | null;
  outcome: string | null; answerIsHere: boolean; itemDecided: boolean; expiredByThem: boolean; closedByMessage: boolean }, sameTurn: boolean): boolean {
  if (card.itemDecided) return false;
  if (card.status === "pending" && !card.dismissedAt) return true;
  if (card.expiredByThem) return card.closedByMessage;
  if (card.kind === "ask_user_questions") {
    return card.status === "answered" ? sameTurn && card.answerIsHere : ["pending", "cancelled", "expired"].includes(card.status);
  }
  if (card.dismissedAt) return false;
  if (card.status === "accepted") return sameTurn && (card.kind === "request_confirmation" || card.answerIsHere);
  return card.status === "expired" || (card.status === "cancelled" && !card.resolvedByUserId && Boolean(card.outcome));
}

export async function evaluatePersonMessageOrigin(
  db: Db,
  input: {
    companyId: string;
    agentId: string;
    runId: string;
    personUserId: string;
    /** Also require the run to be running now: a run that has ended is not origin A for a new request. */
    liveRun?: boolean;
    /**
     * Read the person's chat message that waited behind a running turn, promoted by the queue in place, as their own
     * message. Off unless the caller passes it: only the owner answers and the switch's Inbox read ask for it.
     */
    promotedChatMessage?: boolean;
  },
): Promise<PersonMessageOriginResult> {
  const promotedChatMessage = input.promotedChatMessage === true;
  const [run] = await db
    .select({
      id: heartbeatRuns.id,
      status: heartbeatRuns.status,
      issueId: heartbeatRuns.issueId,
      wakeupRequestId: heartbeatRuns.wakeupRequestId,
      retryOfRunId: heartbeatRuns.retryOfRunId,
      nativeSessionId: heartbeatRuns.nativeSessionId,
      createdAt: heartbeatRuns.createdAt,
      startedAt: heartbeatRuns.startedAt,
      contextSnapshot: heartbeatRuns.contextSnapshot,
      steeringReceipts: sql<unknown>`${heartbeatRuns.resultJson} -> 'queuedSteeringAcknowledgements'`,
    })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.id, input.runId),
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId),
    ))
    .limit(1);
  if (!run) return refuse("origin_unproven");
  if (input.liveRun && run.status !== "running") return refuse("origin_not_person");
  const context = readObject(run.contextSnapshot);
  if (readString(context.executionIdentityCause) === "company_default") return refuse("origin_not_person");

  const issueId = run.issueId ?? readString(context.issueId);
  if (!issueId) return refuse("origin_unproven");
  const contextIssueId = readString(context.issueId);
  if (contextIssueId && contextIssueId !== issueId) return refuse("origin_mixed");

  // Test 1: the chat.
  const [chat] = await db
    .select({
      conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId,
      conversationSessionGeneration: issues.conversationSessionGeneration,
      conversationBoundaryCommentId: issues.conversationBoundaryCommentId,
    })
    .from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId)))
    .limit(1);
  if (!chat) return refuse("origin_unproven");
  if (chat.conversationAgentId !== input.agentId || chat.conversationUserId !== input.personUserId) {
    return refuse("origin_not_person");
  }

  // A recorded start of its own; a retry without one is refused.
  if (!run.wakeupRequestId) return refuse("origin_unproven");

  const wakeColumns = {
    id: agentWakeupRequests.id,
    source: agentWakeupRequests.source,
    reason: agentWakeupRequests.reason,
    requestedByActorType: agentWakeupRequests.requestedByActorType,
    requestedByActorId: agentWakeupRequests.requestedByActorId,
    idempotencyKey: agentWakeupRequests.idempotencyKey,
    payload: agentWakeupRequests.payload,
  };
  const [initiating] = await db
    .select(wakeColumns)
    .from(agentWakeupRequests)
    .where(and(
      eq(agentWakeupRequests.id, run.wakeupRequestId),
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.runId, run.id),
    ))
    .limit(1);
  if (!initiating) return refuse("origin_unproven");

  // Test 3: the initiating request is the person's chat message.
  const initiatingMessage = chatMessageWake(initiating, input.personUserId, issueId, promotedChatMessage);
  if (!initiatingMessage) return refuse("origin_not_person");
  const originCommentId = initiatingMessage.commentId;

  async function directHumanComment(commentId: string) {
    const [comment] = await db
      .select({
        authorUserId: issueComments.authorUserId,
        authorAgentId: issueComments.authorAgentId,
        derivedAuthorAgentId: issueComments.derivedAuthorAgentId,
        createdByRunId: issueComments.createdByRunId,
        authorType: issueComments.authorType,
        metadata: issueComments.metadata,
        senderCredential: issueComments.senderCredential,
      })
      .from(issueComments)
      .where(and(
        eq(issueComments.id, commentId),
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, issueId!),
      ))
      .limit(1);
    if (!comment) return "missing" as const;
    const sourceChannel = readString(readObject(comment.metadata).sourceChannel);
    const writtenAsPerson = comment.authorUserId === input.personUserId
      && !comment.authorAgentId
      && !comment.derivedAuthorAgentId
      && !comment.createdByRunId
      && (comment.authorType === null || comment.authorType === "user")
      && !sourceChannel;
    if (!writtenAsPerson) return "other" as const;
    if (!comment.senderCredential) return "unmarked" as const;
    return credentialMayAnswer(comment.senderCredential) ? "person" as const : "limited" as const;
  }

  /**
   * Whether a message is in the chat's session as it is now: of this generation, and at or after the reset boundary
   * (`/new`) in the database's own order. The server's own test asks this of the message that started the run.
   */
  async function inCurrentSession(commentId: string) {
    const [row] = await db
      .select({ id: issueComments.id })
      .from(issueComments)
      .where(and(
        eq(issueComments.id, commentId),
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, issueId!),
        or(isNull(issueComments.conversationSessionGeneration),
          eq(issueComments.conversationSessionGeneration, chat!.conversationSessionGeneration)),
        chat!.conversationBoundaryCommentId
          ? sql`(${issueComments.createdAt}, ${issueComments.id}) >= (select boundary.created_at, boundary.id
              from issue_comments boundary where boundary.id = ${chat!.conversationBoundaryCommentId}
              and boundary.company_id = ${input.companyId} and boundary.issue_id = ${issueId})`
          : undefined,
      ))
      .limit(1);
    return Boolean(row);
  }

  /** The refusal for a message that is not the person's own; `other` is the code for one that somebody else wrote. */
  function refuseMessage(author: "missing" | "other" | "unmarked" | "limited", other: PersonMessageOriginCode) {
    if (author === "limited") return refuse("origin_limited_credential");
    if (author === "unmarked") return refuse("origin_unproven", UNMARKED_MESSAGE);
    return refuse(author === "missing" ? "origin_unproven" : other);
  }

  /**
   * Whether the person has decided, after one of these messages, on a card or an approval that a turn of it asked for. A turn had
   * the message when it began with it, or when the run's record says that it took, held or gave back the message
   * (steered-wake-release.ts, and runReceived in conversation-owed-input.ts). An approval keeps no run: one that the agent asked
   * for after the message counts, sent in again or not, and this run's own only when the person did not simply approve it. That
   * they sent it back stays on record when the agent sends it in again, which empties the approval's own fields.
   */
  async function decidedSince(ids: string[]) {
    // When the person last decided an item of a card with many, which stays open until every item is decided.
    const itemAt = sql`(case when ${issueThreadInteractions.kind} = 'request_item_verdicts' then (
      select max((item ->> 'resolvedAt')::timestamptz) from jsonb_array_elements(case when jsonb_typeof(${issueThreadInteractions.result} -> 'items') = 'array'
        then ${issueThreadInteractions.result} -> 'items' else '[]'::jsonb end) item
      where item ->> 'resolvedByUserId' = ${input.personUserId} and item ->> 'resolvedForUserId' is null) end)`;
    // Null for a card that is open and that they have not touched, so it is never read as decided.
    const decidedAt = sql`(case when ${issueThreadInteractions.status} = 'pending' and ${issueThreadInteractions.dismissedAt} is null then ${itemAt}
      else coalesce(greatest(${itemAt}, ${issueThreadInteractions.dismissedAt},
        case when ${itemAt} is null or ${issueThreadInteractions.resolvedByUserId} is not null then ${issueThreadInteractions.resolvedAt} end), 'infinity') end)`;
    const messages = and(inArray(issueComments.id, ids), eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId!));
    const onRecord = and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "approval"),
      sql`${activityLog.entityId} = ${approvals.id}::text`);
    const askedAt = sql`greatest(${approvals.createdAt}, (${db.select({ at: sql`max(${activityLog.createdAt})` }).from(activityLog)
      .where(and(onRecord, eq(activityLog.action, "approval.resubmitted"), eq(activityLog.agentId, input.agentId)))}))`;
    const [approval] = await db
      .select({ id: approvals.id })
      .from(approvals)
      .innerJoin(issueComments, and(messages, gt(askedAt, issueComments.createdAt)))
      .where(and(
        eq(approvals.companyId, input.companyId),
        eq(approvals.requestedByAgentId, input.agentId),
        or(
          and(
            eq(approvals.decidedByUserId, input.personUserId),
            ne(approvals.status, "pending"),
            or(ne(approvals.status, "approved"), sql`coalesce(${approvals.decisionNote}, '') <> ''`,
              sql`${askedAt} < ${(run!.startedAt ?? run!.createdAt).toISOString()}::timestamptz`),
          ),
          exists(db.select({ id: activityLog.id }).from(activityLog).where(and(onRecord, eq(activityLog.action, "approval.revision_requested"),
            eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gt(activityLog.createdAt, issueComments.createdAt)))),
        ),
      ))
      .limit(1);
    if (approval) return true;
    const cards = await db
      .select({
        id: issueThreadInteractions.id,
        sourceRunId: issueThreadInteractions.sourceRunId,
        kind: issueThreadInteractions.kind,
        status: issueThreadInteractions.status,
        dismissedAt: issueThreadInteractions.dismissedAt,
        resolvedByUserId: issueThreadInteractions.resolvedByUserId,
        outcome: sql<string | null>`${issueThreadInteractions.result} ->> 'outcome'`,
        answerIsHere: sql<boolean>`${issueQuestionResponseDeliveries.id} is not null`,
        itemDecided: sql<boolean>`${itemAt} is not null`,
        expiredByThem: sql<boolean>`coalesce(${issueThreadInteractions.status} = 'expired' and ${issueThreadInteractions.resolvedByUserId} = ${input.personUserId}
          and ${issueThreadInteractions.result} ->> 'outcome' is distinct from 'issue_closed', false)`,
        closedByMessage: sql<boolean>`coalesce(${issueThreadInteractions.result} ->> 'commentId' = any(${sql.param(ids)}::text[]), false)`,
      })
      .from(issueThreadInteractions)
      .leftJoin(issueQuestionResponseDeliveries, and(
        eq(issueQuestionResponseDeliveries.interactionId, issueThreadInteractions.id),
        eq(issueQuestionResponseDeliveries.companyId, issueThreadInteractions.companyId),
        eq(issueQuestionResponseDeliveries.status, "delivered"),
        eq(issueQuestionResponseDeliveries.targetRunId, run!.id),
      ))
      .where(and(
        eq(issueThreadInteractions.companyId, input.companyId),
        // On whatever task it stands: a turn can ask elsewhere than in the chat.
        eq(issueThreadInteractions.createdByAgentId, input.agentId),
        isNotNull(issueThreadInteractions.sourceRunId),
        gt(decidedAt, db.select({ at: sql`min(${issueComments.createdAt})` }).from(issueComments).where(messages)),
      ));
    const decided = cards.filter((card) => !leavesMessageStanding(card, card.sourceRunId === run!.id));
    if (decided.length === 0) return false;
    const [row] = await db
      .select({ id: issueThreadInteractions.id })
      .from(issueThreadInteractions)
      .innerJoin(heartbeatRuns, and(
        eq(heartbeatRuns.id, issueThreadInteractions.sourceRunId),
        eq(heartbeatRuns.companyId, issueThreadInteractions.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
      ))
      .innerJoin(issueComments, and(messages, gt(decidedAt, issueComments.createdAt), or(
        eq(heartbeatRuns.id, run!.id),
        sql`${heartbeatRuns.contextSnapshot} ->> 'wakeCommentId' = ${issueComments.id}::text`,
        sql`${heartbeatRuns.contextSnapshot} -> 'wakeCommentIds' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.contextSnapshot} -> 'carriedQuestionCommentIds' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.contextSnapshot} #> '{firstTurnQueuedInput,commentIds}' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.resultJson} #> '{continuedSessionInput,commentIds}' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.resultJson} -> 'queuedSteeringAcknowledgements' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.resultJson} -> 'cardHolds' ? ${issueComments.id}::text`,
        sql`${heartbeatRuns.resultJson} -> 'steeredWakeReleases' ? ${issueComments.id}::text`,
      )))
      .where(and(eq(issueThreadInteractions.companyId, input.companyId), inArray(issueThreadInteractions.id, decided.map(({ id }) => id))))
      .limit(1);
    return Boolean(row);
  }

  // Test 4: the message is the person's, written by them.
  const first = await directHumanComment(originCommentId);
  if (first !== "person") return refuseMessage(first, "origin_not_person");

  // Every message the run took must be the person's. Either a steering identity record (even without a message id)
  // or a receipt on the run shows that more input reached the live turn, even if the other record is missing.
  const taken = await db
    .select({ messageId: runIdentityContexts.messageId, cause: runIdentityContexts.cause })
    .from(runIdentityContexts)
    .where(and(
      eq(runIdentityContexts.companyId, input.companyId),
      eq(runIdentityContexts.runId, run.id),
      ne(runIdentityContexts.status, "rejected"),
    ));
  const verified = new Set([originCommentId]);
  for (const { messageId } of taken) {
    if (!messageId || verified.has(messageId)) continue;
    const author = await directHumanComment(messageId);
    if (author !== "person") return refuseMessage(author, "origin_mixed");
    verified.add(messageId);
  }
  /** Each message that a promoted row carries from its wait: the first message's own test, and this chat's session. */
  async function verifyQueued(ids: string[]) {
    for (const id of ids) {
      const author = verified.has(id) ? "person" as const : await directHumanComment(id);
      if (author !== "person") return refuseMessage(author, "origin_mixed");
      if (!(await inCurrentSession(id))) return refuse("origin_mixed");
      verified.add(id);
    }
    return null;
  }
  const queuedRefusal = await verifyQueued(initiatingMessage.queuedCommentIds);
  if (queuedRefusal) return queuedRefusal;
  if (taken.some(({ cause }) => cause === "steering")) return refuse("origin_steered");
  if (Object.keys(readObject(run.steeringReceipts)).length) return refuse("origin_steered");
  if (await sessionHadGoal(db, { id: run.id, companyId: input.companyId, agentId: input.agentId, issueId,
    nativeSessionId: run.nativeSessionId, createdAt: run.createdAt, since: run.startedAt ?? run.createdAt })) {
    return refuse("origin_goal");
  }

  // The server's own test of a direct owner-chat turn must hold too (identity, session, chat outbox).
  if (!(await hasOwnerChatInstructionAuthority(db, {
    companyId: input.companyId, agentId: input.agentId, runId: run.id, userId: input.personUserId,
  }))) {
    return refuse("origin_unproven");
  }

  // Added test: nothing else joined the run.
  const joined = await db
    .select(wakeColumns)
    .from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.runId, run.id)));
  for (const row of joined) {
    if (row.id === initiating.id) continue;
    const message = chatMessageWake(row, input.personUserId, issueId, promotedChatMessage);
    if (!message) return refuse("origin_mixed");
    const author = await directHumanComment(message.commentId);
    if (author !== "person") return refuseMessage(author, "origin_mixed");
    verified.add(message.commentId);
    const joinedRefusal = await verifyQueued(message.queuedCommentIds);
    if (joinedRefusal) return joinedRefusal;
  }

  // Added test: the run's context names no other comment.
  const contextCommentIds = [
    readString(context.wakeCommentId),
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds.map(readString) : []),
  ].filter((id): id is string => Boolean(id));
  if (contextCommentIds.some((id) => !verified.has(id))) return refuse("origin_mixed");

  if (await decidedSince([...verified])) return refuse("origin_decided_since");

  return { ok: true, issueId, originCommentId,
    openingCommentIds: [originCommentId, ...initiatingMessage.queuedCommentIds], verifiedCommentIds: [...verified] };
}

const RUN_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** The credential of one request, as the server authenticated it. */
export type PersonMessageRequestActor = {
  type?: string | null;
  source?: string | null;
  agentId?: string | null;
  companyId?: string | null;
  runId?: string | null;
  onBehalfOfUserId?: string | null;
  authorizingUserId?: string | null;
  keyScope?: { kind?: string } | null;
};

/**
 * Whether one request of an agent comes from origin A: the request carries the token of a live run of this agent in this
 * company, acting for the person, with the agent's own credential (no outside authorizer, a standard key scope), and the
 * person's own message in their own chat with this agent started that run with nothing else joined
 * (evaluatePersonMessageOrigin, the same test the answers use). An agent key, a run that has ended, a
 * routine, a monitor, an assignment, another agent's comment, a continuation, a mixed wake, a retry without its own
 * record and a run whose person came from the company's default are not origin A. A message that waited behind a running
 * turn counts only when the caller passes `promotedChatMessage` (evaluatePersonMessageOrigin).
 */
export async function requestFromPersonMessage(
  db: Db,
  input: {
    companyId: string;
    agentId: string;
    personUserId: string;
    actor: PersonMessageRequestActor;
    /** As in evaluatePersonMessageOrigin: off unless the caller passes it. */
    promotedChatMessage?: boolean;
  },
): Promise<boolean> {
  const { actor } = input;
  const runId = actor.runId?.trim();
  if (actor.type !== "agent" || actor.agentId !== input.agentId || actor.companyId !== input.companyId) return false;
  if (!runId || !RUN_ID_RE.test(runId)) return false;
  // Only the run's own token proves the run; an API key names one in a header.
  if (actor.source !== "agent_jwt") return false;
  if (actor.authorizingUserId) return false;
  if (actor.keyScope && actor.keyScope.kind !== "standard") return false;
  if (actor.onBehalfOfUserId?.trim() !== input.personUserId) return false;
  const origin = await evaluatePersonMessageOrigin(db, { companyId: input.companyId, agentId: input.agentId, runId,
    personUserId: input.personUserId, liveRun: true, promotedChatMessage: input.promotedChatMessage === true });
  return origin.ok;
}
