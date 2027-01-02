import { randomUUID } from "node:crypto";
import { agentWakeupRequests, agents, boardApiKeys, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import type { IssueComment, IssueQueuedCommentQueue } from "@paperclipai/shared";
import { conversationDeliveryBlock, currentConversationCommentCondition, isConversationReset } from "../../../services/agent-conversations.js";
import { issueTreeControlService } from "../../../services/issue-tree-control.js";
import { agentChatHoldsMessages, chatManualSteeringAllowed, chatMessageSteers, wakeCarriesExplicitSteer, type ChatDeliveryAgent } from "../../../services/agent-chat-delivery.js";
import { agentRunWritesRevoked } from "../../../agent-run-cancellation.js";
import { and, asc, desc, eq, getTableColumns, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { loadConfig } from "../../../config.js";
import { HttpError } from "../../../errors.js";
import { accessService } from "../../../services/access.js";
import { logActivity, publishActivity, type ActivityPublication } from "../../../services/activity-log.js";
import type { createDeliveryWorkCoordinator } from "../../../services/delivery-work-coordinator.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { acknowledgeNativeSteering, assertNativeSteeringOwnerLive, assertNativeSteeringSession, enqueueNativeSteering, lockNativeSteeringOwner,
  pendingAutomaticSteeringSend, pendingNativeSteeringAttempt, pendingRoutedSteering, readNativeSteeringOwner, readRemoteSteeringDisposition,
  registerNativeSteeringDelivery, reserveNativeSteering, settleAutomaticSteeringSends, steeringMessageDigest, waitForNativeSteering,
  automaticSteeringSends, type AutomaticSteeringSend, type NativeSteeringCommand,
  type SteeringAuthority, waitsAfterStop } from "../../../services/native-runtime/native-steering-delivery.js";
import { nativeCommandOwnerLiveCondition, readActiveNativeTurn, type NativeCommandOwner } from "../../../services/native-runtime/native-command-delivery.js";
import { assertQueuedCommentInteractionDelivery, recheckQueuedCommentInteractionDelivery } from "../../../services/agent-interaction-delivery.js";
import {
  deliverSteeredMessage,
  getSteerableSessionDisposition,
  noOpeningNote,
  severalMessageOpening,
  steeredOpeningInstruction,
  steeringDeliveryIsUncertain,
} from "../../../services/queued-comment-steering.js";
import { rejectOwnPlace } from "../../../services/open-steering-acceptance.fork.js";
import { acceptSteeredIdentity, isStillCallersPlace, keepsSteeredPlace, PendingSteeredIdentityError, placedByCaller, rejectSteeredIdentity, reserveSteeredIdentity,
  reserveSteeredIdentityWithTaskLock, storedSteeringAcknowledgement, type RunIdentityContext } from "../../../services/run-identity.js";
import {
  buildQueuedCommentQueueSnapshot,
  decideQueuedCommentQueueSteering,
  queuedCommentIdsFromRunContext,
  queuedCommentIdsFromWakePayload,
  withQueuedCommentIdsInWakePayload,
} from "../../../services/issue-queued-comment-queue.js";
import {
  chatReportRunTakesPersonMessage,
  deferredWakeIsChatRequest,
  firstTurnClaimedCommentIds,
  firstTurnQueuedCommentIds,
  queuedMessageFiles,
  taskFileFollowers,
  firstTurnWakeColumns,
  firstTurnWakeContextFields,
  firstTurnWakePayloadFields,
  quotaInputHasOtherAuthor,
} from "../../../services/native-runtime/first-turn-queued-input.js";
import { closeHeldNativeTurn, getNativeSessionSteeringState, NativeSessionSteeringError } from "../../../services/native-runtime/native-session-executor.js";
import { INTERACTION_RESPONSE_READ_EVENT, resultRevisionSql, queuedInteractionEntry, queuedInteractionId, readQueuedInteractionResponse, type QueuedInteractionResponse } from "../../../services/queued-interaction-response.js";
import { projectHumanInteractionResponse } from "../../../services/execution-continuation.js";
import type { QueuedCommentActor, QueuedCommentSteeringPort, QueuedCommentSteeringTransaction, SteerQueuedCommentInput } from "../application/queued-comment-ports.js";
import { QueuedCommentMutationError, QueuedCommentMutationForbiddenError, readSteeringTarget,
  type SteerQueuedCommentResult } from "../application/queued-comment-use-cases.js";
import { parseObject } from "../domain/values.js";
import { isAutomaticSteeringComment, isAutomaticSteeringWake } from "../domain/policy.js";
import { wakeDispatchOrder } from "../dispatch-order.js";
import { HELD_ANSWER_PLACEHOLDER, heldAnswerIds } from "../../../services/held-answer-reads.js";
import { answerCustody, wakeHoldsUnsettledAnswer } from "../../../services/question-response-delivery.js";
import { isPersonStopHeldAnswer, PERSON_STOP_ANSWER_HOLD } from "../../../lib/person-stop-answer-hold.js";
import { answeredAfterThisTurn, markAnsweredAfterTurn, messagesAnsweredAfterThisTurn } from "../../../services/answered-after-turn.fork.js";
import { isChatDispatchRevision, lockChatDispatchGroup, readChatDispatchGroup, readChatWaitingCommentIds, type ChatDispatchIssue } from "./chat-dispatch-group.js";

type IssueQueueDb = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];
type IssueQueueTx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type IssueQueueWake = typeof agentWakeupRequests.$inferSelect;
type IssueQueueRun = typeof heartbeatRuns.$inferSelect;
type IssueRow = typeof issues.$inferSelect;
type IssueQueueState = {
  wake: Pick<IssueQueueWake, "id" | "companyId" | "payload" | "status" | "runId" | "agentId" | "reason"
    | "requestedByActorType" | "requestedByActorId">;
  state: "deferred" | "queued";
  queueRun: Pick<IssueQueueRun, "runtimeMode"> | null;
  /** The receipt already read for an interaction wake, reused by the queue builder. */
  response?: QueuedInteractionResponse | null;
};

const QUEUED_INTERRUPT_HANDOFF_WAIT = { reason: "interrupt_handoff", message: "Sending your messages." } as const;
export const localSteeringOwnerId = randomUUID();

type ManualSteerAuthority = { userId: string; source: "session" | "local_implicit" };
type PendingManualSteer = {
  commentId: string;
  targetRunId: string;
  turnId: string;
  answerId: string;
  updatedAt: string;
  messageDigest: string;
  requestedAt: string;
  authority: ManualSteerAuthority;
};

function manualSteerAuthority(value: unknown): ManualSteerAuthority | null {
  const { userId, source } = parseObject(value);
  return typeof userId === "string" && (source === "session" || source === "local_implicit") ? { userId, source } : null;
}

function manualSteers(payload: IssueQueueWake["payload"] | undefined) {
  return Array.isArray(payload?.pendingManualSteers) ? payload.pendingManualSteers.map(parseObject) : [];
}

function pendingManualSteer(saved: Record<string, unknown>, runId: string, turnId: string,
  comment: { id: string; body: string; updatedAt: Date }): PendingManualSteer | null {
  const { commentId, targetRunId, answerId, updatedAt, messageDigest, requestedAt } = saved;
  const authority = manualSteerAuthority(saved.authority);
  if (!authority || typeof answerId !== "string" || typeof requestedAt !== "string" || commentId !== comment.id ||
      targetRunId !== runId || saved.turnId !== turnId || updatedAt !== comment.updatedAt.toISOString() ||
      messageDigest !== steeringMessageDigest(comment.body)) return null;
  return { commentId, targetRunId, turnId, answerId, updatedAt: comment.updatedAt.toISOString(), messageDigest, requestedAt, authority };
}

async function findQueuedCommentWake(
  executor: IssueQueueDb,
  issue: { id: string; companyId: string; assigneeAgentId: string | null },
  claimedIds: Set<string> = new Set(),
  /** A run is live and holds the chat: a message saved behind it is what the person can steer, not the opening of a run that waits for it. */
  liveRun = false,
): Promise<IssueQueueState | null> {
  if (!issue.assigneeAgentId) return null;
  const rows = await executor
    .select({
      id: agentWakeupRequests.id, companyId: agentWakeupRequests.companyId,
      status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
      ...firstTurnWakeColumns,
      payload: sql<Record<string, unknown>>`jsonb_build_object(
        ${firstTurnWakePayloadFields(agentWakeupRequests.payload)},
        'issueId', ${agentWakeupRequests.payload}->'issueId',
        'mutation', ${agentWakeupRequests.payload}->'mutation',
        'interactionStatus', ${agentWakeupRequests.payload}->'interactionStatus',
        'externalChatContinuation', ${agentWakeupRequests.payload}->'externalChatContinuation',
        'pendingManualSteers', ${agentWakeupRequests.payload}->'pendingManualSteers',
        'executionWait', jsonb_build_object(
          'reason', ${agentWakeupRequests.payload}->'executionWait'->'reason',
          'message', ${agentWakeupRequests.payload}->'executionWait'->'message'),
        '_paperclipWakeContext', jsonb_build_object(
          ${firstTurnWakeContextFields(agentWakeupRequests.payload)},
          'wakeCommentIds', ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds',
          'forceFreshSession', ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'forceFreshSession',
          'workspaceRefreshReason', ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'workspaceRefreshReason')
      )`,
    })
    .from(agentWakeupRequests)
    .where(
      and(
        eq(agentWakeupRequests.companyId, issue.companyId),
        eq(agentWakeupRequests.agentId, issue.assigneeAgentId),
        sql`${agentWakeupRequests.payload}->'issueId' = to_jsonb(${issue.id}::text)`,
        inArray(agentWakeupRequests.status, [
          "deferred_issue_execution",
          "queued",
        ]),
        sql`(coalesce(${agentWakeupRequests.payload}#>>'{executionWait,reason}', '') <> ${PERSON_STOP_ANSWER_HOLD} or ${wakeHoldsUnsettledAnswer})`,
      ),
    )
    .orderBy(...wakeDispatchOrder);

  // A saved card response (an approval, an answer, a declined connection)
  // is a read-only receipt. It must never hide the user's own later
  // messages, which are separately queued and remain editable and sendable.
  let receipt: IssueQueueState | null = null;
  let agentOnly: IssueQueueState | null = null;
  let firstTurn: IssueQueueState | null = null;
  let queuedBehindLive: IssueQueueState | null = null;
  const hasMessage = async (wake: { payload: unknown }) => {
    const ids = queuedCommentIdsFromWakePayload(wake.payload).filter(id => !claimedIds.has(id));
    if (ids.length === 0) return false;
    const [row] = await executor.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
      inArray(issueComments.id, ids), isNull(issueComments.deletedAt),
      sql`${issueComments.authorAgentId} is distinct from ${issue.assigneeAgentId}`,
    )).limit(1);
    return Boolean(row);
  };
  const pendingMessages = async (state: IssueQueueState) => {
    if (await hasMessage(state.wake)) {
      if (receipt?.response?.source.requiresFreshSession) {
        const [person] = await executor.select({ id: issueComments.id }).from(issueComments).where(and(
          eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
          inArray(issueComments.id, queuedCommentIdsFromWakePayload(state.wake.payload)),
          eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt),
        )).limit(1);
        if (!person) return receipt;
      }
      return state;
    }
    // Preserve the oldest fallback while looking for later eligible input.
    agentOnly ??= state;
    return null;
  };
  for (const wake of rows) {
    if (
      parseObject(wake.payload).issueId !== issue.id ||
      (queuedCommentIdsFromWakePayload(wake.payload).length === 0 && !queuedInteractionId(wake.payload))
    )
      continue;
    const interactionId = queuedInteractionId(wake.payload);
    const isReceipt = Boolean(interactionId);
    if (interactionId && claimedIds.has(interactionId)) continue;
    const commentIds = queuedCommentIdsFromWakePayload(wake.payload);
    if (!isReceipt && wake.status === "deferred_issue_execution" && commentIds.length > 0 && commentIds.every(id => claimedIds.has(id))) {
      // Keep the sent receipt for the board's firstTurnCommentIds display, but
      // do not let it hide a later message from the live-turn drain.
      firstTurn ??= { wake, state: "deferred", queueRun: null };
      continue;
    }
    if (isReceipt && receipt) continue;
    const readReceipt = () => readQueuedInteractionResponse(executor as Db, wake.companyId, issue.id, wake.payload);
    if (wake.status === "deferred_issue_execution") {
      if (isReceipt) {
        const response = await readReceipt();
        if (response && !response.toolActionOutcome) receipt = { wake, state: "deferred", queueRun: null, response };
        continue;
      }
      const messages = await pendingMessages({ wake, state: "deferred", queueRun: null });
      if (messages) return messages;
      continue;
    }
    if (!wake.runId) continue;
    const queueRun = await executor
      .select({ runtimeMode: heartbeatRuns.runtimeMode })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, wake.runId),
          eq(heartbeatRuns.companyId, issue.companyId),
          eq(heartbeatRuns.agentId, issue.assigneeAgentId),
          eq(heartbeatRuns.wakeupRequestId, wake.id),
          eq(heartbeatRuns.status, "queued"),
        ),
      )
      .limit(1)
      .then((runRows) => runRows[0] ?? null);
    if (queueRun && isReceipt) {
      const response = await readReceipt();
      if (response && !response.toolActionOutcome) receipt = { wake, state: "queued", queueRun, response };
    }
    else if (queueRun) {
      const messages = await pendingMessages({ wake, state: "queued", queueRun });
      // A queued run waiting behind the live turn does not mask a message saved behind that turn: the deferred one is listed first.
      if (messages && liveRun) queuedBehindLive ??= messages;
      else if (messages) return messages;
    }
  }
  return queuedBehindLive ?? receipt ?? agentOnly ?? firstTurn;
}

type AutomaticSteeringRun = Pick<IssueQueueRun, "id" | "companyId" | "driverKind" | "agentId" | "status" | "runtimeMode" | "contextSnapshot" | "runnerProfileJson" | "resultJson"
  | "runnerInstanceId" | "nativeSessionId" | "createdAt" | "retryOfRunId" | "responsibleUserId">;
type AutomaticSteeringIssue = Pick<IssueRow, "id" | "companyId" | "assigneeAgentId" | "executionRunId" | "status"> &
  Partial<Pick<IssueRow, "conversationAgentId">>;

/**
 * One rule, read by every gate: an Agent Chat's saved card answer goes as the chat's next turn, never into a working reply. Its receipt is the card, not a stored comment, so a second final that names
 * it after the opening's own final loses the opening's reply (native-steered-chat-replies.ts). The tray does not offer it, the locked admission refuses it for a person's Steer and an automatic send
 * alike, and the automatic head search leaves it. Keep the three on this predicate.
 */
function chatAnswerGoesAsNextTurn(issue: { conversationAgentId?: string | null }, wake: Pick<IssueQueueWake, "payload"> | null | undefined) {
  return Boolean(issue.conversationAgentId) && Boolean(wake) && Boolean(queuedInteractionId(wake!.payload));
}

function isInteractionWake(wake: Pick<IssueQueueWake, "payload">) {
  return wake.payload?.mutation === "interaction" || Boolean(wake.payload?.interactionId ||
    parseObject(wake.payload?._paperclipWakeContext).interactionId);
}

function isStandaloneQuestionResponse(wake: IssueQueueWake, id: string) {
  const payload = parseObject(wake.payload);
  const context = parseObject(payload._paperclipWakeContext);
  const containsOnly = (value: unknown, entry: unknown) => value == null || (Array.isArray(value) && value.every(item => item === entry));
  return wake.idempotencyKey === `question-response:${id}` && wake.source === "automation" &&
    wake.status === "deferred_issue_execution" && wake.runId === null && wake.coalescedCount === 0 &&
    queuedInteractionId(payload) === id && payload.interactionKind === "ask_user_questions" && payload.interactionStatus === "answered" &&
    context.interactionId === id && context.source === "issue.interaction.respond" &&
    payload.resumeIntent !== true && context.resumeIntent !== true && !payload.queuedCommentInterrupt &&
    payload.preDispatchInputOnly !== true && containsOnly(payload.interactionIds, id) && containsOnly(context.interactionIds, id) &&
    containsOnly(payload.wakeCommentIds, payload.sourceCommentId) && containsOnly(context.wakeCommentIds, payload.sourceCommentId) &&
    [payload.commentId, payload.wakeCommentId, context.sourceCommentId, context.commentId, context.wakeCommentId]
      .every(value => value == null || value === payload.sourceCommentId);
}

function committedQuestionFallback(wake: IssueQueueWake, issueId: string, id: string) {
  return and(eq(issueQuestionResponseDeliveries.companyId, wake.companyId),
    eq(issueQuestionResponseDeliveries.issueId, issueId), eq(issueQuestionResponseDeliveries.interactionId, id),
    eq(issueQuestionResponseDeliveries.correlationId, `question-response:${id}`),
    eq(issueQuestionResponseDeliveries.status, "fallback_queued"), eq(issueQuestionResponseDeliveries.deliveryMode, "wake_fallback"));
}

async function readStandaloneQuestionResponse(executor: IssueQueueDb, issue: AutomaticSteeringIssue, wake: IssueQueueWake, id: string) {
  if (issue.assigneeAgentId !== wake.agentId || wake.requestedByActorType !== "user" || !isStandaloneQuestionResponse(wake, id)) return null;
  const [saved] = await executor.select({ interaction: issueThreadInteractions }).from(issueThreadInteractions)
    .innerJoin(issueQuestionResponseDeliveries, committedQuestionFallback(wake, issue.id, id))
    .where(and(eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.companyId, issue.companyId),
      eq(issueThreadInteractions.issueId, issue.id), eq(issueThreadInteractions.createdByAgentId, wake.agentId),
      eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"),
      sql`${issueQuestionResponseDeliveries.sourceRunId} is not distinct from ${issueThreadInteractions.sourceRunId}`)).limit(1);
  if (!saved || wake.payload?.sourceRunId !== saved.interaction.sourceRunId) return null;
  const answer = projectHumanInteractionResponse(saved.interaction);
  return answer && answer.resolvedByUserId === wake.requestedByActorId ? { interaction: saved.interaction, answer } : null;
}

const unresolvedAnswerReservation = Symbol("unresolvedAnswerReservation");

/** The receiving agent's adapter and runtime configuration, which carry its own chat delivery default. */
async function readChatDeliveryAgent(executor: IssueQueueDb, companyId: string, agentId: string | null | undefined) {
  if (!agentId) return null;
  const [agent] = await executor.select({ adapterType: agents.adapterType, runtimeConfig: agents.runtimeConfig }).from(agents)
    .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId))).limit(1);
  return agent ?? null;
}

async function automaticAnswerDisposition(executor: IssueQueueDb, issue: AutomaticSteeringIssue, run: AutomaticSteeringRun,
  wake: IssueQueueWake, id: string, receiver: ChatDeliveryAgent): Promise<string | typeof unresolvedAnswerReservation | null> {
  const context = parseObject(run.contextSnapshot);
  const wakeContext = parseObject(wake.payload?._paperclipWakeContext);
  const result = parseObject(run.resultJson);
  // A chat's card answer goes as the chat's next turn (chatAnswerGoesAsNextTurn); the person's messages saved behind it are still steered (the search goes on past it).
  if (chatAnswerGoesAsNextTurn(issue, wake) ||
      !chatMessageSteers({ agent: receiver, inChat: Boolean(issue.conversationAgentId), source: "person" }) ||
      run.runtimeMode !== "native" || !run.runnerInstanceId || !run.nativeSessionId || issue.executionRunId !== run.id ||
      issue.status === "done" || issue.status === "cancelled" || agentRunWritesRevoked(run) || result.personStop ||
      parseObject(parseObject(result.queuedSteeringAcknowledgements)[id]).status === "acknowledged" ||
      context.interactionId === id || parseObject(context.paperclipWake).interactionId === id ||
      String(context.source ?? "").startsWith("chat:") || context.source === "external_chat.interaction.resolve" ||
      context.externalChatContinuation === true || context.paperclipExternalChatQuestionResponse ||
      deferredWakeIsChatRequest(wake.payload) || wake.payload?.forceFreshSession === true ||
      Object.keys(parseObject(wake.payload?.executionWait)).length > 0 ||
      !isAutomaticSteeringWake(wake.reason, wakeContext, wake.source)) return null;

  const saved = await readStandaloneQuestionResponse(executor, issue, wake, id);
  if (!saved) return null;
  const activeTurnId = await readActiveNativeTurn(executor, issue.companyId, run.id);
  if (!activeTurnId) return null;
  const response = await readQueuedInteractionResponse(executor as Db, issue.companyId, issue.id, wake.payload);
  if (!response) return null;
  const { answer } = saved;
  const reservation = parseObject(parseObject(wake.payload?.queuedSteeringReservations)[id]);
  if (reservation.queueId) {
    if (reservation.queueId !== wake.id || reservation.targetRunId !== run.id || reservation.expectedTurnId !== activeTurnId ||
        reservation.commentUpdatedAt !== response.comment.updatedAt.toISOString() ||
        reservation.messageDigest !== steeringMessageDigest(response.comment.body)) return null;
    // Until this exact send is resolved, do not resend it or let later automatic input pass it.
    if (!await storedSteeringAcknowledgement(executor, { companyId: issue.companyId, runId: run.id, messageId: id }, activeTurnId)) {
      return unresolvedAnswerReservation;
    }
  }

  const runEvents = and(eq(heartbeatRunEvents.companyId, issue.companyId), eq(heartbeatRunEvents.agentId, wake.agentId),
    eq(heartbeatRunEvents.runId, run.id));
  const [read] = await executor.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.id, id),
      eq(issueThreadInteractions.companyId, issue.companyId), eq(issueThreadInteractions.issueId, issue.id),
      sql`date_trunc('milliseconds', ${issueThreadInteractions.updatedAt}) = ${response.comment.updatedAt.toISOString()}::timestamptz`))
    .where(and(runEvents, eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT),
      sql`(${heartbeatRunEvents.payload} = jsonb_build_object('issueId', ${issue.id}::text, 'interactionId', ${id}::text,
        'status', 'answered', 'resolvedAt', ${answer.resolvedAt}::text, 'resultSha256', ${resultRevisionSql(sql`${issueThreadInteractions.result}`)})
        or ${heartbeatRunEvents.payload} = jsonb_build_object('issueId', ${issue.id}::text, 'interactionId', ${id}::text,
        'status', 'answered', 'resolvedAt', ${answer.resolvedAt}::text, 'result', ${issueThreadInteractions.result}))`)).limit(1);
  if (read) return null;

  const [opening, earlier] = await executor.select({ at: heartbeatRunEvents.createdAt,
    header: sql<string | null>`left(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,text}', 80)`,
  }).from(heartbeatRunEvents).where(and(runEvents, eq(heartbeatRunEvents.eventType, "turn.submitted"),
    isNotNull(heartbeatRunEvents.sourceEventId), eq(heartbeatRunEvents.sourceInstanceId, run.runnerInstanceId),
    sql`${heartbeatRunEvents.payload}->'prpEvent' @> ${JSON.stringify({ sourceKind: "runner", runId: run.id,
      normalizedSessionId: run.nativeSessionId })}::jsonb`)).orderBy(desc(heartbeatRunEvents.seq)).limit(2);
  if (!opening) return null;
  const branch = opening.header?.startsWith('{"schema":"paperclip.native-continuation.v1"') ? "resume"
    : opening.header?.startsWith('{"schema":"paperclip.native-model-envelope.v3"') ? "bootstrap" : null;
  const witnesses = parseObject(parseObject(run.runnerProfileJson).nativeOpeningHumanResponses);
  const witness = branch && witnesses[branch];
  if (Object.hasOwn(parseObject(witness), id) || (earlier && Object.values(witnesses).some(value => Object.hasOwn(parseObject(value), id)))) return null;
  return (branch && witness != null) || opening.at.getTime() < Date.parse(answer.resolvedAt) ? answer.resolvedByUserId : null;
}

/** A message saved while a pause was in force. */
function pauseSaved(wake: typeof agentWakeupRequests.$inferSelect) {
  const wait = parseObject(wake.payload?.executionWait);
  return wait.savedAtPauseStop === true || wait.trigger === "pause_lifted";
}

type ReportWake = Pick<IssueQueueWake, "payload"> & Partial<Pick<IssueQueueWake, "requestedByActorType" | "requestedByActorId">>;

/** A finished task's report takes into its live turn only what its first turn would take (first-turn-queued-input.ts):
 * the chat person's own message of the chat's current session. Anything else waits for a turn of its own. Without a
 * requester the question is about the chat person's next message. */
async function reportTurnRefuses(executor: IssueQueueDb, run: Pick<IssueQueueRun, "id" | "contextSnapshot">, wake: ReportWake) {
  if (run.contextSnapshot?.wakeReason !== "chat_task_completed") return false;
  const [row] = await executor.select({ agentId: heartbeatRuns.agentId, responsibleUserId: heartbeatRuns.responsibleUserId,
    conversationAgentId: issues.conversationAgentId, conversationUserId: issues.conversationUserId,
    conversationSessionGeneration: issues.conversationSessionGeneration,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId),
    sql`${issues.id}::text = ${heartbeatRuns.contextSnapshot}->>'issueId'`)).where(eq(heartbeatRuns.id, run.id));
  return !row || !chatReportRunTakesPersonMessage(wake.requestedByActorType === undefined
    ? { requestedByActorType: "user", requestedByActorId: row.conversationUserId }
    : { requestedByActorType: wake.requestedByActorType, requestedByActorId: wake.requestedByActorId ?? null },
    { agentId: row.agentId, responsibleUserId: row.responsibleUserId, contextSnapshot: run.contextSnapshot }, row);
}

/** Why a later message is held from this run, so that the release drain takes it: a report run takes only its own chat
 * person's message (reportTurnRefuses), and an opening of several messages lets it in only when one reply can
 * be shown to cover them all (severalMessageOpening). A failed read holds it. */
async function heldFromRun(executor: IssueQueueDb, run: Pick<IssueQueueRun, "id" | "companyId" | "driverKind" | "contextSnapshot">,
  wake: ReportWake) {
  // Parked input has no independent turn. Interaction responses have their own delivery contract.
  if (wake.payload?.preDispatchInputOnly === true || isInteractionWake(wake)) return null;
  if (await reportTurnRefuses(executor, run, wake).catch(() => true)) return "The agent is reporting a finished task.";
  const several = await severalMessageOpening(executor, run).catch(() => ({ name: null }));
  return several && !several.name ? "The agent is answering a batch of messages." : null;
}

/** Lower the line only for ordinary, untouched receipts of the same person, including the one that opened this run, if a message did. What the queue passes over
 * holds nobody up: input kept from a failed start (preDispatchInputOnly), a message from before the person's /new, a wake-up without a message (a finished
 * task's report, a monitor, an answered card, which goes next), or a waiting message whose files the turn can't take. One whose files it can take counts as a text does. */
async function chatSteeringBoundary(executor: IssueQueueDb, issue: Pick<AutomaticSteeringIssue, "id" | "companyId">,
  activeRun: Pick<AutomaticSteeringRun, "id" | "agentId" | "createdAt" | "contextSnapshot">) {
  const w = agentWakeupRequests, c = issueComments, created = activeRun.createdAt.getTime();
  // Messages given back together share one wake-up, whether it has opened this reply or still waits: it names the last one and lists
  // all that are left. Its key is the first one's, which can be gone since: discarded, or answered after all.
  const inGroup = sql`(${w.runId} = ${activeRun.id} or (${w.status} = 'deferred_issue_execution' and ${w.payload} ? 'steeredWakeReleasedFromRun'
    and ${w.idempotencyKey} like 'conversation-comment:%')) and coalesce(${w.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? ${c.id}::text, false)`;
  const all = await executor.select({ id: c.id, at: c.createdAt, user: c.authorUserId, run: w.runId,
    filed: sql<boolean>`${w.status} = 'deferred_issue_execution' and exists (select 1 from ${issueAttachments}
      where ${issueAttachments.companyId} = ${c.companyId} and ${issueAttachments.issueCommentId} = ${c.id})`,
    changed: sql<boolean>`${c.updatedAt} <> ${c.createdAt} or ${c.chatDeliveryIntent} is not null
      or ${w.payload} ?| array['_paperclipDispatchSlot', 'queuedCommentInterrupt']`,
    ordinary: sql<boolean>`(${w.idempotencyKey} = 'conversation-comment:' || ${c.id}::text or (${inGroup})) and ${c.authorType} = 'user'
      and ${w.requestedByActorType} = 'user' and ${w.requestedByActorId} = ${c.authorUserId}
      and (${w.runId} is not null or (${inGroup}) or ${w.payload}#>'{_paperclipWakeContext,wakeCommentIds}' = jsonb_build_array(${c.id}))`,
    held: sql<boolean>`${w.status} = 'deferred_issue_execution' and ${c.createdAt} < ${activeRun.createdAt.toISOString()}::timestamptz`,
  }).from(w).leftJoin(c, and(eq(c.companyId, issue.companyId), eq(c.issueId, issue.id), isNull(c.deletedAt),
    sql`(${c.id}::text = ${w.payload}->>'commentId' or (${inGroup}))`)).where(and(eq(w.companyId, issue.companyId), eq(w.agentId, activeRun.agentId),
    sql`${w.payload}->>'issueId' = ${issue.id} and ((${w.runId} = ${activeRun.id} and ${w.idempotencyKey} like 'conversation-comment:%')
      or (${w.status} = 'deferred_issue_execution' and coalesce(${w.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb
        and case when ${c.id} is not null then ${currentConversationCommentCondition()}
          else ${w.payload} ? 'commentId' end))`)).orderBy(c.createdAt, c.id);
  const waiting = await waitingFileCommentIds(executor, issue, activeRun.id, all.flatMap(row => row.filed && row.id ? [row.id] : []));
  const rows = all.filter(row => !row.filed || !waiting.has(row.id!));
  // Several receipts of the opening can belong to this run (a delivery tried again merges into it). One that still waits would steer the opening in twice.
  // A text put aside or changed only after this reply began moves nobody else's line: the older ones still join in their order.
  const counted = rows.filter(row => !row.changed || row.held || row.run === activeRun.id), [opening] = counted;
  if (counted.some(row => row.changed)) return counted.some(row => row.held) ? Infinity : created;
  const oneOwner = !!opening?.user && counted.every(row => row.ordinary && row.user === opening.user);
  // No message opened this reply, a monitor's wake-up did: the oldest waiting text goes in first, or a later one would pass it.
  const openedWith = new Set([activeRun.contextSnapshot?.wakeCommentId, ...queuedCommentIdsFromRunContext(activeRun.contextSnapshot)].filter(Boolean));
  if (!openedWith.size) return oneOwner && opening!.at ? opening!.at.getTime() : created;
  return oneOwner && opening!.at && opening!.run === activeRun.id && openedWith.has(opening!.id) &&
    counted.every(row => row.run === activeRun.id || !openedWith.has(row.id)) ? opening!.at.getTime() : created;
}

// The messages whose files the live turn can't take, by steerableCopy's own check. Read the attachment registry
// once for the whole snapshot or head search, never one lookup per wake. Don't parse Markdown.
async function waitingFileCommentIds(executor: IssueQueueDb, issue: Pick<IssueRow, "companyId" | "id">, runId: string, ids: string[]) {
  const files = await queuedMessageFiles(executor, { companyId: issue.companyId, runId, commentIds: ids });
  return new Set(ids.filter(id => files.get(id) === null));
}

/**
 * Marks the queued entries automatic delivery will not send into the live reply (findAutomaticSteeringHead),
 * so a plain Send is not shown as joining it: one saved before the run was created or held from it (heldFromRun).
 * A person's Steer is still offered except while the run holds every message, for a file this turn can't take,
 * and for the texts waiting with it on a task.
 */
export async function markAutomaticHolds(executor: IssueQueueDb, issue: Pick<AutomaticSteeringIssue, "id" | "companyId"
  | "assigneeAgentId" | "conversationAgentId">, activeRunId: string, wake: Pick<IssueQueueWake, "payload"> | null,
  queue: Pick<IssueQueuedCommentQueue, "entries" | "steeringDisposition">) {
  // Parked input left out of the run's opening keeps its steer, so it is not held.
  if (!wake || parseObject(wake.payload).preDispatchInputOnly === true) return;
  // A queue mutation's issue context (the four queue fields a route passes) has no chat binding: read it.
  const conversationAgentId = issue.conversationAgentId !== undefined ? issue.conversationAgentId
    : await executor.select({ conversationAgentId: issues.conversationAgentId }).from(issues)
      .where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).then(rows => rows[0]?.conversationAgentId ?? null);
  if (!conversationAgentId) {
    // Keep the page's automatic countdown off for the same messages the worker leaves for the next run.
    const steers = queue.steeringDisposition === "available";
    const commentIds = queue.entries.filter(entry => !entry.source).map(entry => entry.comment.id);
    if (!steers && (queue.steeringDisposition === "unsupported" || commentIds.length < 2)) return;
    const [retry] = steers ? await executor.select({ person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, activeRunId),
      or(isNotNull(heartbeatRuns.retryOfRunId), sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' is not null`))) : [];
    const files = await waitingFileCommentIds(executor, issue, activeRunId, commentIds);
    const behind = files.size && issue.assigneeAgentId ? await taskFileFollowers(executor, {
      companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId, runId: activeRunId, commentIds,
    }, files) : null;
    for (const entry of queue.entries) {
      // While steering isn't ready, next_run keeps the existing Interrupt action.
      if (files.has(entry.comment.id) || behind?.has(entry.comment.id)) entry.automaticHold = steers ? "behind_held" : "next_run";
      else if (retry && !entry.source && entry.comment.authorUserId && entry.comment.authorUserId !== retry.person) entry.automaticHold = "next_run";
    }
    return;
  }
  const [run] = await executor.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    companyId: heartbeatRuns.companyId, driverKind: heartbeatRuns.driverKind, createdAt: heartbeatRuns.createdAt, contextSnapshot: heartbeatRuns.contextSnapshot, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, activeRunId), eq(heartbeatRuns.companyId, issue.companyId)));
  if (!run || run.status !== "running") return;
  // While the run holds, nothing more is steered (findAutomaticSteeringHead holds it and a person's Steer is refused):
  // the queue shows the next message held for its own turn and offers no Steer.
  const separate = Boolean(await heldFromRun(executor, run, wake));
  if (separate) queue.steeringDisposition = "unsupported";
  // The boundary is the run's creation (or Infinity while it holds): a message saved before it is the pre-creation backlog, and the loop below marks it, as the head search holds it. It must
  // not return here: the boundary equals the creation time, so an early return on "boundary <= creation" skipped the marking for every chat run.
  const boundary = separate ? Infinity : await chatSteeringBoundary(executor, issue, run);
  // While the turn is starting, or can't be steered at all, no Steer is offered that would have to be taken away.
  const steers = queue.steeringDisposition === "available";
  const files = await waitingFileCommentIds(executor, issue, run.id, queue.entries.filter(entry => !entry.source).map(entry => entry.comment.id));
  for (const entry of [...queue.entries].sort((left, right) => left.position - right.position)) {
    if (entry.source?.kind !== "interaction" && isAutomaticSteeringComment(entry.comment, issue.assigneeAgentId ?? "")
      && (files.has(entry.comment.id) || new Date(entry.comment.createdAt).getTime() < boundary)) entry.automaticHold = steers && files.has(entry.comment.id) ? "behind_held" : "next_run";
  }
}

/**
 * A person's Queue choice holds the message out of the reply it was sent during (its runId). Once that reply has ended,
 * the hold is spent: the message was owed to the next run, and where that run never took it (its start failed and parked
 * it, or its opening left it out) nothing else delivers it. A Queue choice that names no reply is spent once its
 * message is parked input. A fresh Queue (its reply still running), a withdrawn choice and an Interrupt keep holding.
 */
export async function queueHoldSpent(executor: Pick<Db, "select">, input: {
  companyId: string;
  intent: IssueComment["chatDeliveryIntent"];
  activeRunId: string;
  parked: boolean;
}): Promise<boolean> {
  const intent = input.intent;
  if (intent?.mode !== "queue" || intent.state !== "pending") return false;
  if (!intent.runId) return input.parked;
  if (intent.runId === input.activeRunId) return false;
  const [held] = await executor.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, intent.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  return !held || !["queued", "running", "scheduled_retry"].includes(held.status);
}

/**
 * The messages of a parked receipt that still belong to the chat's current session. A person's /new starts a new
 * session (a new generation and boundary); the opening never takes input parked before it (pendingParkedReceipts,
 * currentConversationCommentCondition), and automatic steering must not either: such a receipt is skipped, and never
 * holds newer work. A receipt parked in another generation is stale; every message must also follow the boundary.
 */
async function parkedInCurrentSession(executor: IssueQueueDb, issue: AutomaticSteeringIssue,
  wake: Pick<IssueQueueWake, "payload">, ids: string[]): Promise<Set<string>> {
  const [current] = await executor.select({ generation: issues.conversationSessionGeneration }).from(issues)
    .where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).limit(1);
  const parkedIn = parseObject(wake.payload?._paperclipWakeContext).conversationSessionGeneration;
  if (!current || (parkedIn !== undefined && parkedIn !== current.generation)) return new Set();
  const rows = ids.length ? await executor.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids),
    isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration), currentConversationCommentCondition(),
  )) : [];
  return new Set(rows.map(row => row.id));
}

export async function findAutomaticSteeringHead(
  executor: IssueQueueDb,
  issue: AutomaticSteeringIssue,
  activeRun: AutomaticSteeringRun,
  includeAnswers: boolean,
  mode: "automatic" | "manual" = "automatic",
  /** Messages refused before delivery during this pass stay queued for their own turn. */
  skip?: ReadonlySet<string>,
  /** A person's explicit Steer overrides an earlier Queue choice for this message. */
  target?: string,
): Promise<{ queueId: string; commentId: string; answeredByUserId?: string } | null> {
  if (!issue.assigneeAgentId || activeRun.status !== "running" || !runTargetsIssue(activeRun as IssueQueueRun, issue.id)) return null;
  // The agent's own chat default 'queue' holds every message into its chat (a person's, another agent's) from automatic
  // delivery, as a person's own Queue choice does: it runs on its own after this run. Parked input (no other route) and a
  // person's explicit Steer for this run are not held; a person's own Steer (manual) is theirs to make.
  const receiver = await readChatDeliveryAgent(executor, issue.companyId, issue.assigneeAgentId);
  const heldByDefault = mode === "automatic" && Boolean(issue.conversationAgentId) && agentChatHoldsMessages(receiver);
  const wakes = await executor.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId),
    eq(agentWakeupRequests.agentId, issue.assigneeAgentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
  )).orderBy(...wakeDispatchOrder);
  const claimed = firstTurnClaimedCommentIds(activeRun);
  // What opened this reply or joined it is in it already. An answered card's wake-up names the text it was asked about once more, and must not stand
  // before the texts written since. Only such a wake-up looks at what joined from another queue: a text that waits in a queue of its own hasn't joined from there.
  const opened = new Set([activeRun.contextSnapshot?.wakeCommentId, ...queuedCommentIdsFromRunContext(activeRun.contextSnapshot)]);
  const joined = parseObject(activeRun.resultJson?.queuedSteeringAcknowledgements);
  const isIn = (id: string, wake: IssueQueueWake) => opened.has(id) || (parseObject(joined[id]).status === "acknowledged" &&
    (isInteractionWake(wake) || parseObject(joined[id]).queueId === wake.id));
  // A chat's saved card answer closes the live turn at its next idle and runs as the next turn. Another agent's message is not steered into the turn that is to close: the reply publisher attributes only
  // a person's messages, so it waits for the next turn with the answer.
  const answerWaits = wakes.some(wake => isInteractionWake(wake) && chatAnswerGoesAsNextTurn(issue, wake));
  let chatBoundary: number | undefined;
  // Fork: a message that is answered after this turn isn't sent into it. It holds no later message.
  const turn = { ...activeRun, companyId: issue.companyId };
  const afterTurn = await messagesAnsweredAfterThisTurn(executor, turn, issue.id, wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  const files = await waitingFileCommentIds(executor, issue, activeRun.id, wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  // A task can have several deferred wakes. Only ordinary, still waiting messages take part;
  // parked input has no next run of its own, and an interaction's source isn't a waiting message.
  const behind = files.size && !issue.conversationAgentId ? await taskFileFollowers(executor, {
    companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId, runId: activeRun.id,
    commentIds: wakes.filter(wake => !isInteractionWake(wake) && wake.payload?.preDispatchInputOnly !== true &&
      isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source))
      .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(id => !claimed.has(id) && !skip?.has(id)),
  }, files) : null;
  const steerAnswers = includeAnswers;
  if (steerAnswers && !issue.conversationAgentId && await findPendingManualSteer(executor, issue, activeRun, wakes)) return null;
  for (const wake of wakes) {
    // A Stop projection never steers by itself. Its author's next eligible
    // Send can carry it, including in an Agent Chat.
    if (isPersonStopHeldAnswer(wake.payload)) continue;
    // The message that an answer names is the one its card came from. A turn has read it: it never waits, and holds nobody up.
    if (isInteractionWake(wake)) {
      const id = steerAnswers ? queuedInteractionId(wake.payload) : null;
      if (id && !claimed.has(id) && !skip?.has(id)) {
        const disposition = await automaticAnswerDisposition(executor, issue, activeRun, wake, id, receiver);
        if (disposition === unresolvedAnswerReservation) return null;
        if (disposition && await answeredAfterThisTurn(executor, turn, issue.id, disposition)) continue; // Fork
        if (disposition) return { queueId: wake.id, commentId: id, answeredByUserId: disposition };
      }
      continue;
    }
    const ids = queuedCommentIdsFromWakePayload(wake.payload).filter(id => !claimed.has(id) && !isIn(id, wake) && !skip?.has(id));
    if (!ids.length) continue;
    const comments = await executor.select().from(issueComments).where(and(
      eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
      inArray(issueComments.id, ids), isNull(issueComments.deletedAt),
    ));
    const byId = new Map(comments.map(comment => [comment.id, comment]));
    const ordered = ids.flatMap(id => byId.has(id) ? [byId.get(id)!] : []);
    if (ordered.some(comment => isConversationReset(comment.body))) return null;
    // A message saved at a Pause, or in a chat any message already saved when this run was created, is not
    // steered into it: that run answers the message that woke it (after a Resume, the one the Pause stopped),
    // and one reply would count for both. The creation times hold where a later write or recovery drops the
    // Pause's marks. A chat message saved after the run was created IS steered into its first turn (the hold until
    // the run's first reply is removed): the steered text carries a note that names the opening still unanswered
    // (queued-comment-steering.ts), and a run that holds is not steered into (heldFromRun).
    // A Pause still blocks the queue. Unmarked parked input left out of this
    // run's opening has no such route (the drain skips it), so it keeps its steer; parked input never holds the queue.
    const parked = wake.payload?.preDispatchInputOnly === true;
    // Parked input from before a person's /new is not this session's: skipped, never holding newer work.
    const parkedCurrent = parked && issue.conversationAgentId
      ? await parkedInCurrentSession(executor, issue, wake, ordered.map(comment => comment.id)) : null;
    if (parkedCurrent && parkedCurrent.size === 0) continue;
    if (issue.conversationAgentId && await heldFromRun(executor, activeRun, wake)) return null;
    if (issue.conversationAgentId && chatBoundary === undefined) chatBoundary = mode === "manual"
      ? activeRun.createdAt.getTime() : await chatSteeringBoundary(executor, issue, activeRun);
    if (pauseSaved(wake)) {
      if (wake.requestedByActorType === "user" && !parked) return null;
      continue;
    }
    const heldForOwnRun = new Set(!parked && issue.conversationAgentId ? ordered.filter(comment =>
      isAutomaticSteeringComment(comment, issue.assigneeAgentId ?? "") && comment.createdAt.getTime() < chatBoundary!).map(comment => comment.id) : []);
    if (!isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)) continue;
    if (ordered.some(comment => comment.chatDeliveryIntent?.state === "pending" &&
      comment.chatDeliveryIntent.mode === "interrupt" && comment.chatDeliveryIntent.runId === activeRun.id)) return null;
    if (wake.payload?.queuedCommentInterrupt) return null;
    const exempt = parked || wakeCarriesExplicitSteer(wake.payload, activeRun.id);
    for (const comment of ordered) {
      // Check the wake's reset, pause and interrupt barriers before skipping held messages.
      if (files.has(comment.id) || heldForOwnRun.has(comment.id) || afterTurn.has(comment.id) || (!parked && behind?.has(comment.id))) continue;
      // Admission left this task message for its own author. Starting the retry or finishing a tool
      // must not steer it back in. A deliberate Steer and parked input still have their usual routes.
      if (mode === "automatic" && !issue.conversationAgentId && !parked && comment.authorUserId &&
          (activeRun.retryOfRunId || activeRun.contextSnapshot?.retryOfRunId || activeRun.contextSnapshot?.taskRetryRequestId)
          && comment.authorUserId !== activeRun.responsibleUserId) continue;
      if (answerWaits && comment.authorAgentId) continue;
      if (!isAutomaticSteeringComment(comment, issue.assigneeAgentId)) continue;
      if (parkedCurrent && !parkedCurrent.has(comment.id)) continue;
      const intent = comment.chatDeliveryIntent;
      if (intent?.mode === "interrupt") continue;
      if (intent?.mode === "queue" && comment.id !== target &&
        !await queueHoldSpent(executor, { companyId: issue.companyId, intent, activeRunId: activeRun.id, parked })) continue;
      if (heldByDefault && !exempt) continue;
      return { queueId: wake.id, commentId: comment.id };
    }
  }
  return null;
}

/**
 * Ours: whether a person's text-only chat Send, with Steer chosen now, would be sent into the live reply. The page offers
 * Steer only when this is true. It takes the Send's own checks, from the same functions: the delivery hold the Send's
 * delivery applies (conversationDeliveryBlock: a paused agent, a broken reporting chain, a reached daily limit), a paused
 * chat, and, from the queue's selection (findAutomaticSteeringHead), a run that holds
 * (heldFromRun), the first reply the run owes (chatSteeringBoundary), a queued /new and a pending Interrupt;
 * then the live session's steering capability, as the queue read probes it. A Send whose files the
 * live turn can't take, or a transient refusal at the send (no active turn yet, a registry read), leaves the
 * message queued: neither is part of this answer.
 */
export async function sendWouldSteer(executor: IssueQueueDb, issue: Pick<IssueRow, "id" | "companyId">): Promise<boolean> {
  const [current] = await executor.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    assigneeAgentId: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId, executionRunId: issues.executionRunId, run: heartbeatRuns })
    .from(issues).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issues.executionRunId), eq(heartbeatRuns.companyId, issues.companyId)))
    .where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId))).limit(1);
  if (!current?.conversationAgentId || !current.assigneeAgentId || !current.executionRunId) return false;
  const run = current.run;
  if (!run || run.status !== "running" || run.runtimeMode !== "native" || !runTargetsIssue(run, current.id)) return false;
  if (!chatManualSteeringAllowed({ agent: await readChatDeliveryAgent(executor, current.companyId, current.assigneeAgentId), inChat: true })) {
    return false;
  }
  if (await issueTreeControlService(executor as Db).getActivePauseHoldGate(current.companyId, current.id)) return false;
  if (await conversationDeliveryBlock(executor as Db, current)) return false;
  // The new message's own wake would be an ordinary comment wake.
  if (await heldFromRun(executor, run, { payload: {} })) return false;
  if (await chatSteeringBoundary(executor, current, run) > Date.now()) return false;
  const wakes = await executor.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, current.companyId), eq(agentWakeupRequests.agentId, current.assigneeAgentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${current.id}`));
  if (wakes.some(wake => wake.payload?.queuedCommentInterrupt)) return false;
  const queuedIds = wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload));
  if (queuedIds.length) {
    const queued = await executor.select({ body: issueComments.body, intent: issueComments.chatDeliveryIntent }).from(issueComments)
      .where(and(eq(issueComments.companyId, current.companyId), eq(issueComments.issueId, current.id),
        inArray(issueComments.id, queuedIds), isNull(issueComments.deletedAt)));
    if (queued.some(comment => isConversationReset(comment.body) || (comment.intent?.state === "pending"
      && comment.intent.mode === "interrupt" && comment.intent.runId === run.id))) return false;
  }
  const disposition = await getNativeSessionSteeringState(run.id)
    .then(({ disposition }) => disposition === "temporarily_unavailable" && crossProcessWorkEnabled()
      ? readRemoteSteeringDisposition(executor, current.companyId, run.id) : disposition)
    .catch(() => "temporarily_unavailable" as const);
  return disposition !== "unsupported";
}

async function queueCommentsForWake(
  executor: IssueQueueDb,
  issueId: string,
  wake: Pick<IssueQueueWake, "companyId" | "payload"> | null,
  response: QueuedInteractionResponse | null,
) {
  if (wake && queuedInteractionId(wake.payload)) return response && !response.toolActionOutcome ? [response.comment] : [];
  const ids = queuedCommentIdsFromWakePayload(wake?.payload);
  if (ids.length === 0) return [];
  const rows = await executor
    .select()
    .from(issueComments)
    .where(
      and(eq(issueComments.issueId, issueId), inArray(issueComments.id, ids)),
    );
  const byId = new Map(rows.map((row) => [row.id, row]));
  return ids.flatMap((id) => {
    const row = byId.get(id);
    return row && !row.deletedAt ? [{ ...row, authorType: row.authorType ?? (row.authorAgentId ? "agent" as const : "user" as const) }] : [];
  });
}

/** Release an idle hold for deferred work that cannot be person-message steering.
 * Keep every wake untouched: ordinary terminal cleanup/admission delivers it. */
export async function closeConversationResetHold(executor: Db, scope: { companyId: string; issueId: string }): Promise<boolean> {
  const [current] = await executor.select({ issue: issues, runId: heartbeatRuns.id }).from(issues)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issues.executionRunId),
      eq(heartbeatRuns.companyId, issues.companyId), eq(heartbeatRuns.agentId, issues.conversationAgentId),
      eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.runtimeMode, "native")))
    .where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId))).limit(1);
  if (!current?.issue.conversationAgentId || current.issue.conversationState !== "active") return false;
  // The board snapshot intentionally hides automation wakes and prefers person
  // messages over receipts. Inspect all deferred wakes so neither can mask work
  // that needs ordinary admission after this idle turn closes.
  const wakes = await executor.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, current.issue.conversationAgentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->'issueId' = to_jsonb(${scope.issueId}::text)`,
  )).orderBy(...wakeDispatchOrder);
  for (const wake of wakes) {
    if (queuedInteractionId(wake.payload)) return closeHeldNativeTurn(current.runId);
    const comments = await queueCommentsForWake(executor, scope.issueId, wake, null);
    const head = comments[0];
    if (head && isAutomaticSteeringComment(head, current.issue.conversationAgentId) &&
        isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)) {
      if (!head.authorAgentId) continue;
    }
    return closeHeldNativeTurn(current.runId);
  }
  return false;
}
type ActiveIssueRunSnapshot = Pick<
  IssueQueueRun,
  "id" | "status" | "runtimeMode" | "runtimeModeResolvedAt" | "runnerProfileJson" | "contextSnapshot"
> & Partial<Pick<IssueQueueRun, "resultJson">>;

export async function readBoardQueuedComments(input: {
  executor: IssueQueueDb;
  issue: ChatDispatchIssue;
  activeRun?: ActiveIssueRunSnapshot | null;
  resolveActiveRun?: () => Promise<ActiveIssueRunSnapshot | null>;
  actor: QueuedCommentActor;
  queueState?: IssueQueueState | null;
  steeringDisposition?: IssueQueuedCommentQueue["steeringDisposition"];
}): Promise<IssueQueuedCommentQueue> {
  // The active run, read at most once: given, or resolved lazily (upstream) when a queue needs it.
  let lazyActiveRun: Promise<ActiveIssueRunSnapshot | null> | undefined;
  const readActiveRun = () => input.activeRun !== undefined ? Promise.resolve(input.activeRun)
    : (lazyActiveRun ??= input.resolveActiveRun ? input.resolveActiveRun() : Promise.resolve(null));
  let queueState =
    input.queueState === undefined
      ? await findQueuedCommentWake(input.executor, input.issue, firstTurnClaimedCommentIds(input.activeRun), input.activeRun?.status === "running")
      : input.queueState;
  // Ours: the wake search skips the messages the active run's first turn already took. Read lazily, that run is
  // known only once a wake is found (no wake without those claims means none with them); search again with them.
  if (input.queueState === undefined && input.activeRun === undefined && input.resolveActiveRun && queueState) {
    const claimed = firstTurnClaimedCommentIds(await readActiveRun());
    if (claimed.size > 0) queueState = await findQueuedCommentWake(input.executor, input.issue, claimed);
  }
  // A task without an agent has no wake queue. Its delivery record still
  // projects the same immutable card; never use this view for mutations.
  if (!queueState && input.queueState === undefined) {
    const saved = await answerCustody.savedAnswer(input.executor, { companyId: input.issue.companyId, issueId: input.issue.id });
    if (saved) queueState = { state: "deferred", queueRun: null, wake: { id: saved.id, companyId: input.issue.companyId,
      agentId: input.issue.assigneeAgentId ?? "", status: "deferred_issue_execution", runId: null, reason: "issue_commented",
      requestedByActorId: saved.userId, requestedByActorType: "user", payload: saved.payload } };
  }
  const wake = queueState?.wake ?? null;
  // Read an interaction receipt once per snapshot.
  const response = wake && queuedInteractionId(wake.payload)
    ? queueState?.response !== undefined
      ? queueState.response
      : await readQueuedInteractionResponse(input.executor as Db, input.issue.companyId, input.issue.id, wake.payload)
    : null;
  // Only deferred queues ever inspect the active run; resolve it lazily and in
  // parallel with loading queued comments so empty/queued reads skip it completely.
  const activeRunPromise =
    queueState?.state === "deferred"
      ? readActiveRun()
      : Promise.resolve(input.activeRun ?? null);
  const [activeRun, rawComments] = await Promise.all([
    activeRunPromise,
    queueCommentsForWake(input.executor, input.issue.id, wake, response),
  ]);
  // Messages the active run took into its first turn are no longer queued.
  const claimedByFirstTurn = queueState?.state === "deferred" ? firstTurnClaimedCommentIds(activeRun) : new Set<string>();
  const candidateGroup = input.queueState === undefined && queueState?.state === "deferred"
    ? await readChatDispatchGroup(input.executor, input.issue) : null;
  const group = candidateGroup?.queueId === wake?.id ? candidateGroup : null;
  const comments: IssueComment[] = group ? group.members.map(({ comment }) => ({ ...comment, authorType: "user" }))
    : rawComments.filter((comment) => !claimedByFirstTurn.has(comment.id));
  const hasPersistedRuntimeMode =
    queueState?.state === "queued"
      ? queueState.queueRun?.runtimeMode != null
      : queueState?.state === "deferred"
        ? activeRun?.runtimeMode != null
        : false;
  // A chat needs the delivery default even when the run already names its protocol.
  const assignedAgent = input.issue.conversationAgentId || (queueState && comments.length && !hasPersistedRuntimeMode)
    ? await readChatDeliveryAgent(input.executor, input.issue.companyId, input.issue.assigneeAgentId)
    : null;
  const steering = decideQueuedCommentQueueSteering({
    state: queueState?.state ?? null,
    queueRunRuntimeMode: queueState?.state === "queued" ? queueState.queueRun?.runtimeMode ?? null : null,
    activeRun,
    assignedAgentAdapterType: assignedAgent?.adapterType ?? null,
    queuedCommentCount: comments.length,
  });
  const steeringDisposition: IssueQueuedCommentQueue["steeringDisposition"] =
    input.issue.conversationAgentId && (!chatManualSteeringAllowed({ agent: assignedAgent, inChat: true })
      || comments.some(({ body }) => isConversationReset(body)))
      ? "unsupported" : steering.kind !== "probe"
      ? steering.kind
      : input.steeringDisposition
        ?? (await getSteerableSessionDisposition(input.executor as Db, {
          executor: input.executor,
          companyId: input.issue.companyId,
          runId: steering.steeringRunId,
        }).then((disposition) => disposition === "temporarily_unavailable" && crossProcessWorkEnabled()
          ? readRemoteSteeringDisposition(input.executor, input.issue.companyId, steering.steeringRunId)
          : disposition)
          .catch(() => "temporarily_unavailable" as const));
  const wait = queueState?.state === "deferred" ? parseObject(parseObject(wake?.payload).executionWait) : {};
  // The user's Interrupt click is delivering these messages. Its stopped run
  // settling is not something to read about under the composer; the task
  // notice owns any wait that needs the user.
  const interruptHandoff = queueState?.state === "deferred" && parseObject(wake?.payload).queuedCommentInterrupt != null;
  const queue = buildQueuedCommentQueueSnapshot({
    issueId: input.issue.id,
    executionWait: interruptHandoff ? QUEUED_INTERRUPT_HANDOFF_WAIT
      : typeof wait.reason === "string" && typeof wait.message === "string"
        ? { reason: wait.reason, message: wait.message } : null,
    queueId: wake?.id ?? null,
    state: queueState?.state ?? null,
    activeRunId: activeRun?.id ?? null,
    protocol: steering.protocol,
    steeringDisposition,
    comments,
    actorType: input.actor.actorType,
    actorId: input.actor.actorId,
  });
  if (group) queue.revision = group.revision;
  // Fork: a chat's queue names the messages behind its head too, so that a page opened now still shows them as waiting.
  if (input.queueState === undefined && queueState) {
    const waitingCommentIds = await readChatWaitingCommentIds(input.executor, input.issue, comments.map(({ id }) => id), claimedByFirstTurn);
    if (waitingCommentIds) queue.waitingCommentIds = waitingCommentIds;
  }
  if (queueState?.state === "deferred" && activeRun?.status === "running") {
    await markAutomaticHolds(input.executor, input.issue, activeRun.id, wake, queue);
    await markAnsweredAfterTurn(input.executor, input.issue, activeRun.id, queue);
  }
  if (wake && queuedInteractionId(wake.payload)) {
    // A chat's card answer goes as the chat's next turn (a person's own Steer included): the tray does not offer it.
    if (response?.source.requiresFreshSession || isPersonStopHeldAnswer(wake.payload)
        || chatAnswerGoesAsNextTurn(input.issue, wake)) queue.steeringDisposition = "unsupported";
    const entry = response && comments.some(comment => comment.id === response.comment.id) ? queuedInteractionEntry(response, input.actor) : null;
    // An agent's read withholds an answer the person's Stop held until a turn takes it, as its prompt does.
    const withheld = entry && input.actor.actorType === "agent"
      && (await heldAnswerIds(input.executor, { companyId: input.issue.companyId, issueId: input.issue.id })).has(entry.comment.id);
    queue.entries = !entry ? [] : withheld ? [{ ...entry, comment: { ...entry.comment, body: HELD_ANSWER_PLACEHOLDER } }] : [entry];
  } else if (wake && queueState?.state === "deferred" && activeRun?.status === "running") {
    // A starting run (a booting sandbox, say) cannot be steered yet, but its
    // first turn takes these messages. The view shows them as sent.
    const firstTurnCommentIds = await firstTurnQueuedCommentIds(input.executor, {
      companyId: input.issue.companyId, issueId: input.issue.id, runId: activeRun.id, wake,
    });
    if (firstTurnCommentIds.length > 0) queue.firstTurnCommentIds = firstTurnCommentIds;
    const intents = manualSteers(wake?.payload);
    const targetRunId = activeRun.id;
    const turnId = intents.length ? await readActiveNativeTurn(input.executor, input.issue.companyId, targetRunId) : null;
    if (turnId) for (const entry of queue.entries) {
      if (intents.some(intent => pendingManualSteer(intent, targetRunId, turnId, entry.comment))) entry.steeringPending = true;
    }
  }
  return queue;
}

type BoardQueueTarget = Pick<SteerQueuedCommentInput, "actor" | "issue" | "queueId"> & {
  tx: IssueQueueTx;
  targetRunId?: string;
  allowStoppedTarget?: boolean;
  revision?: string;
  commentId?: string;
};

export async function lockBoardQueuedComments(input: BoardQueueTarget) {
  const { issue, wake, group } = await lockBoardQueueRows(input);
  const locked = await readLockedBoardQueue({ ...input, issue }, wake);
  if (group) Object.assign(locked.queue, { queueId: group.queueId, revision: group.revision });
  return locked;
}

async function lockBoardQueueRows(input: BoardQueueTarget) {
  const [currentIssue] = await input.tx
    .select()
    .from(issues)
    .where(
      and(
        eq(issues.id, input.issue.id),
        eq(issues.companyId, input.issue.companyId),
      ),
    )
    .for("no key update");
  if (!currentIssue) throw new QueuedCommentMutationError("queued_comment_issue_not_found", "Issue not found");
  if (input.revision && isChatDispatchRevision(input.revision)) {
    const group = await lockChatDispatchGroup(input.tx, currentIssue, { ...input, revision: input.revision });
    const member = input.commentId === undefined
      ? group.members[0]
      : group.members.find(({ comment }) => comment.id === input.commentId);
    if (!member) throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
    return { issue: currentIssue, wake: member.wake, group };
  }
  const wake = await input.tx
    .select()
    .from(agentWakeupRequests)
    .where(
      and(
        eq(agentWakeupRequests.id, input.queueId),
        eq(agentWakeupRequests.companyId, input.issue.companyId),
        currentIssue.assigneeAgentId
          ? eq(agentWakeupRequests.agentId, currentIssue.assigneeAgentId)
          : undefined,
      ),
    )
    .for("update")
    .limit(1)
    .then((rows) => rows[0] ?? null);
  return { issue: currentIssue, wake };
}

function runTargetsIssue(run: IssueQueueRun, issueId: string) {
  const context = parseObject(run.contextSnapshot);
  return context.issueId === issueId || context.taskId === issueId;
}

async function readLockedBoardQueue(
  input: BoardQueueTarget & { issue: IssueRow },
  wake: IssueQueueWake | null,
  /** Steer reads the scoped run without locking it; Interrupt still uses its existing run lock. */
  steeringRun?: IssueQueueRun | null,
) {
  if (
    !wake || isPersonStopHeldAnswer(wake.payload) ||
    parseObject(wake.payload).issueId !== input.issue.id ||
    (queuedCommentIdsFromWakePayload(wake.payload).length === 0 && !queuedInteractionId(wake.payload)) ||
    // A tool action's outcome is never a message to steer, interrupt or discard.
    (queuedInteractionId(wake.payload) &&
      (await readQueuedInteractionResponse(input.tx as unknown as Db, input.issue.companyId, input.issue.id, wake.payload))
        ?.toolActionOutcome)
  ) {
    throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
  }

  let state: IssueQueueState["state"];
  let queueRun: IssueQueueRun | null = null;
  if (wake.status === "deferred_issue_execution") {
    state = "deferred";
  } else if (wake.status === "queued" && wake.runId) {
    queueRun = await input.tx
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, wake.runId),
          eq(heartbeatRuns.companyId, input.issue.companyId),
          eq(heartbeatRuns.agentId, wake.agentId),
          eq(heartbeatRuns.wakeupRequestId, wake.id),
        ),
      )
      .for("update")
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (!queueRun || queueRun.status !== "queued") {
      throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
    }
    state = "queued";
  } else if (
    wake.status === "claimed" ||
    wake.status === "running" ||
    (wake.runId && (wake.status === "succeeded" || wake.status === "failed"))
  ) {
    throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
  } else {
    throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
  }

  const activeRunId = state === "deferred" ? (input.targetRunId ?? input.issue.executionRunId) : null;
  const activeRun = steeringRun !== undefined
    ? activeRunId && steeringRun?.status === "running" ? steeringRun : null
    : activeRunId
      ? await input.tx.select({
          ...getTableColumns(heartbeatRuns),
          otherQuotaAuthor: quotaInputHasOtherAuthor(input.issue.companyId, input.issue.id, heartbeatRuns.responsibleUserId),
        }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, activeRunId), eq(heartbeatRuns.companyId, input.issue.companyId),
          input.allowStoppedTarget ? undefined : eq(heartbeatRuns.status, "running"),
        )).for("update").limit(1).then(rows => rows[0] ?? null)
      : null;
  if (input.targetRunId && (!activeRun || !runTargetsIssue(activeRun, input.issue.id))) {
    throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stale run");
  }
  const queueState = { wake, state, queueRun } satisfies IssueQueueState;
  const queue = await readBoardQueuedComments({
    executor: input.tx,
    issue: input.issue,
    activeRun,
    actor: input.actor,
    queueState,
    steeringDisposition:
      activeRun?.runtimeMode === "native"
        ? "temporarily_unavailable"
        : "unsupported",
  });
  return { activeRun, wake, queueRun, state, queue, queueState };
}

type LockedSteeringTarget = QueuedCommentSteeringTransaction<RunIdentityContext>;

async function assertSteeringAccess(tx: IssueQueueTx, issue: IssueRow, authority: SteeringAuthority) {
  const deny = () => new QueuedCommentMutationForbiddenError("You no longer have access to steer this run.");
  if (authority.source === "local_implicit" && loadConfig().deploymentMode !== "local_trusted") throw deny();
  let ignoreInstanceAdmin = false;
  if (authority.source === "board_key") {
    if (!authority.keyId) throw deny();
    const [key] = await tx.select().from(boardApiKeys).where(and(eq(boardApiKeys.id, authority.keyId),
      eq(boardApiKeys.userId, authority.userId), isNull(boardApiKeys.revokedAt)));
    if (!key || (key.expiresAt && key.expiresAt <= new Date()) || (key.companyId && key.companyId !== issue.companyId)) throw deny();
    ignoreInstanceAdmin = Boolean(key.companyId || key.lockedProfile || key.scopes);
  }
  const scope = { issueId: issue.id, projectId: issue.projectId, parentIssueId: issue.parentId,
    assigneeAgentId: issue.assigneeAgentId, assigneeUserId: issue.assigneeUserId };
  const access = accessService(tx as unknown as Db);
  const actor = { type: "board" as const, userId: authority.userId, source: authority.source, ignoreInstanceAdmin };
  const company = await access.decide({ actor, action: "company_scope:read", resource: { type: "company", companyId: issue.companyId } });
  if (!company.allowed) throw deny();
  const decision = await access.decide({ actor, action: "issue:comment", scope,
    resource: { type: "issue", companyId: issue.companyId, status: issue.status, ...scope } });
  if (!decision.allowed) throw deny();
}

type SteeringQueueOptions = { requireQueueHead?: boolean; includeAnswersInQueueHead?: true; automaticAnswer?: true;
  resumeManual?: PendingManualSteer; validateChatGroup?: true };

function findSteeringWake(db: Db, { issue, queueId }: SteerQueuedCommentInput) {
  return db.select({ agentId: agentWakeupRequests.agentId, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, queueId), eq(agentWakeupRequests.companyId, issue.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    )).then(([wake]) => wake);
}

async function steeringIdentityInput(db: IssueQueueDb, { issue, commentId, targetRunId }: SteerQueuedCommentInput,
  wake: Pick<IssueQueueWake, "payload"> | null | undefined): Promise<Parameters<typeof reserveSteeredIdentity>[1]> {
  const response = wake ? await readQueuedInteractionResponse(db as Db, issue.companyId, issue.id, wake.payload) : null;
  return { companyId: issue.companyId, issueId: issue.id, runId: targetRunId, messageId: commentId,
    source: response?.comment.id === commentId ? "interaction" : "comment" };
}

function recheckSteeringDelivery(db: Db, { issue, commentId, queueId }: SteerQueuedCommentInput,
  wake: Pick<IssueQueueWake, "agentId"> | undefined) {
  if (wake) return recheckQueuedCommentInteractionDelivery(db, {
    companyId: issue.companyId, issueId: issue.id, agentId: wake.agentId, commentId, queueId,
  });
}

function automaticSendPending(send: AutomaticSteeringSend) {
  return sql`${heartbeatRuns.resultJson}->'automaticSteeringSends' @> ${JSON.stringify([{
    attemptId: send.attemptId, queueId: send.queueId, commentId: send.commentId, state: "pending",
  }])}::jsonb`;
}

function automaticOwnerScope(input: SteerQueuedCommentInput, owner: NativeCommandOwner, send?: AutomaticSteeringSend) {
  return and(eq(heartbeatRuns.status, "running"),
    nativeCommandOwnerLiveCondition({ companyId: input.issue.companyId, runId: input.targetRunId, owner }),
    send ? automaticSendPending(send) : undefined);
}

export function createQueuedCommentSteeringAdapter(db: Db, options: SteeringQueueOptions & { command?: NativeSteeringCommand;
  owner?: NativeCommandOwner; noSessionRead?: true; automaticSend?: AutomaticSteeringSend;
  /** Fork: the receiver's stored receipt, after its sender gave up. The run can have ended since. */ lateReceipt?: true } = {}) {
  const { command, owner, automaticSend, automaticAnswer } = options;
  // A receipt or replay that holds the task, wake and run never asks the live session (THE RULE (d)).
  const lockedDisposition = command || options.noSessionRead ? "temporarily_unavailable" as const : undefined;
  return {
    async reserveIdentity(input) {
      const { issue, automatic } = input;
      const wake = await findSteeringWake(db, input);
      const identity = await steeringIdentityInput(db, input, wake);
      await recheckSteeringDelivery(db, input, wake);
      const guardManualPriority = !crossProcessWorkEnabled() && (automatic || options.includeAnswersInQueueHead || automaticAnswer);
      return reserveSteeredIdentity(db, identity, {
        expectedTurnId: options.resumeManual?.turnId,
        beforeReserve: guardManualPriority ? async (tx, run) => {
          const [ordinary] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.id, issue.id),
            eq(issues.companyId, issue.companyId), eq(issues.executionRunId, run.id), isNull(issues.conversationAgentId)));
          if (ordinary && await findPendingManualSteer(tx, issue, run)) {
            throw new QueuedCommentMutationError("queued_comment_order_mismatch", "An explicit Steer is waiting for this turn");
          }
        } : undefined,
      });
    },
    rejectIdentity: (identity) => rejectOwnPlace(db, identity, true),
    isDeliveryUncertain: steeringDeliveryIsUncertain,

    async withLockedTarget<T>(input: SteerQueuedCommentInput, apply: (target: LockedSteeringTarget, tx: IssueQueueTx, wake: IssueQueueWake | null) => Promise<T>) {
      const publications: ActivityPublication[] | undefined = command ? [] : undefined;
      const result = await db.transaction(async (tx) => {
        // An owner's claim or receipt locks the run's coordinator first (coordinator, issue, run).
        if (owner) await lockNativeSteeringOwner(tx, input, owner);
        const { issue, wake } = await lockBoardQueueRows({ ...input, tx, revision: undefined });
        const { companyId } = issue;
        const { targetRunId, commentId, actor } = input;
        // A spent wake can still identify a durable acknowledgement for a retry.
        const runScope = wake && parseObject(wake.payload).issueId === issue.id ? and(
          eq(heartbeatRuns.id, targetRunId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, wake.agentId),
        ) : undefined;
        const runQuery = runScope && tx.select().from(heartbeatRuns).where(runScope);
        const [candidate] = runQuery ? await (automaticAnswer ? runQuery.for("update") : runQuery) : [];
        const run = candidate && runTargetsIssue(candidate, issue.id) ? candidate : null;
        const previousAcknowledgements = parseObject(parseObject(run?.resultJson).queuedSteeringAcknowledgements);
        const target: LockedSteeringTarget = {
          previousAcknowledgement: parseObject(previousAcknowledgements[commentId]),
          readReplayQueue: () => readBoardQueuedComments({
            executor: tx, issue, actor, activeRun: run?.status === "running" ? run : null,
            ...(lockedDisposition ? { steeringDisposition: lockedDisposition } : {}),
          }),
          async readPendingQueue() {
            // The same rule at admission, for a person's Steer and an automatic send alike (chatAnswerGoesAsNextTurn).
            if (chatAnswerGoesAsNextTurn(issue, wake)) {
              throw new QueuedCommentMutationError("queued_response_requires_fresh_session",
                "This answer goes as the chat's next turn. Wait for the current reply to finish.");
            }
            const group = options.validateChatGroup && isChatDispatchRevision(input.revision)
              ? await lockChatDispatchGroup(tx, issue, input) : null;
            if (group && group.members[0].comment.id !== commentId) {
              throw new QueuedCommentMutationError("queued_comment_order_mismatch", "Older steerable input must be delivered first");
            }
            const { queue } = await readLockedBoardQueue({ ...input, tx, issue }, wake, run);
            if (group) queue.revision = group.revision;
            // Explicit Steer and routed sends must honor the same boundary as
            // automatic delivery, even if the caller saw an earlier queue.
            const held = issue.conversationAgentId && run && wake ? await heldFromRun(tx, run, wake) : null;
            if (held) {
              throw new QueuedCommentMutationError("queued_response_requires_fresh_session",
                `${held} This message stays queued for the next turn.`);
            }
            // Admission also takes this issue lock. Recheck the global FIFO
            // after locking, not just the optimistic snapshot: a concurrent
            // older person wake must not be overtaken by automatic delivery.
            if ((options.requireQueueHead || automaticAnswer) && run?.status === "running" && wake) {
              const [comment] = !automaticAnswer && isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)
                ? await tx.select().from(issueComments).where(and(
                  eq(issueComments.id, commentId), eq(issueComments.companyId, issue.companyId),
                  eq(issueComments.issueId, issue.id), isNull(issueComments.deletedAt),
                )).limit(1) : [];
              if (automaticAnswer || (comment && isAutomaticSteeringComment(comment, issue.assigneeAgentId ?? ""))) {
                // Send's browser automation respects a saved answer; a person's explicit Steer keeps its existing priority.
                const includeAnswers = Boolean(automaticAnswer || options.includeAnswersInQueueHead ||
                  (input.automatic && !issue.conversationAgentId));
                const manualSteer = !(input.automatic || automaticAnswer);
                const first = await findAutomaticSteeringHead(tx, issue, run, includeAnswers,
                  manualSteer ? "manual" : "automatic", input.automatic ? input.skipCommentIds : undefined, manualSteer ? commentId : undefined);
                if (!first || first.queueId !== input.queueId || first.commentId !== commentId ||
                    first.answeredByUserId !== (automaticAnswer ? actor.actorId : undefined) ||
                    (automaticAnswer && actor.actorType !== "user")) {
                  throw new QueuedCommentMutationError("queued_comment_order_mismatch", "Older steerable input must be delivered first");
                }
              }
            }
            // Recheck under the queue lock against edits and later-row delivery.
            if (issue.conversationAgentId && queue.entries.some(({ comment }) => isConversationReset(comment.body))) {
              throw new QueuedCommentMutationError("queued_response_requires_fresh_session", "/new needs a new session and cannot be steered into this turn");
            }
            return queue;
          },
          async assertDeliveryAllowed() {
            if (command) {
              await assertSteeringAccess(tx, issue, command.authority);
              assertNativeSteeringSession(input);
            }
            if (options.resumeManual) await assertSteeringAccess(tx, issue, options.resumeManual.authority);
            await assertQueuedCommentInteractionDelivery(tx, {
              companyId, issueId: issue.id, agentId: run!.agentId, commentId, lock: true,
            });
          },
          deliver: (message, identity) => deliverSteeredMessage(db, {
            executor: tx, companyId, runId: targetRunId, messageId: commentId, message, identity,
          }),
          async acceptAcknowledgement({ identity, turnId, combinedOpeningId, remainingIds }) {
            if (!runScope || !wake) return null;
            // PRP event ingestion needs this row to persist its ACK. Re-read and
            // lock it now so concurrent receipts survive the result merge.
            const [acknowledgedRun] = await tx.select().from(heartbeatRuns).where(and(
              runScope, command || options.lateReceipt ? undefined : eq(heartbeatRuns.status, "running"),
            )).for("update");
            if (!acknowledgedRun || !runTargetsIssue(acknowledgedRun, issue.id)) return null;
            if (command && turnId !== command.turnId) throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering receipt targets a different turn");
            // Only this still-pending attempt, under a live owner, takes the receipt and its effects.
            if (command) {
              const pending = pendingNativeSteeringAttempt(acknowledgedRun.resultJson, command);
              if (!pending) return null;
              combinedOpeningId = pending.combinedOpeningId;
            }
            // An automatic receipt is for its own attempt only: still pending, and for the turn it was recorded for.
            if (automaticSend && (turnId !== automaticSend.turnId || !automaticSteeringSends(acknowledgedRun.resultJson).some(send =>
              send.attemptId === automaticSend.attemptId && send.state === "pending"))) return null;
            if (owner && !automaticSend) await assertNativeSteeringOwnerLive(tx, input, owner);
            const previousResult = parseObject(acknowledgedRun.resultJson);
            const result = settleAutomaticSteeringSends(command ? await acknowledgeNativeSteering(tx, previousResult, command) : previousResult,
              input.queueId, commentId);
            if (!command) {
              const reservations = { ...parseObject(result.queuedSteeringReservations) };
              delete reservations[commentId];
              result.queuedSteeringReservations = reservations;
            }
            const providerAck = await storedSteeringAcknowledgement(tx, { companyId, runId: targetRunId, messageId: commentId }, turnId);
            combinedOpeningId ??= (await steeredOpeningInstruction(tx, { companyId, runId: targetRunId, messageId: commentId }))?.combinedOpeningId; // a replayed receipt brings none
            if (identity) await acceptSteeredIdentity(tx, identity);

            const now = new Date();
            const wakeScope = and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, companyId));
            // A steered answer's fallback wake is spent with it, so the next run never acts on it again.
            const spentQuestionResponse = remainingIds.length > 0 &&
              await readStandaloneQuestionResponse(tx, issue, wake, commentId);
            if (queuedInteractionId(wake.payload) === commentId) await answerCustody.queuedSteer(tx,
              { companyId, issueId: issue.id, agentId: wake.agentId, runId: targetRunId }, commentId, turnId);
            let nextWake: IssueQueueWake | null = null;
            if (command && (wake.status !== "deferred_issue_execution" || acknowledgedRun.status !== "running")) {
              nextWake = null;
            } else if (remainingIds.length === 0 || spentQuestionResponse) {
              await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, updatedAt: now }).where(wakeScope);
            } else {
              const reservations = { ...parseObject(wake.payload?.queuedSteeringReservations) };
              delete reservations[commentId];
              const payload = withQueuedCommentIdsInWakePayload(wake.payload, remainingIds);
              if (payload.pendingManualSteers) {
                payload.pendingManualSteers = manualSteers(payload).filter(intent => intent.commentId !== commentId);
              }
              const [updated] = await tx.update(agentWakeupRequests).set({
                payload: { ...payload, queuedSteeringReservations: reservations }, updatedAt: now,
              }).where(wakeScope).returning();
              nextWake = updated ?? wake;
            }
            const receipt = tx.update(heartbeatRuns).set({
              resultJson: {
                ...result,
                queuedSteeringAcknowledgements: {
                  ...parseObject(result.queuedSteeringAcknowledgements),
                  [commentId]: { status: "acknowledged", queueId: wake.id, turnId,
                    // Fork: when the model took it, not when that was written down: an answer saved in between covers it.
                    acknowledgedAt: (providerAck?.at ?? now).toISOString(),
                    ...(combinedOpeningId ? { combinedOpeningId } : {}), afterEventSeq: providerAck?.afterEventSeq ?? acknowledgedRun.nextEventSeq - 1 },
                },
              },
              updatedAt: now,
            }).where(and(runScope, automaticSend && owner ? automaticOwnerScope(input, owner, automaticSend) : undefined));
            if (automaticSend && owner) {
              const [written] = await receipt.returning({ id: heartbeatRuns.id });
              if (!written) throw new Error("native_steering_owner_changed");
            } else await receipt;
            if (command) await logActivity(tx as unknown as Db, {
              companyId, actorType: "user", actorId: command.authority.userId,
              action: "issue.queued_comment_steered", entityType: "issue", entityId: issue.id,
              details: { commentId, targetRunId, turnId, duplicate: false },
            }, publications);
            return readBoardQueuedComments({
              executor: tx, issue, actor, activeRun: acknowledgedRun,
              queueState: nextWake ? { wake: nextWake, state: "deferred", queueRun: null } : null,
              steeringDisposition: lockedDisposition,
            });
          },
        };
        return apply(target, tx, wake);
      });
      if (publications) for (const publication of publications) publishActivity(publication);
      return result;
    },
  } satisfies QueuedCommentSteeringPort<RunIdentityContext>;
}

async function withSteeredAnswers(tx: IssueQueueTx, input: SteerQueuedCommentInput, wake: IssueQueueWake | null,
  turnId: string | null | undefined, message: string) {
  if (!wake || input.actor.actorType !== "user" || input.actor.actorId !== wake.requestedByActorId) return message;
  if (!turnId) {
    const saved = await answerCustody.savedAnswer(tx, { companyId: input.issue.companyId, issueId: input.issue.id }, input.actor.actorId);
    if (saved) throw new QueuedCommentMutationError("steering_temporarily_unavailable", "The runner has not announced an active turn yet");
    return message;
  }
  return answerCustody.steer(tx, { companyId: input.issue.companyId, issueId: input.issue.id, agentId: wake.agentId,
    runId: input.targetRunId }, wake, input.commentId, turnId, message);
}

function refuseSteeredAnswers(tx: IssueQueueTx, input: SteerQueuedCommentInput, turnId: string) {
  return answerCustody.refuseSteer(tx, { companyId: input.issue.companyId, issueId: input.issue.id },
    input.targetRunId, input.commentId, turnId);
}

/** Automatic steering. With cross-process work it takes THE RULE's three steps, as the routed Steer does,
 * and only as the run's current owner. Each transaction locks the run's coordinator row for this boot and
 * generation first (coordinator, issue, wake, run) and checks its lease after its last wait. The first
 * records this send (its own id, this owner, the turn it targets, the exact queue entry), so a Discard or a
 * Stop's hand-back leaves the message alone; the send, with no transaction open, to that turn only; then
 * the receipt for that attempt only, while it is still pending, which asks the live session nothing. A
 * failed check writes no queue, identity or acknowledgement change. An uncertain send stays recorded and
 * pending: it is never sent again, by either sender; the receiver's stored acknowledgement or the end of
 * the run settles it. This process is the only sender of such a record (the owner's steering worker reads
 * only the routed commands). */
export function createAutomaticQueuedCommentSteering(db: Db, options: { automaticAnswer?: true; settleAttemptId?: string } = {}) {
  const { automaticAnswer, settleAttemptId } = options;
  if (!crossProcessWorkEnabled()) return createBoardQueuedCommentSteering(db, {
    ...(automaticAnswer ? { automaticAnswer } : {}), requireQueueHead: true, includeAnswersInQueueHead: true,
  });
  return async (input: SteerQueuedCommentInput): Promise<SteerQueuedCommentResult> => {
    const { companyId } = input.issue;
    const runScope = and(eq(heartbeatRuns.id, input.targetRunId), eq(heartbeatRuns.companyId, companyId));
    const owner = await readNativeSteeringOwner(db, input);
    if (!owner) throw new NativeSessionSteeringError("steering_temporarily_unavailable", "The active native session is not attached.");
    // A saved answer rechecks, under the queue lock, that it is still the head and still the answering person's.
    const adapter = createQueuedCommentSteeringAdapter(db, { requireQueueHead: true, noSessionRead: true, owner, automaticAnswer });
    const replay = async (locked: LockedSteeringTarget) => {
      const prior = locked.previousAcknowledgement;
      return prior.status === "acknowledged" && prior.queueId === input.queueId ? { queue: await locked.readReplayQueue(),
        duplicate: true, turnId: typeof prior.turnId === "string" ? prior.turnId : null } : null;
    };
    // The run lock, after the coordinator, issue and wake (the order).
    const lockRun = (tx: IssueQueueTx) => tx.select({ result: heartbeatRuns.resultJson, status: heartbeatRuns.status })
      .from(heartbeatRuns).where(runScope).for("no key update").then(rows => rows[0]);
    await recheckSteeringDelivery(db, input, await findSteeringWake(db, input));
    // Keep only the opening id on the pending attempt, so a late ACK carries the same
    // attribution as an immediate ACK. The delivered copy uses this exact instruction.
    const openingInstruction = settleAttemptId ? null : await steeredOpeningInstruction(db, {
      companyId, runId: input.targetRunId, messageId: input.commentId,
    }).catch(noOpeningNote);
    let claimed: { send: AutomaticSteeringSend; identity: RunIdentityContext | null } | undefined;
    // Where a failure happened: before the provider was asked (a refusal that belongs to this one message), or after it took the message.
    let preSend = false, delivered = false;
    try {
      const selected = await adapter.withLockedTarget(input, async (locked, tx, wake): Promise<SteerQueuedCommentResult
        | { settle: AutomaticSteeringSend } | { send: AutomaticSteeringSend; message: string; identity: RunIdentityContext | null }> => {
        const duplicate = await replay(locked);
        if (duplicate) return duplicate;
        // A late receipt has no new message to authorize or send. Never fall through to a
        // fresh reservation if that exact attempt was settled or replaced while we waited.
        const message = settleAttemptId ? null : await readSteeringTarget(locked, input);
        const run = await lockRun(tx);
        const result = parseObject(run?.result);
        if (run?.status !== "running" || result.personStop) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run. Your message is still queued.");
        }
        const pending = pendingAutomaticSteeringSend(result, input.queueId, input.commentId);
        const reserved = parseObject(parseObject(parseObject(wake?.payload).queuedSteeringReservations)[input.commentId]);
        // One reservation for both senders: a routed Steer of this entry is the owner's worker's to send. A wake
        // reservation is another sender's, unless it is this entry's own pending automatic send.
        if (pendingRoutedSteering(result, input.queueId, input.commentId)
          || (reserved.queueId && !(pending && reserved.attemptId === pending.attemptId))) {
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
        }
        if (pending) {
          if ((settleAttemptId && pending.attemptId !== settleAttemptId) || wake?.status !== "deferred_issue_execution"
            || wake.payload?.issueId !== input.issue.id || !(queuedCommentIdsFromWakePayload(wake.payload).includes(input.commentId)
              || (automaticAnswer && queuedInteractionId(wake.payload) === input.commentId))) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The original steering attempt is no longer pending.");
          }
          // An earlier send of this entry has an unknown outcome: never send it again. The receiver's own
          // record of it, for the turn it targeted, settles that attempt in the receipt below.
          const receipt = await storedSteeringAcknowledgement(tx, { companyId, runId: input.targetRunId, messageId: input.commentId }, pending.turnId);
          if (receipt?.turnId !== pending.turnId) {
            throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
          }
          return { settle: pending };
        }
        if (message === null) throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering attempt ended.");
        const turnId = await readActiveNativeTurn(tx, companyId, input.targetRunId);
        if (!turnId) throw new NativeSessionSteeringError("steering_temporarily_unavailable", "The target turn is not active.");
        const identity = await reserveSteeredIdentityWithTaskLock(tx, await steeringIdentityInput(tx, input, wake));
        const recorded: AutomaticSteeringSend = { attemptId: randomUUID(), queueId: input.queueId, commentId: input.commentId,
          ...(openingInstruction?.combinedOpeningId ? { combinedOpeningId: openingInstruction.combinedOpeningId } : {}),
          ownerBootId: owner.bootId, ownerGeneration: owner.generation, turnId, state: "pending", recordedAt: new Date().toISOString() };
        const [written] = await tx.update(heartbeatRuns).set({ resultJson: { ...result,
          automaticSteeringSends: [...automaticSteeringSends(result), recorded] } })
          .where(and(runScope, automaticOwnerScope(input, owner))).returning({ id: heartbeatRuns.id });
        if (!written) throw new Error("native_steering_owner_changed");
        if (automaticAnswer && wake) {
          // The answer's wake carries the same exact-turn reservation a same-process send records: if Pi takes the
          // answer in and the acknowledgement is lost, release reads it with the runner's input item as proof of
          // delivery, so the fallback run does not act on the answer again.
          const response = await readQueuedInteractionResponse(tx as unknown as Db, companyId, input.issue.id, wake.payload);
          if (!response) throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
          await tx.update(agentWakeupRequests).set({ payload: { ...parseObject(wake.payload), queuedSteeringReservations: {
            ...parseObject(parseObject(wake.payload).queuedSteeringReservations), [input.commentId]: {
              queueId: wake.id, messageDigest: steeringMessageDigest(message), commentUpdatedAt: response.comment.updatedAt.toISOString(),
              expectedTurnId: turnId, targetRunId: input.targetRunId, attemptId: recorded.attemptId } } }, updatedAt: new Date() })
            .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, companyId)));
        }
        return { message: await withSteeredAnswers(tx, input, wake, turnId, message), send: recorded, identity };
      });
      if ("queue" in selected) return selected;
      const send = "settle" in selected ? selected.settle : selected.send;
      if ("send" in selected) claimed = selected;
      let delivery: { turnId: string; combinedOpeningId?: string };
      if ("settle" in selected) delivery = send;
      else {
        try {
          delivery = await deliverSteeredMessage(db, { companyId, runId: input.targetRunId,
            messageId: input.commentId, message: selected.message, identity: selected.identity, expectedTurnId: send.turnId, openingInstruction });
        } catch (error) {
          // A refusal the provider side states for certain (nothing was sent) is a pre-send refusal; a timeout or an unknown failure may have delivered the message.
          if (!adapter.isDeliveryUncertain(error, true)) preSend = true;
          throw error;
        }
      }
      const { turnId } = delivery;
      // From here on the provider has the message: any failure of the receipt below is NOT a refusal of it.
      delivered = true;
      const receipt = createQueuedCommentSteeringAdapter(db, { noSessionRead: true, owner, automaticSend: send });
      return await receipt.withLockedTarget(input, async (locked, tx, wake) => {
        // Whoever wrote this entry's acknowledgement settled its pending automatic sends in that write.
        const duplicate = await replay(locked);
        if (duplicate) return duplicate;
        const ids = queuedCommentIdsFromWakePayload(wake?.payload);
        if (wake?.status !== "deferred_issue_execution" || wake.payload?.issueId !== input.issue.id || !(ids.includes(input.commentId)
          || (automaticAnswer && queuedInteractionId(wake.payload) === input.commentId))) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The original steering entry is no longer pending.");
        }
        const remainingIds = ids.filter(id => id !== input.commentId);
        const identity = "send" in selected ? selected.identity
          : await reserveSteeredIdentityWithTaskLock(tx, await steeringIdentityInput(tx, input, wake));
        const queue = await locked.acceptAcknowledgement({ identity, turnId, combinedOpeningId: delivery.combinedOpeningId, remainingIds });
        if (!queue) throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run. Your message is still queued.");
        return { queue, turnId, duplicate: false };
      });
    } catch (error) {
      // Only a failure before the provider took the message may let the drain go on to the next one.
      if (error instanceof Error && !delivered && (preSend || !claimed)) Object.assign(error, { steeringPreSend: true });
      const refused = claimed;
      const release = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
      if (refused && !adapter.isDeliveryUncertain(error, true)) await release.withLockedTarget(input, async (_locked, tx, wake) => {
        const run = await lockRun(tx);
        // Fork: the place can have ended already, or be the next owner's. This send has failed all the same, and stops holding the message.
        // Until that is written nobody else sends it: a place that is as this send made it is its own, also when the run has another owner by now.
        const placeIsOurs = !refused.identity || !placedByCaller(refused.identity) || await isStillCallersPlace(tx, refused.identity, true);
        const result = parseObject(run?.result);
        const [written] = await tx.update(heartbeatRuns).set({ resultJson: { ...result,
          automaticSteeringSends: automaticSteeringSends(result).map(saved =>
            saved.attemptId === refused.send.attemptId ? { ...saved, state: "rejected" as const } : saved) } })
          .where(and(runScope, automaticSendPending(refused.send))).returning({ id: heartbeatRuns.id });
        // Fork: the next owner's send of the same message carries the same answers. They are its own, like the place.
        if (written && placeIsOurs) await refuseSteeredAnswers(tx, input, refused.send.turnId);
        if (written && refused.identity && placeIsOurs) await rejectSteeredIdentity(tx, refused.identity);
        // A refused send was not delivered: its wake reservation goes with it, so the answer stays steerable.
        const reservations = { ...parseObject(parseObject(wake?.payload).queuedSteeringReservations) };
        if (written && wake && parseObject(reservations[input.commentId]).attemptId === refused.send.attemptId) {
          delete reservations[input.commentId];
          await tx.update(agentWakeupRequests).set({ payload: { ...parseObject(wake.payload), queuedSteeringReservations: reservations },
            updatedAt: new Date() }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, companyId)));
        }
      }).catch(() => undefined);
      throw error;
    }
  };
}

/** Fork: another call for the same message can have given its place back before this one put its sending on record. */
async function requireSteeredPlace(tx: IssueQueueTx, identity: RunIdentityContext | null) {
  if (!await keepsSteeredPlace(tx, identity)) {
    throw new QueuedCommentMutationError("queued_comment_stale_target", "The message has lost its place in this turn. It is still queued.");
  }
}

async function clearLocalSteeringReservation(db: Db, input: SteerQueuedCommentInput, reservation: Record<string, unknown>) {
  await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId),
    )).for("no key update");
    const [wake] = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.issue.companyId),
    )).for("update");
    if (!wake) return;
    const payload = parseObject(wake.payload);
    const reservations = { ...parseObject(payload.queuedSteeringReservations) };
    const current = parseObject(reservations[input.commentId]);
    if (current.queueId !== reservation.queueId || current.messageDigest !== reservation.messageDigest ||
        current.commentUpdatedAt !== reservation.commentUpdatedAt || current.expectedTurnId !== reservation.expectedTurnId ||
        // Fork: the next owner's reservation of the same message is its own.
        current.targetRunId !== reservation.targetRunId || current.ownerId !== reservation.ownerId) return;
    if (typeof current.expectedTurnId === "string") await refuseSteeredAnswers(tx, input, current.expectedTurnId);
    delete reservations[input.commentId];
    await tx.update(agentWakeupRequests).set({ payload: { ...payload, queuedSteeringReservations: reservations }, updatedAt: new Date() })
      .where(and(eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.issue.companyId)));
  });
}

async function recordPendingManualSteer(adapter: ReturnType<typeof createQueuedCommentSteeringAdapter>,
  input: SteerQueuedCommentInput, authority: ManualSteerAuthority, answerId: string) {
  return adapter.withLockedTarget(input, async (locked, tx, wake) => {
    const queue = await locked.readPendingQueue();
    const message = await readSteeringTarget(locked, input);
    const entry = queue.entries.find(entry => entry.comment.id === input.commentId);
    if (!wake || wake.status !== "deferred_issue_execution" || entry?.source || entry?.comment.authorType !== "user" ||
        wake.payload?.queuedCommentInterrupt || entry.comment.chatDeliveryIntent?.state === "withdrawn" ||
        queue.entries.some(({ comment }) => isConversationReset(comment.body))) return null;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.id, input.issue.id),
      eq(issues.companyId, input.issue.companyId), eq(issues.executionRunId, input.targetRunId), isNull(issues.conversationAgentId)));
    if (!issue || !issue.assigneeAgentId) return null;
    await assertSteeringAccess(tx, issue, authority);
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.targetRunId),
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, issue.assigneeAgentId), eq(heartbeatRuns.status, "running"))).for("no key update");
    if (!run || agentRunWritesRevoked(run) || run.resultJson?.personStop) return null;
    const turnId = await readActiveNativeTurn(tx, issue.companyId, run.id);
    if (!turnId) return null;
    const intents = manualSteers(wake.payload);
    const duplicate = intents.some(intent => pendingManualSteer(intent, run.id, turnId, entry.comment));
    const recorded = { agentId: issue.assigneeAgentId, queue, duplicate };
    if (duplicate) return recorded;
    const [olderAnswer] = await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, issue.assigneeAgentId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${answerId}`),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
      sql`(${agentWakeupRequests.requestedAt}, ${agentWakeupRequests.id}) <
        (select requested_at, id from agent_wakeup_requests where id = ${wake.id} and company_id = ${issue.companyId})`,
    )).limit(1);
    if (!olderAnswer || !["deferred_issue_execution", "cancelled"].includes(olderAnswer.status)) return null;
    if (olderAnswer.status === "cancelled" &&
        !await storedSteeringAcknowledgement(tx, { companyId: issue.companyId, runId: run.id, messageId: answerId }, turnId)) return null;
    const answerWake = { ...olderAnswer, status: "deferred_issue_execution" as const };
    const saved = await readStandaloneQuestionResponse(tx, issue, answerWake, answerId);
    const response = saved && await readQueuedInteractionResponse(tx as unknown as Db, issue.companyId, issue.id, olderAnswer.payload);
    const reservation = parseObject(parseObject(olderAnswer.payload?.queuedSteeringReservations)[answerId]);
    if (!response || reservation.queueId !== olderAnswer.id || reservation.targetRunId !== run.id || reservation.expectedTurnId !== turnId ||
        reservation.commentUpdatedAt !== response.comment.updatedAt.toISOString() || reservation.messageDigest !== steeringMessageDigest(response.comment.body)) return null;
    const now = new Date();
    const intent: PendingManualSteer = { commentId: input.commentId, targetRunId: run.id, turnId, answerId,
      updatedAt: entry.comment.updatedAt.toISOString(), messageDigest: steeringMessageDigest(message), requestedAt: now.toISOString(), authority };
    const pendingManualSteers = [...intents.filter(saved => saved.commentId !== input.commentId), intent];
    await tx.update(agentWakeupRequests).set({ payload: { ...wake.payload, pendingManualSteers }, updatedAt: now })
      .where(and(eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.id, wake.id)));
    entry.steeringPending = true;
    return recorded;
  });
}

/** Fork: the messages this process has sent, and whose own call still waits for the receiver's answer and settles it. */
const waitingSends = new Set<string>();
export const pressIsWaiting = (runId: string, commentId: string) => waitingSends.has(`${runId}:${commentId}`);

export function createBoardQueuedCommentSteering(db: Db, options: SteeringQueueOptions & { allowLegacyAgentTurn?: boolean } = {}) {
  const { automaticAnswer, resumeManual } = options;
  const local = async (input: SteerQueuedCommentInput, authority?: SteeringAuthority): Promise<SteerQueuedCommentResult> => {
    const adapter = createQueuedCommentSteeringAdapter(db, { ...options, noSessionRead: true, validateChatGroup: true });
    const settlementAdapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    const identityScope = { companyId: input.issue.companyId, runId: input.targetRunId, messageId: input.commentId };
    const identity = await adapter.reserveIdentity(input).catch(async error => {
      const manualAuthority = manualSteerAuthority(authority);
      if (!(error instanceof PendingSteeredIdentityError) || !error.pendingMessageId || !manualAuthority || input.automatic ||
          automaticAnswer || resumeManual || crossProcessWorkEnabled() || input.actor.actorType !== "user" ||
          manualAuthority.userId !== input.actor.actorId || options.allowLegacyAgentTurn !== undefined) throw error;
      const recorded = await recordPendingManualSteer(adapter, input, manualAuthority, error.pendingMessageId);
      if (!recorded) throw error;
      return recorded;
    });
    if (identity && "agentId" in identity) {
      void import("./automatic-comment-steering.js").then(({ reconsiderQueuedCommentSteering }) =>
        reconsiderQueuedCommentSteering(db, { ...input.issue, issueId: input.issue.id, agentId: identity.agentId })).catch(() => {});
      return { queue: identity.queue, turnId: null, duplicate: identity.duplicate, pending: true };
    }
    const allowPageNoTurn = !automaticAnswer && options.allowLegacyAgentTurn === undefined && !crossProcessWorkEnabled() && input.actor.actorType === "user";
    const [preflightWake] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.issue.companyId),
    ));
    const preflightReservation = parseObject(parseObject(preflightWake?.payload).queuedSteeringReservations)[input.commentId];
    const hasPreflightReservation = Boolean(parseObject(preflightReservation).queueId);
    const preflightAck = await storedSteeringAcknowledgement(db, identityScope);
    const attachedTurnId = !automaticAnswer && !crossProcessWorkEnabled() && options.allowLegacyAgentTurn !== false &&
      !hasPreflightReservation && !preflightAck
      ? await getNativeSessionSteeringState(input.targetRunId).then(state =>
        state.disposition === "available" && state.activeTurnId ? state.activeTurnId : null).catch(() => null)
      : null;
    const refreshQueue = async (result: SteerQueuedCommentResult): Promise<SteerQueuedCommentResult> => {
      const [issue] = await db.select().from(issues).where(and(
        eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId),
      ));
      if (!issue) return result;
      const [run] = issue.executionRunId ? await db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.id, issue.executionRunId), eq(heartbeatRuns.companyId, issue.companyId),
        eq(heartbeatRuns.status, "running"),
      )) : [];
      return { ...result, queue: await readBoardQueuedComments({ executor: db, issue,
        activeRun: run && runTargetsIssue(run, issue.id) ? run : null, actor: input.actor }) };
    };
    const sending = `${input.targetRunId}:${input.commentId}`;
    let attempted = false;
    let alreadyDispatching = false;
    let reservation: Record<string, unknown> | null = null;
    try {
      // Reserve and deliver the same copy. A failed read means no note, including on replay.
      const openingInstruction = preflightAck ? null : await steeredOpeningInstruction(db, identityScope).catch(noOpeningNote);
      const prepared = await adapter.withLockedTarget(input, async (locked, tx, wake) => {
        const prior = locked.previousAcknowledgement;
        if (prior.status === "acknowledged" && prior.queueId === input.queueId) {
          return { queue: await locked.readReplayQueue(), turnId: typeof prior.turnId === "string" ? prior.turnId : null,
            duplicate: true as const };
        }
        const queue = await locked.readPendingQueue();
        const message = await readSteeringTarget(locked, input);
        const entry = queue.entries.find(candidate => candidate.comment.id === input.commentId);
        if (!entry) throw new QueuedCommentMutationError("queued_comment_not_pending", "The queued message is no longer pending");
        const messageDigest = steeringMessageDigest(message);
        const commentUpdatedAt = entry.comment.updatedAt.toISOString();
        const [run] = await tx.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.id, input.targetRunId), eq(heartbeatRuns.companyId, input.issue.companyId),
          eq(heartbeatRuns.status, "running"),
        )).for("update");
        if (!run || !runTargetsIssue(run, input.issue.id) ||
            ((automaticAnswer || resumeManual) && (agentRunWritesRevoked(run) || parseObject(run.resultJson).personStop))) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run");
        }
        const [currentIssue] = await tx.select({ assigneeAgentId: issues.assigneeAgentId,
          conversationAgentId: issues.conversationAgentId }).from(issues).where(and(
          eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId),
        ));
        const assignee = await readChatDeliveryAgent(tx as unknown as IssueQueueDb, input.issue.companyId, currentIssue?.assigneeAgentId);
        const legacyAgentTurn = !automaticAnswer && options.allowLegacyAgentTurn === true && !crossProcessWorkEnabled() &&
          !agentRunWritesRevoked(run) && !parseObject(run.resultJson).personStop && run.runtimeMode === "native" &&
          input.actor.actorType === "agent" && Boolean(input.actor.agentId) && entry.comment.authorType === "agent" &&
          entry.comment.authorAgentId === input.actor.agentId && input.actor.agentId !== currentIssue?.assigneeAgentId &&
          chatMessageSteers({ agent: assignee, inChat: Boolean(currentIssue?.conversationAgentId), source: "agent" }) &&
          isAutomaticSteeringComment(entry.comment, currentIssue?.assigneeAgentId ?? "") &&
          isAutomaticSteeringWake(wake?.reason, parseObject(wake?.payload?._paperclipWakeContext), wake?.source) &&
          wake?.payload?.preDispatchInputOnly !== true &&
          !entry.comment.chatDeliveryIntent?.mode && entry.comment.chatDeliveryIntent?.state !== "withdrawn" &&
          !isConversationReset(entry.comment.body) && Object.keys(parseObject(wake?.payload?.executionWait)).length === 0;
        if (resumeManual) {
          const current = !currentIssue?.conversationAgentId && await findPendingManualSteer(tx, input.issue, run);
          const receipt = await storedSteeringAcknowledgement(tx, { ...identityScope, messageId: resumeManual.answerId }, resumeManual.turnId);
          if (!current || current.wake.id !== wake?.id || current.intent.commentId !== input.commentId ||
              current.intent.answerId !== resumeManual.answerId || current.intent.authority.userId !== resumeManual.authority.userId ||
              current.intent.authority.source !== resumeManual.authority.source || receipt?.turnId !== current.intent.turnId ||
              current.intent.turnId !== resumeManual.turnId) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The recorded Steer no longer targets this turn");
          }
        }
        const reservations = { ...parseObject(wake?.payload?.queuedSteeringReservations) };
        const existing = parseObject(reservations[input.commentId]);
        const savedAck = await storedSteeringAcknowledgement(tx, identityScope,
          typeof existing.expectedTurnId === "string" ? existing.expectedTurnId : resumeManual?.turnId);
        if (existing.queueId && !savedAck) {
          alreadyDispatching = true;
          throw new QueuedCommentMutationError("queued_comment_already_dispatching", "The queued message is already being dispatched");
        }
        if (savedAck && !existing.queueId) {
          if (entry.source?.kind !== "interaction" || queuedInteractionId(wake?.payload) !== input.commentId) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The saved receipt does not match this message revision");
          }
          const announcedTurnId = await readActiveNativeTurn(tx as unknown as Db, input.issue.companyId, input.targetRunId);
          if (!savedAck.turnId || (announcedTurnId && savedAck.turnId !== announcedTurnId)) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The saved receipt belongs to a different turn");
          }
          const remainingIds = queuedCommentIdsFromWakePayload(wake?.payload).filter(id => id !== input.commentId);
          const recoveredQueue = await locked.acceptAcknowledgement({ identity, turnId: savedAck.turnId, remainingIds });
          if (!recoveredQueue) throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run");
          return { queue: recoveredQueue, turnId: savedAck.turnId, duplicate: true as const };
        }
        let expectedTurnId: string | null | undefined;
        if (existing.queueId) {
          if (existing.queueId !== input.queueId || existing.messageDigest !== messageDigest ||
              existing.commentUpdatedAt !== commentUpdatedAt) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering reservation no longer matches this message");
          }
          if (typeof existing.expectedTurnId === "string") expectedTurnId = existing.expectedTurnId;
          else if (!automaticAnswer && existing.expectedTurnId === null && existing.targetRunId === input.targetRunId) expectedTurnId = null;
          else if (existing.expectedTurnId === undefined && existing.targetRunId === input.targetRunId &&
              allowPageNoTurn) expectedTurnId = undefined;
          else throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering reservation has no usable turn binding");
        } else {
          expectedTurnId = await readActiveNativeTurn(tx, input.issue.companyId, input.targetRunId) ?? attachedTurnId ?? undefined;
          if (!expectedTurnId && legacyAgentTurn) expectedTurnId = null;
          else if (!expectedTurnId && allowPageNoTurn) expectedTurnId = undefined;
          else if (!expectedTurnId) {
            throw new QueuedCommentMutationError("steering_temporarily_unavailable", "The runner has not announced an active turn yet");
          }
        }
        if (savedAck) {
          if (!savedAck.turnId || (typeof expectedTurnId === "string" && savedAck.turnId !== expectedTurnId) ||
              ((expectedTurnId === null || expectedTurnId === undefined) && existing.targetRunId !== input.targetRunId)) {
            throw new QueuedCommentMutationError("queued_comment_stale_target", "The saved receipt does not match this steering reservation");
          }
          const remainingIds = queuedCommentIdsFromWakePayload(wake?.payload).filter(id => id !== input.commentId);
          const recoveredQueue = await locked.acceptAcknowledgement({ identity, turnId: savedAck.turnId, remainingIds,
            combinedOpeningId: typeof existing.combinedOpeningId === "string" ? existing.combinedOpeningId : undefined });
          if (!recoveredQueue) throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run");
          return { queue: recoveredQueue, turnId: savedAck.turnId, duplicate: true as const };
        }
        await requireSteeredPlace(tx, identity);
        reservation = { queueId: input.queueId, messageDigest, commentUpdatedAt,
          // A late receipt still needs the original activity details, not a new delivery identity.
          ...(input.actor.actorType === "user" ? { steerUserId: input.actor.actorId, automatic: input.automatic === true } : {}),
          ...(expectedTurnId !== undefined ? { expectedTurnId } : {}), targetRunId: input.targetRunId, ownerId: localSteeringOwnerId,
          ...(openingInstruction?.combinedOpeningId ? { combinedOpeningId: openingInstruction.combinedOpeningId } : {}) };
        reservations[input.commentId] = reservation;
        await tx.update(agentWakeupRequests).set({
          payload: { ...parseObject(wake?.payload), queuedSteeringReservations: reservations }, updatedAt: new Date(),
        }).where(and(eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.issue.companyId)));
        return { queue, message: await withSteeredAnswers(tx, input, wake, expectedTurnId, message),
          turnId: expectedTurnId, messageDigest, commentUpdatedAt, duplicate: false as const };
      });
      if (prepared.duplicate) return refreshQueue({ queue: prepared.queue, turnId: prepared.turnId, duplicate: true });
      attempted = true;
      waitingSends.add(sending);
      const acknowledgement = await deliverSteeredMessage(db, {
        companyId: input.issue.companyId, runId: input.targetRunId, messageId: input.commentId,
        message: prepared.message, identity, expectedTurnId: prepared.turnId ?? undefined, openingInstruction,
      });
      if (!acknowledgement.turnId || (prepared.turnId && acknowledgement.turnId !== prepared.turnId)) {
        throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering receipt targets a different turn");
      }
      const queue = await settlementAdapter.withLockedTarget(input, async (locked, tx, wake) => {
        if (locked.previousAcknowledgement.status === "acknowledged" && locked.previousAcknowledgement.queueId === input.queueId) {
          return locked.readReplayQueue();
        }
        const currentQueue = await locked.readPendingQueue();
        const current = currentQueue.entries.find(candidate => candidate.comment.id === input.commentId)?.comment;
        if (!current || current.updatedAt.toISOString() !== prepared.commentUpdatedAt ||
            steeringMessageDigest(current.body) !== prepared.messageDigest) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message changed before its receipt settled");
        }
        const reservations = parseObject(wake?.payload?.queuedSteeringReservations);
        const saved = parseObject(reservations[input.commentId]);
        if (!wake || saved.queueId !== prepared.queue.queueId || saved.messageDigest !== prepared.messageDigest ||
            saved.commentUpdatedAt !== prepared.commentUpdatedAt || saved.expectedTurnId !== prepared.turnId ||
            saved.targetRunId !== input.targetRunId) {
          throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering reservation is no longer current");
        }
        const remainingIds = queuedCommentIdsFromWakePayload(wake?.payload).filter(id => id !== input.commentId);
        const updated = await locked.acceptAcknowledgement({ identity, turnId: acknowledgement.turnId,
          combinedOpeningId: acknowledgement.combinedOpeningId, remainingIds });
        if (!updated) throw new QueuedCommentMutationError("queued_comment_stale_target", "The queued message targets a stopped run");
        return updated;
      });
      return refreshQueue({ queue, turnId: acknowledgement.turnId, duplicate: false });
    } catch (error) {
      // Fork: the receiver's receipt can have come while this call gave up.
      if (waitingSends.delete(sending) && steeringDeliveryIsUncertain(error, attempted)) void import("./late-steering-receipt.fork.js")
        .then(({ settleLateSteers }) => settleLateSteers(db, { companyId: input.issue.companyId, issueId: input.issue.id })).catch(() => {});
      if (reservation && !steeringDeliveryIsUncertain(error, attempted)) await clearLocalSteeringReservation(db, input, reservation);
      if (identity && !alreadyDispatching && !steeringDeliveryIsUncertain(error, attempted)) await rejectOwnPlace(db, identity, attempted);
      throw error;
    } finally {
      if (attempted) waitingSends.delete(sending);
    }
  };
  if (!crossProcessWorkEnabled()) return local;
  const adapter = createQueuedCommentSteeringAdapter(db, { requireQueueHead: options.requireQueueHead, validateChatGroup: true });
  return async (input: SteerQueuedCommentInput, authority?: SteeringAuthority) => {
    if (!authority) return local(input);
    const target: SteerQueuedCommentInput = {
      issue: { id: input.issue.id, companyId: input.issue.companyId },
      actor: { actorType: "user", actorId: authority.userId, agentId: null, runId: null, agentApiKeyId: null },
      queueId: input.queueId, revision: input.revision, targetRunId: input.targetRunId, commentId: input.commentId,
      ...(input.automatic ? { automatic: true as const } : {}),
    };
    const readAcknowledgement = (tx: LockedSteeringTarget) => {
      const ack = tx.previousAcknowledgement;
      return ack.status === "acknowledged" && ack.queueId === target.queueId && typeof ack.turnId === "string" ? ack.turnId : null;
    };
    const admission = await adapter.withLockedTarget(target, async (locked, tx) => {
      const turnId = readAcknowledgement(locked);
      if (turnId) return { turnId };
      const attemptId = await enqueueNativeSteering(tx, target, authority, () => readSteeringTarget(locked, target));
      return { attemptId };
    });
    const turnId = admission.turnId ?? await waitForNativeSteering(db, target, admission.attemptId);
    const [issue] = await db.select().from(issues).where(and(eq(issues.id, target.issue.id), eq(issues.companyId, target.issue.companyId)));
    if (!issue) throw new QueuedCommentMutationError("queued_comment_issue_not_found", "Issue not found");
    const [activeRun] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, target.targetRunId),
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.status, "running")));
    const queue = await readBoardQueuedComments({ executor: db, issue, actor: target.actor,
      activeRun: activeRun && runTargetsIssue(activeRun, issue.id) ? activeRun : null });
    return { queue, duplicate: Boolean(admission.turnId), turnId };
  };
}

async function findPendingManualSteer(executor: IssueQueueDb, issue: { id: string; companyId: string },
  run: Pick<IssueQueueRun, "id" | "agentId" | "status" | "contextSnapshot">, candidates?: IssueQueueWake[]) {
  const wakes = candidates ?? await executor.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`${agentWakeupRequests.payload}->'pendingManualSteers' @> ${JSON.stringify([{ targetRunId: run.id }])}::jsonb`,
  )).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  const saved = wakes.flatMap(wake => manualSteers(wake.payload).filter(intent => intent.targetRunId === run.id &&
    typeof intent.requestedAt === "string").map(intent => ({ wake, intent })));
  if (!saved.length) return null;
  const turnId = await readActiveNativeTurn(executor, issue.companyId, run.id);
  if (!turnId) return null;
  const claimed = firstTurnClaimedCommentIds(run);
  saved.sort((a, b) => String(a.intent.requestedAt).localeCompare(String(b.intent.requestedAt)));
  for (const { wake, intent: candidate } of saved) {
    if (candidate.turnId !== turnId || typeof candidate.commentId !== "string" || claimed.has(candidate.commentId) ||
        isInteractionWake(wake) || wake.payload?.queuedCommentInterrupt) continue;
    const comments = await queueCommentsForWake(executor, issue.id, wake, null);
    if (comments.some(comment => isConversationReset(comment.body))) continue;
    const comment = comments.find(comment => comment.id === candidate.commentId);
    const intent = comment && comment.chatDeliveryIntent?.state !== "withdrawn" &&
      pendingManualSteer(candidate, run.id, turnId, comment);
    if (intent) return { wake, intent };
  }
  return null;
}

/** The existing committed-ACK nudge drains recorded manual input before automatic input. */
export async function resumePendingManualSteer(db: Db, issue: IssueRow, run: IssueQueueRun) {
  if (issue.conversationAgentId || !issue.assigneeAgentId || crossProcessWorkEnabled()) return;
  const head = await findPendingManualSteer(db, issue, run);
  if (!head) return;
  const { wake, intent } = head;
  const scope = { companyId: issue.companyId, runId: run.id };
  if (!await storedSteeringAcknowledgement(db, { ...scope, messageId: intent.answerId }, intent.turnId)) return;
  const reservation = parseObject(parseObject(wake.payload?.queuedSteeringReservations)[intent.commentId]);
  if (reservation.queueId && !await storedSteeringAcknowledgement(db, { ...scope, messageId: intent.commentId }, intent.turnId)) return;
  const actor = { actorType: "user" as const, actorId: intent.authority.userId, agentId: null, runId: null, agentApiKeyId: null };
  const queue = await readBoardQueuedComments({ executor: db, issue, activeRun: run, actor,
    queueState: { wake, state: "deferred", queueRun: null }, steeringDisposition: "temporarily_unavailable" });
  const input = { issue, actor, queueId: wake.id, revision: queue.revision, targetRunId: run.id, commentId: intent.commentId };
  const accepted = await createBoardQueuedCommentSteering(db, { resumeManual: intent })(input);
  if (!accepted.duplicate) await logActivity(db, { companyId: issue.companyId, ...actor,
    action: "issue.queued_comment_steered", entityType: "issue", entityId: issue.id,
    details: { commentId: input.commentId, targetRunId: run.id, turnId: accepted.turnId, automatic: false } });
  return accepted;
}

async function deliverBoardSteeringCommand(db: Db, command: NativeSteeringCommand, owner: NativeCommandOwner) {
  const { input } = command;
  const adapter = createQueuedCommentSteeringAdapter(db, { command, owner });
  const identity = await adapter.reserveIdentity(input);
  let attempted = false;
  try {
    const openingInstruction = await steeredOpeningInstruction(db, {
      companyId: input.issue.companyId, runId: input.targetRunId, messageId: input.commentId,
    }).catch(noOpeningNote);
    const message = await adapter.withLockedTarget(input, async (locked, tx, wake) => {
      const ack = locked.previousAcknowledgement;
      if (ack.status === "acknowledged" && ack.queueId === input.queueId) return null;
      const selected = await readSteeringTarget(locked, input, body => steeringMessageDigest(body) === command.messageDigest);
      const local = parseObject(parseObject(wake?.payload?.queuedSteeringReservations)[input.commentId]);
      const reservation = local.queueId === input.queueId && local.targetRunId === input.targetRunId
        && local.messageDigest === command.messageDigest && (!local.expectedTurnId || local.expectedTurnId === command.turnId)
        ? { combinedOpeningId: typeof local.combinedOpeningId === "string" ? local.combinedOpeningId : undefined } : undefined;
      await requireSteeredPlace(tx, identity);
      // Nothing was reserved (the run ended or this attempt settled): that is not a receipt.
      if (!await reserveNativeSteering(tx, command, owner, openingInstruction?.combinedOpeningId, reservation)) {
        throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering target is no longer available");
      }
      return withSteeredAnswers(tx, input, wake, command.turnId, selected);
    });
    if (message === null) return;
    attempted = true;
    const { turnId } = await deliverSteeredMessage(db, { companyId: input.issue.companyId, runId: input.targetRunId,
      messageId: input.commentId, message, identity, expectedTurnId: command.turnId, openingInstruction });
    await adapter.withLockedTarget(input, async (locked, tx, wake) => {
      if (locked.previousAcknowledgement.status === "acknowledged" && locked.previousAcknowledgement.queueId === input.queueId) return;
      // Fork: a person's Stop came first. The message is still queued, and is answered after it.
      if (await waitsAfterStop(tx, { companyId: input.issue.companyId, runId: input.targetRunId, commentId: input.commentId })) {
        throw new QueuedCommentMutationError("queued_comment_stale_target", "The turn was stopped before it had taken the message");
      }
      const remainingIds = queuedCommentIdsFromWakePayload(wake?.payload).filter(id => id !== input.commentId);
      if (!await locked.acceptAcknowledgement({ identity, turnId, remainingIds })) {
        throw new QueuedCommentMutationError("queued_comment_stale_target", "The steering target is no longer available");
      }
    });
  } catch (error) {
    if (!steeringDeliveryIsUncertain(error, attempted)) {
      // Fork: the next owner's send of the same message carries the same answers. They are its own, like the place.
      if (attempted) await adapter.withLockedTarget(input, async (_locked, tx) => {
        if (!identity || !placedByCaller(identity) || await isStillCallersPlace(tx, identity)) await refuseSteeredAnswers(tx, input, command.turnId);
      });
      if (identity) await rejectOwnPlace(db, identity, attempted);
    }
    throw error;
  }
}

export function registerBoardQueuedCommentSteering(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) {
  return registerNativeSteeringDelivery(db, coordinator, async (command, owner) => {
    try {
      await deliverBoardSteeringCommand(db, command, owner);
      return "acknowledged";
    } catch (error) {
      if (error instanceof QueuedCommentMutationForbiddenError || (error instanceof HttpError && error.status === 403)) return "denied";
      if (error instanceof QueuedCommentMutationError) return "rejected";
      if (error instanceof NativeSessionSteeringError && !steeringDeliveryIsUncertain(error, true)
        && error.code !== "steering_temporarily_unavailable") return "rejected";
      if ((error as { final?: unknown } | null)?.final === true) return "rejected"; // Fork: the message keeps its place in the turn, and is answered after it
      throw error;
    }
  }, {
    async reconsiderLiveRuns(runs, signal) {
      const { reconsiderQueuedCommentSteering } = await import("./automatic-comment-steering.js");
      for (const run of runs) {
        signal.throwIfAborted();
        await reconsiderQueuedCommentSteering(db, run).catch(() => undefined);
      }
    },
  });
}
