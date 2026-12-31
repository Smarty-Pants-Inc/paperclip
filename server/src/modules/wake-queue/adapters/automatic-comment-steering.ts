import { and, eq, isNull, sql } from "drizzle-orm";
import { providerInputRedactor } from "../../../services/provider-input-redaction.js";
import { agents, agentWakeupRequests, databaseClientErrorCode, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { agentRunWritesRevoked } from "../../../agent-run-cancellation.js";
import { logger } from "../../../middleware/logger.js";
import { isConversationReset } from "../../../services/agent-conversations.js";
import { chatMessageSteers, wakeCarriesExplicitSteer } from "../../../services/agent-chat-delivery.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { logActivity } from "../../../services/activity-log.js";
import { instanceSettingsService } from "../../../services/instance-settings.js";
import { automaticSteeringSends, notifyNativeSteeringOwner, readNativeSteeringOwner } from "../../../services/native-runtime/native-steering-delivery.js";
import { storedSteeringAcknowledgement } from "../../../services/run-identity.js";
import { queuedInteractionId } from "../../../services/queued-interaction-response.js";
import { QueuedCommentMutationError } from "../application/queued-comment-use-cases.js";
import { NativeSessionSteeringError } from "../../../services/native-runtime/native-session-executor.js";
import { createAutomaticQueuedCommentSteering, createBoardQueuedCommentSteering, findAutomaticSteeringHead, queueHoldSpent, readBoardQueuedComments, resumePendingManualSteer } from "./queued-comment-board-postgres.js";
import { settleLateSteers } from "./late-steering-receipt.fork.js";
import { staysOutOfCommentsTurn } from "../../../services/native-runtime/comment-after-crash.fork.js";
import { parseObject } from "../domain/values.js";
import type { SteerQueuedCommentInput } from "../application/queued-comment-ports.js";
import { isAutomaticSteeringWake } from "../domain/policy.js";

type SteeringScope = { companyId: string; issueId: string; agentId: string };
type SteeringDrain = { requested: boolean; promise: Promise<void> };
const drains = new Map<string, SteeringDrain>();

function steeringScopeKey(scope: SteeringScope): string {
  return `${scope.companyId}:${scope.issueId}:${scope.agentId}`;
}

function steeringSqlState(error: unknown): string | undefined {
  for (let cause = error, depth = 0; cause instanceof Error && depth < 4; cause = cause.cause, depth++) {
    const code = databaseClientErrorCode(cause);
    if (code && /^[0-9A-Z]{5}$/.test(code)) return code;
  }
}

/**
 * An error code that is the answer for ONE message, not a failure of the worker: the live turn cannot take it now, or an earlier uncertain send of it is still unsettled, or the queue entry
 * went stale. Such a message stays queued for its own turn; the drain goes on to the next one. Anything else (a database error, a send whose outcome is unknown, an owner change) ends the pass
 * as before: nothing behind it is sent past an unknown.
 */
function refusesOneMessage(error: unknown): boolean {
  // Only a failure the send path marked as BEFORE the provider took the message: after it, the message may have been delivered and the pass ends.
  if (!(error instanceof Error) || (error as { steeringPreSend?: unknown }).steeringPreSend !== true) return false;
  if (error instanceof NativeSessionSteeringError) return error.code === "steering_temporarily_unavailable" || error.code === "steering_unsupported";
  if (error instanceof QueuedCommentMutationError) return error.code === "queued_comment_stale_target" || error.code === "queued_comment_already_dispatching";
  return false;
}

/** The error's class and code only (both static): the message may name private input. */
function steeringErrorFields(error: unknown) {
  const code = error instanceof Error ? (error as { code?: unknown }).code : undefined;
  return { errorName: error instanceof Error ? error.name : typeof error, errorCode: typeof code === "string" ? code : undefined };
}

export function reconsiderQueuedCommentSteering(db: Db, scope: SteeringScope): Promise<void> {
  const key = steeringScopeKey(scope);
  const current = drains.get(key);
  if (current) {
    current.requested = true;
    return current.promise;
  }
  const state: SteeringDrain = { requested: true, promise: Promise.resolve() };
  drains.set(key, state);
  state.promise = (async () => {
    try { do {
      state.requested = false;
      // The messages this pass found the live turn cannot take: each stays queued for its own turn, and the pass goes on to the next one instead of stopping at it.
      const refused = new Set<string>();
      for (;;) {
        const accepted = await steerCommittedQueuedComment(db, { ...scope, refused });
        if (!accepted) break;
      }
    } while (state.requested); } finally {
      // Fork: what the drain does not send now can have been sent before, by a press that gave up waiting.
      await settleLateSteers(db, scope);
    }
  })().catch(error => {
    // Drizzle exceptions can contain private input in SQL parameters or in the driver cause.
    logger.warn({ issueId: scope.issueId, sqlState: steeringSqlState(error), ...steeringErrorFields(error) }, "automatic queued-comment steering left input pending");
  });
  void state.promise.finally(() => {
    if (drains.get(key) !== state) return;
    drains.delete(key);
    if (state.requested) void reconsiderQueuedCommentSteering(db, scope);
  });
  return state.promise;
}

/** The steering request this worker sends: an automatic one, so every locked recheck applies the automatic
 * delivery rules (a message saved before the run was created, a report run), never a person's Steer rules. */
export function automaticSteeringInput<Input extends Omit<SteerQueuedCommentInput, "automatic">>(input: Input) {
  return { ...input, automatic: true as const };
}

export async function steerCommittedQueuedComment(
  db: Db,
  scope: SteeringScope & { commentId?: string; refused?: Set<string> },
) {
  // Every message this can steer is named by a deferred wake of this issue's assignee: the heads of
  // findAutomaticSteeringHead and findPendingManualSteer come only from such wakes, and the delivery re-reads one.
  // The join below holds the assignee to scope.agentId. Without one there is nothing to steer, so do not read the
  // whole issue and run rows. A tool boundary of every live turn asks this, and almost always nothing waits.
  const [deferred] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
  )).limit(1);
  if (!deferred) return;
  const [row] = await db.select({ issue: issues, run: heartbeatRuns }).from(issues)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issues.executionRunId), eq(heartbeatRuns.companyId, issues.companyId),
      eq(heartbeatRuns.agentId, issues.assigneeAgentId)))
    .where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId), eq(issues.assigneeAgentId, scope.agentId)));
  if (!row || row.run.status !== "running" || agentRunWritesRevoked(row.run) || row.run.resultJson?.personStop) return;
  const split = crossProcessWorkEnabled();
  if (!split) {
    const manual = await resumePendingManualSteer(db, row.issue, row.run);
    if (manual) return manual;
  }
  // A send already made can finish after its turn closes or another message joins the wake.
  // Reconcile its receiver receipt before asking which message could be sent now.
  let late: { queueId: string; commentId: string; attemptId: string } | undefined;
  if (split) for (const send of automaticSteeringSends(row.run.resultJson)) {
    if (send.state !== "pending" || scope.refused?.has(send.commentId)) continue;
    if (await storedSteeringAcknowledgement(db, { companyId: scope.companyId, runId: row.run.id, messageId: send.commentId }, send.turnId)) {
      // A card's answer settles through the queue head below, which names its answering person.
      const [queued] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, send.queueId), eq(agentWakeupRequests.companyId, scope.companyId)));
      if (queuedInteractionId(queued?.payload) === send.commentId) continue;
      late = send;
      break;
    }
  }
  const head = late ?? await findAutomaticSteeringHead(db, row.issue, row.run, true, "automatic", scope.refused);
  if (!head) return;
  if (split && !await readNativeSteeringOwner(db, { issue: row.issue, targetRunId: row.run.id })) {
    await notifyNativeSteeringOwner(db, row.run.id);
    return;
  }
  // With a refused-set (the drain's), a refusal that belongs to this one message is recorded and the drain continues with the next message; callers without one see the error, as before.
  try {
    return await deliverHead(db, scope, row, head, split, late?.attemptId);
  } catch (error) {
    if (!scope.refused || !refusesOneMessage(error)) throw error;
    scope.refused.add(head.commentId);
    logger.info({ issueId: scope.issueId, ...steeringErrorFields(error) }, "automatic queued-comment steering: a message the live turn cannot take stays queued; going on to the next");
    return "refused" as const;
  }
}

async function deliverHead(db: Db, scope: SteeringScope & { commentId?: string; refused?: Set<string> }, row: { issue: typeof issues.$inferSelect; run: typeof heartbeatRuns.$inferSelect },
  head: { queueId: string; commentId: string; answeredByUserId?: string }, split: boolean, settleAttemptId?: string) {
  const { answeredByUserId } = head;
  const isAnswer = answeredByUserId !== undefined;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, head.queueId), eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
  ));
  if (!wake || wake.payload?.issueId !== scope.issueId ||
      !isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)) return;
  if (isAnswer && (!answeredByUserId || queuedInteractionId(wake.payload) !== head.commentId ||
      wake.payload?.interactionStatus !== "answered")) return;
  if (!isAnswer && wake.payload?.mutation === "interaction") return;
  const comment = isAnswer ? undefined : (await db.select().from(issueComments).where(and(
    eq(issueComments.id, head.commentId), eq(issueComments.issueId, scope.issueId),
    eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt),
  )))[0];
  if (!isAnswer && !comment) return;
  const userId = answeredByUserId ?? comment?.authorUserId;
  const actor = comment?.authorAgentId
    ? { actorType: "agent" as const, actorId: comment.authorAgentId, agentId: comment.authorAgentId,
      runId: comment.createdByRunId, agentApiKeyId: null }
    : userId
      ? { actorType: "user" as const, actorId: userId, agentId: null, runId: null, agentApiKeyId: null }
      : null;
  if (!actor) return;
  // Fork: another person's words stay out of the turn that answers a comment which came back after a crash. They get a turn of their own.
  if (!settleAttemptId && await staysOutOfCommentsTurn(db, row.run, { personId: userId, commentId: head.commentId })) {
    scope.refused?.add(head.commentId);
    return scope.refused ? "refused" as const : undefined;
  }
  const target = { issue: row.issue, actor, queueId: head.queueId, targetRunId: row.run.id, commentId: head.commentId };
  const record = async (accepted: { turnId: string | null; duplicate: boolean }) => {
    await logActivity(db, { companyId: scope.companyId, ...actor, action: "issue.queued_comment_steered",
      entityType: "issue", entityId: scope.issueId, details: { commentId: head.commentId, targetRunId: row.run.id,
        turnId: accepted.turnId, duplicate: accepted.duplicate, automatic: true } });
  };
  if (settleAttemptId) {
    // The locked attempt, not a new board revision, identifies the delivery being acknowledged.
    const accepted = await createAutomaticQueuedCommentSteering(db, { settleAttemptId })(automaticSteeringInput({ ...target, revision: "" }));
    await record(accepted);
    return accepted;
  }
  // The agent's own chat default, else the instance setting (agent-chat-delivery.ts).
  const [receiver] = await db.select({ adapterType: agents.adapterType, runtimeConfig: agents.runtimeConfig }).from(agents)
    .where(and(eq(agents.id, scope.agentId), eq(agents.companyId, scope.companyId))).limit(1);
  const inChat = Boolean(row.issue.conversationAgentId);
  // Parked input and a person's explicit Steer for this run are not held by a 'queue' default (findAutomaticSteeringHead).
  const exempt = wake.payload?.preDispatchInputOnly === true || wakeCarriesExplicitSteer(wake.payload, row.run.id);
  if (!comment?.authorAgentId && !chatMessageSteers({ agent: receiver, inChat, source: "person", exempt })) return;
  // A saved choice holds the message, except a Queue choice whose reply has ended (queueHoldSpent).
  if (comment && ((comment.chatDeliveryIntent?.mode && !await queueHoldSpent(db, { companyId: scope.companyId,
      intent: comment.chatDeliveryIntent, activeRunId: row.run.id, parked: wake.payload?.preDispatchInputOnly === true })) ||
      comment.chatDeliveryIntent?.state === "withdrawn" || isConversationReset(comment.body))) return;
  const allowLegacyAgentTurn = !split && comment?.authorType === "agent" &&
    Boolean(comment.authorAgentId) && actor.actorType === "agent" && actor.agentId === comment.authorAgentId &&
    comment.authorAgentId !== row.issue.assigneeAgentId &&
    chatMessageSteers({ agent: receiver, inChat, source: "agent", exempt });
  const queueState = { wake, state: "deferred" as const, queueRun: null };
  const board = await readBoardQueuedComments({ executor: db, issue: row.issue, activeRun: row.run, actor, queueState });
  const entry = board.entries.find(entry => entry.comment.id === head.commentId);
  if (board.state !== "deferred" || board.steeringDisposition !== "available" || board.queueId !== head.queueId ||
      board.targetRunId !== row.run.id || !entry || board.entries.some(({ comment: item }) => isConversationReset(item.body))) return;
  if (isAnswer) {
    if (entry.source?.kind !== "interaction" || entry.source.interactionId !== head.commentId ||
        entry.source.interactionKind !== "ask_user_questions" || entry.source.requiresFreshSession ||
        entry.comment.authorUserId !== answeredByUserId || entry.comment.authorAgentId) return;
  } else if (entry.source?.kind === "interaction") return;
  if (comment?.authorUserId && (await instanceSettingsService(db).getExperimental()).enableQueuedMessageSteerCountdown) return;
  // Ours: an automatic steer goes only when the live run's input can be masked (provider-input-redaction.ts). Otherwise
  // the message stays queued for the next run, whose preparation masks it or fails; a goal-comment steer refused for
  // the same reason is not sent here instead.
  if (!await providerInputRedactor(db, { companyId: scope.companyId, issueId: scope.issueId, runId: row.run.id })
    .then(() => true, () => false)) return;
  const input = automaticSteeringInput({ ...target, revision: board.revision, ...(scope.refused ? { skipCommentIds: scope.refused } : {}) });
  const accepted = split
    ? await createAutomaticQueuedCommentSteering(db, isAnswer ? { automaticAnswer: true } : {})(input)
    : await createBoardQueuedCommentSteering(db, {
      requireQueueHead: true, includeAnswersInQueueHead: true, allowLegacyAgentTurn,
      ...(isAnswer ? { automaticAnswer: true as const } : {}),
    })(input);
  await record(accepted);
  return accepted;
}
