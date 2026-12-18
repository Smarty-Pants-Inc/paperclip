import { and, eq, isNull, sql } from "drizzle-orm";
import { providerInputRedactor } from "../../../services/provider-input-redaction.js";
import { agentWakeupRequests, databaseClientErrorCode, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { agentRunWritesRevoked } from "../../../agent-run-cancellation.js";
import { logger } from "../../../middleware/logger.js";
import { isConversationReset } from "../../../services/agent-conversations.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { logActivity } from "../../../services/activity-log.js";
import { instanceSettingsService } from "../../../services/instance-settings.js";
import { notifyNativeSteeringOwner, readNativeSteeringOwner } from "../../../services/native-runtime/native-steering-delivery.js";
import { queuedInteractionId } from "../../../services/queued-interaction-response.js";
import { createAutomaticQueuedCommentSteering, createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments, resumePendingManualSteer } from "./queued-comment-board-postgres.js";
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
    do {
      state.requested = false;
      for (;;) {
        const accepted = await steerCommittedQueuedComment(db, scope);
        if (!accepted) break;
      }
    } while (state.requested);
  })().catch(error => {
    // Drizzle exceptions can contain private input in SQL parameters or in the driver cause.
    logger.warn({ issueId: scope.issueId, sqlState: steeringSqlState(error) }, "automatic queued-comment steering left input pending");
  });
  void state.promise.finally(() => {
    if (drains.get(key) !== state) return;
    drains.delete(key);
    if (state.requested) void reconsiderQueuedCommentSteering(db, scope);
  });
  return state.promise;
}

/** The steering request this worker sends: an automatic one, so every locked recheck applies the automatic
 * delivery rules (the chat fence before a run's first reply), never a person's Steer rules. */
export function automaticSteeringInput<Input extends Omit<SteerQueuedCommentInput, "automatic">>(input: Input) {
  return { ...input, automatic: true as const };
}

export async function steerCommittedQueuedComment(
  db: Db,
  scope: SteeringScope & { commentId?: string },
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
  const head = await findAutomaticSteeringHead(db, row.issue, row.run, !split);
  if (!head) return;
  if (split && !await readNativeSteeringOwner(db, { issue: row.issue, targetRunId: row.run.id })) {
    await notifyNativeSteeringOwner(db, row.run.id);
    return;
  }
  const { answeredByUserId } = head;
  const isAnswer = answeredByUserId !== undefined;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, head.queueId), eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
  ));
  if (!wake || wake.payload?.issueId !== scope.issueId ||
      !isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)) return;
  if (isAnswer && (!answeredByUserId || split || queuedInteractionId(wake.payload) !== head.commentId ||
      wake.payload?.interactionStatus !== "answered")) return;
  if (!isAnswer && wake.payload?.mutation === "interaction") return;
  const comment = isAnswer ? undefined : (await db.select().from(issueComments).where(and(
    eq(issueComments.id, head.commentId), eq(issueComments.issueId, scope.issueId),
    eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt),
  )))[0];
  if (!isAnswer && !comment) return;
  if (!comment?.authorAgentId && process.env.PAPERCLIP_AGENT_CHAT_STEERING === "false") return;
  if (comment && (comment.chatDeliveryIntent?.mode || comment.chatDeliveryIntent?.state === "withdrawn" ||
      isConversationReset(comment.body))) return;
  const userId = answeredByUserId ?? comment?.authorUserId;
  const actor = comment?.authorAgentId
    ? { actorType: "agent" as const, actorId: comment.authorAgentId, agentId: comment.authorAgentId,
      runId: comment.createdByRunId, agentApiKeyId: null }
    : userId
      ? { actorType: "user" as const, actorId: userId, agentId: null, runId: null, agentApiKeyId: null }
      : null;
  if (!actor) return;
  const allowLegacyAgentTurn = !split && comment?.authorType === "agent" &&
    Boolean(comment.authorAgentId) && actor.actorType === "agent" && actor.agentId === comment.authorAgentId &&
    comment.authorAgentId !== row.issue.assigneeAgentId &&
    (!row.issue.conversationAgentId || process.env.PAPERCLIP_AGENT_CHAT_STEERING === "true");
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
  const input = automaticSteeringInput({ issue: row.issue, actor, queueId: head.queueId, revision: board.revision,
    targetRunId: row.run.id, commentId: head.commentId });
  const accepted = split
    ? await createAutomaticQueuedCommentSteering(db)(input)
    : await createBoardQueuedCommentSteering(db, {
      requireQueueHead: true, includeAnswersInQueueHead: true, allowLegacyAgentTurn,
      ...(isAnswer ? { automaticAnswer: true as const } : {}),
    })(input);
  await logActivity(db, { companyId: scope.companyId, ...actor, action: "issue.queued_comment_steered",
    entityType: "issue", entityId: scope.issueId, details: { commentId: head.commentId, targetRunId: row.run.id,
      turnId: accepted.turnId, duplicate: accepted.duplicate, automatic: true } });
  return accepted;
}
