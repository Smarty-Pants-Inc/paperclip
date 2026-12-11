import { and, eq, isNull } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { agentRunWritesRevoked } from "../../../agent-run-cancellation.js";
import { isConversationReset } from "../../../services/agent-conversations.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { logActivity } from "../../../services/activity-log.js";
import { instanceSettingsService } from "../../../services/instance-settings.js";
import { createAutomaticQueuedCommentSteering, createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments } from "./queued-comment-board-postgres.js";
import { notifyNativeSteeringOwner, readNativeSteeringOwner } from "../../../services/native-runtime/native-steering-delivery.js";
import { parseObject } from "../domain/values.js";
import { isAutomaticSteeringWake } from "../domain/policy.js";

type SteeringScope = { companyId: string; issueId: string; agentId: string };
type SteeringDrain = { requested: boolean; promise: Promise<void> };
const drains = new Map<string, SteeringDrain>();

function steeringScopeKey(scope: SteeringScope): string {
  return `${scope.companyId}:${scope.issueId}:${scope.agentId}`;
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
  })();
  void state.promise.catch(error => {
    console.warn("automatic queued-comment steering left input pending", { issueId: scope.issueId, error });
  }).finally(() => {
    if (drains.get(key) !== state) return;
    drains.delete(key);
    if (state.requested) void reconsiderQueuedCommentSteering(db, scope);
  });
  return state.promise;
}

export async function steerCommittedQueuedComment(
  db: Db,
  scope: SteeringScope & { commentId?: string },
) {
  const [row] = await db.select({ issue: issues, run: heartbeatRuns }).from(issues)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issues.executionRunId), eq(heartbeatRuns.companyId, issues.companyId),
      eq(heartbeatRuns.agentId, issues.assigneeAgentId)))
    .where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId), eq(issues.assigneeAgentId, scope.agentId)));
  if (!row || row.run.status !== "running" || agentRunWritesRevoked(row.run) || row.run.resultJson?.personStop) return;
  const head = await findAutomaticSteeringHead(db, row.issue, row.run);
  if (!head) return;
  // With cross-process work only the run's owner holds its live session. Any other process
  // (the API that saved the input) wakes that owner, whose steering worker reconsiders here.
  if (crossProcessWorkEnabled() && !await readNativeSteeringOwner(db, { issue: row.issue, targetRunId: row.run.id,
    queueId: head.queueId, commentId: head.commentId } as Parameters<typeof readNativeSteeringOwner>[1])) {
    await notifyNativeSteeringOwner(db, row.run.id);
    return;
  }
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, head.queueId), eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
  ));
  const [comment] = await db.select().from(issueComments).where(and(
    eq(issueComments.id, head.commentId), eq(issueComments.issueId, scope.issueId),
    eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt),
  ));
  if (!wake || !comment || !isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext), wake.source)) return;
  if (!comment.authorAgentId && process.env.PAPERCLIP_AGENT_CHAT_STEERING === "false") return;
  if (comment.chatDeliveryIntent?.mode || comment.chatDeliveryIntent?.state === "withdrawn") return;
  if (comment.body.trim() === "/new" || isConversationReset(comment.body)) return;
  const actor = comment.authorAgentId
    ? { actorType: "agent" as const, actorId: comment.authorAgentId, agentId: comment.authorAgentId,
      runId: comment.createdByRunId, agentApiKeyId: null }
    : comment.authorUserId
      ? { actorType: "user" as const, actorId: comment.authorUserId, agentId: null, runId: null, agentApiKeyId: null }
      : null;
  if (!actor) return;
  const allowLegacyAgentTurn = !crossProcessWorkEnabled() && comment.authorType === "agent" &&
    Boolean(comment.authorAgentId) && actor.actorType === "agent" && actor.agentId === comment.authorAgentId &&
    comment.authorAgentId !== row.issue.assigneeAgentId &&
    (!row.issue.conversationAgentId || process.env.PAPERCLIP_AGENT_CHAT_STEERING === "true");
  const queueState = { wake, state: "deferred" as const, queueRun: null };
  const board = await readBoardQueuedComments({ executor: db, issue: row.issue, activeRun: row.run, actor, queueState });
  if (board.state !== "deferred" || board.steeringDisposition !== "available" || board.queueId !== head.queueId ||
      board.targetRunId !== row.run.id || !board.entries.some(entry => entry.comment.id === head.commentId) ||
      board.entries.some(({ comment: item }) => isConversationReset(item.body))) return;
  if (comment.authorUserId && (await instanceSettingsService(db).getExperimental()).enableQueuedMessageSteerCountdown) return;
  const input = { issue: row.issue, actor, queueId: head.queueId, revision: board.revision, targetRunId: row.run.id, commentId: head.commentId };
  // The switch on: the owner's sender (THE RULE's three steps). Switch off: the board path, unchanged.
  const accepted = crossProcessWorkEnabled()
    ? await createAutomaticQueuedCommentSteering(db)(input)
    : await createBoardQueuedCommentSteering(db, { requireQueueHead: true, allowLegacyAgentTurn })(input);
  await logActivity(db, { companyId: scope.companyId, ...actor, action: "issue.queued_comment_steered",
    entityType: "issue", entityId: scope.issueId, details: { commentId: head.commentId, targetRunId: row.run.id,
      turnId: accepted.turnId, duplicate: accepted.duplicate, automatic: true } });
  return accepted;
}
