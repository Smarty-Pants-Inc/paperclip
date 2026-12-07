import { and, eq } from "drizzle-orm";
import { agentWakeupRequests, agents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { createSteerQueuedComment } from "../../modules/wake-queue/application/queued-comment-use-cases.js";
import { createQueuedCommentSteeringAdapter, readBoardQueuedComments } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { logActivity } from "../activity-log.js";
import { resolveSessionContinuity } from "./continued-session.js";
import { reconcileContinuousSessionInput } from "./continuous-session-input.js";
import { isAutomaticSteeringComment, isAutomaticSteeringWake } from "../../modules/wake-queue/domain/policy.js";

// Final publication can be replayed or observed concurrently. The queue mutation
// still owns durable idempotence; this only serializes local drain attempts.
const drains = new Map<string, Promise<void>>();

/** Reuse the board's FIFO queue and ACK/consumption path, never the release path.
 * beforeFirstReply is reserved for a persisted turn.started/turn.accepted event;
 * the board still has to confirm that the live turn is steerable.
 */
export async function drainContinuousPersonMessages(db: Db, scope: { companyId: string; issueId: string; runId: string; agentId: string },
  options: { beforeFirstReply?: boolean } = {}) {
  const key = `${scope.companyId}:${scope.runId}`;
  const pending = drains.get(key);
  if (pending) return pending;
  const work = drain(db, scope, options);
  drains.set(key, work);
  try { await work; } finally { if (drains.get(key) === work) drains.delete(key); }
}

/** A person's message posted while this issue's continuous Pi run is live: the same drain at once, not at the next
 * final. Paperclip's composer offers this by hand (Steer, heartbeat-internals.md :278-282); every guard stays in the
 * drain (owner, generation, Stop, /new, FIFO head, wake reason, the board's live probe and the durable ACK). A run that
 * cannot take it keeps the durable wake: it is delivered at the next drain point or as the next run. */
export async function drainPersonCommentAtPost(db: Db, scope: { companyId: string; issueId: string; agentId: string }) {
  const [row] = await db.select({ runId: issues.executionRunId }).from(issues)
    .where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId)));
  if (row?.runId) await drainContinuousPersonMessages(db, { ...scope, runId: row.runId }, { beforeFirstReply: true });
}

async function drain(db: Db, scope: { companyId: string; issueId: string; runId: string; agentId: string },
  options: { beforeFirstReply?: boolean }) {
  await reconcileContinuousSessionInput(db, scope);
  const steer = createSteerQueuedComment(createQueuedCommentSteeringAdapter(db, { requireQueueHead: true }));
  const actor = { actorType: "agent" as const, actorId: scope.agentId, agentId: scope.agentId,
    runId: scope.runId, agentApiKeyId: null };
  for (;;) {
    // These reads deliberately hold NO issue lock. Steering owns its transaction
    // and appends run events before taking its acknowledgement run-row lock.
    const [row] = await db.select({ run: heartbeatRuns, issue: issues, config: agents.adapterConfig, agentStatus: agents.status })
      .from(heartbeatRuns)
      .innerJoin(issues, and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId)))
      .innerJoin(agents, and(eq(agents.id, scope.agentId), eq(agents.companyId, scope.companyId)))
      .where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId),
        eq(heartbeatRuns.agentId, scope.agentId), eq(heartbeatRuns.nativeIssueId, scope.issueId)));
    if (!row || row.run.status !== "running" || row.run.runtimeMode !== "native" || agentRunWritesRevoked(row.run) || row.run.resultJson?.personStop ||
        row.issue.executionRunId !== scope.runId || row.issue.assigneeAgentId !== scope.agentId ||
        (row.issue.conversationAgentId && (row.issue.conversationAgentId !== scope.agentId || row.issue.conversationState !== "active" ||
          row.run.contextSnapshot?.conversationSessionGeneration !== row.issue.conversationSessionGeneration)) ||
        ["paused", "terminated", "pending_approval", "error"].includes(row.agentStatus) ||
        row.config.provider !== "pi_rpc" || resolveSessionContinuity("pi_rpc", row.config.sessionContinuity) !== "continuous" ||
        (!options.beforeFirstReply && !Object.keys((row.run.resultJson?.continuousReplies ?? {}) as object).length)) return;
    const board = await readBoardQueuedComments({ executor: db, issue: row.issue, activeRun: row.run, actor });
    const head = board.entries[0];
    // A recovery wait saved before admission is stale once this live run owns
    // the issue and can accept steering. Other waits and all owner/Stop/reset
    // guards remain authoritative; consume saved person input through its ACK.
    if (board.state !== "deferred" || (board.executionWait && board.executionWait.reason !== "execution_recovery") ||
        board.steeringDisposition !== "available" || !board.queueId ||
        !head || !isAutomaticSteeringComment(head.comment, scope.agentId) ||
        head.comment.body.trim() === "/new" || head.source?.requiresFreshSession) return;
    const [wake] = await db.select({ payload: agentWakeupRequests.payload, reason: agentWakeupRequests.reason }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, board.queueId), eq(agentWakeupRequests.companyId, scope.companyId),
      eq(agentWakeupRequests.agentId, scope.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    ));
    if (!wake || !isAutomaticSteeringWake(wake.reason, parseObject(wake.payload?._paperclipWakeContext))) return;
    const author = head.comment.authorAgentId
      ? { actorType: "agent" as const, actorId: head.comment.authorAgentId, agentId: head.comment.authorAgentId,
          runId: head.comment.createdByRunId ?? null, agentApiKeyId: null }
      : { actorType: "user" as const, actorId: head.comment.authorUserId!, agentId: null, runId: null, agentApiKeyId: null };
    if (!author.actorId) return;
    const accepted = await steer({ issue: row.issue, actor: author,
      queueId: board.queueId, commentId: head.comment.id, targetRunId: scope.runId, revision: board.revision });
    if (accepted.duplicate) return;
    await logActivity(db, { companyId: scope.companyId, actorType: "system", actorId: "continuous-person-drain",
      agentId: scope.agentId, runId: scope.runId, issueId: scope.issueId,
      action: "issue.queued_comment_steered", entityType: "issue", entityId: scope.issueId,
      details: { commentId: head.comment.id, queueId: board.queueId, targetRunId: scope.runId,
        turnId: accepted.turnId, automatic: true } });
    // Re-read after each ACK: edits, Stop, a reset head, or a competing sender
    // must take effect before the next message is delivered.
  }
}
