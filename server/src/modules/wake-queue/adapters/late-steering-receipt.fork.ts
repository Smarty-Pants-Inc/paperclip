import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, runIdentityContexts, type Db } from "@paperclipai/db";
import { logger } from "../../../middleware/logger.js";
import { logActivity } from "../../../services/activity-log.js";
import { queuedCommentIdsFromWakePayload } from "../../../services/issue-queued-comment-queue.js";
import { boundRunIssueIdSql } from "../../../services/run-task-binding.js";
import { steeringMessageDigest, waitsAfterStop } from "../../../services/native-runtime/native-steering-delivery.js";
import { storedSteeringAcknowledgement } from "../../../services/run-identity.js";
import { parseObject } from "../domain/values.js";
import { createQueuedCommentSteeringAdapter, pressIsWaiting } from "./queued-comment-board-postgres.js";

type Scope = { companyId: string; agentId?: string } & ({ issueId: string } | { runId: string });

/**
 * Fork: takes the task's messages out of the queue that a running turn has, and that nobody waits for any more: the press of Steer
 * gave up before the model answered. What holds a message back from being sent (it waits for its press, a Queue choice, the agent's
 * own default) has no say here, for it was sent. Asked when a receipt arrives, when a press gives up, and before the end of a run
 * gives its waiting messages a run of their own. After that end nobody looks any more whether the run has answered them: what is still
 * queued then stays there, and gets its own run.
 */
export async function settleLateSteers(db: Db, scope: Scope): Promise<void> {
  const { companyId } = scope;
  const [task] = "issueId" in scope ? [{ issueId: scope.issueId }]
    : await db.select({ issueId: boundRunIssueIdSql() }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, companyId)));
  if (!task?.issueId) return;
  const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    scope.agentId ? eq(agentWakeupRequests.agentId, scope.agentId) : undefined, eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.issueId}`,
    sql`${agentWakeupRequests.payload}->'queuedSteeringReservations' <> '{}'::jsonb`));
  for (const wake of wakes) for (const [commentId, value] of Object.entries(parseObject(wake.payload?.queuedSteeringReservations))) {
    const sent = parseObject(value), runId = sent.targetRunId;
    if (typeof runId !== "string" || pressIsWaiting(runId, commentId)) continue;
    const receipt = await storedSteeringAcknowledgement(db, { companyId, runId, messageId: commentId },
      typeof sent.expectedTurnId === "string" ? sent.expectedTurnId : undefined);
    if (receipt) await settle(db, { companyId, issueId: task.issueId, queueId: wake.id, commentId, runId, sent, turnId: receipt.turnId,
      runEnds: "runId" in scope && scope.runId === runId })
      .catch(error => logger.warn({ runId, commentId, errorName: error instanceof Error ? error.name : typeof error }, "a late steering receipt left its message queued"));
  }
}

async function settle(db: Db, late: { companyId: string; issueId: string; queueId: string; commentId: string; runId: string;
  sent: Record<string, unknown>; turnId: string; runEnds: boolean }) {
  const { companyId, issueId, queueId, commentId, runId, sent, turnId, runEnds } = late;
  const [issue] = await db.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
  const [comment] = await db.select().from(issueComments).where(and(eq(issueComments.id, commentId), eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt)));
  if (!issue || !comment?.authorUserId || comment.authorAgentId) return;
  const actor = { actorType: "user" as const, actorId: comment.authorUserId, agentId: null, runId: null, agentApiKeyId: null };
  const settled = await createQueuedCommentSteeringAdapter(db, { noSessionRead: true, lateReceipt: true }).withLockedTarget(
    { issue, actor, queueId, revision: "", targetRunId: runId, commentId }, async (locked, tx, wake) => {
      const ids = queuedCommentIdsFromWakePayload(wake?.payload), saved = parseObject(parseObject(wake?.payload?.queuedSteeringReservations)[commentId]);
      if (locked.previousAcknowledgement.status === "acknowledged" || wake?.status !== "deferred_issue_execution" || !ids.includes(commentId) ||
          saved.targetRunId !== runId || saved.ownerId !== sent.ownerId || saved.expectedTurnId !== sent.expectedTurnId) return false;
      if (await waitsAfterStop(tx, { companyId, runId, commentId })) return false;
      const [run] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
      if (!runEnds && run?.status !== "running") return false;
      // Words that were changed after they were sent still wait.
      const [now] = await tx.select({ body: issueComments.body, updatedAt: issueComments.updatedAt }).from(issueComments)
        .where(and(eq(issueComments.id, commentId), isNull(issueComments.deletedAt)));
      if (!now || now.updatedAt.toISOString() !== saved.commentUpdatedAt || steeringMessageDigest(now.body) !== saved.messageDigest) return false;
      const [identity] = await tx.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId),
        eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.messageId, commentId), eq(runIdentityContexts.cause, "steering"))).limit(1);
      const accepted = await locked.acceptAcknowledgement({ identity: identity ?? null, turnId,
        combinedOpeningId: typeof saved.combinedOpeningId === "string" ? saved.combinedOpeningId : undefined, remainingIds: ids.filter(id => id !== commentId) });
      if (accepted === null) return false;
      // Older reservations have no record of the press. Attribute only the system's settlement then.
      return { userId: typeof saved.steerUserId === "string" ? saved.steerUserId : null, automatic: saved.automatic };
    });
  if (settled) await logActivity(db, { companyId, actorType: settled.userId ? "user" : "system", actorId: settled.userId ?? "late-steering-receipt",
    action: "issue.queued_comment_steered", entityType: "issue", entityId: issueId,
    details: { commentId, targetRunId: runId, turnId, duplicate: false,
      ...(typeof settled.automatic === "boolean" ? { automatic: settled.automatic } : {}) } });
}
