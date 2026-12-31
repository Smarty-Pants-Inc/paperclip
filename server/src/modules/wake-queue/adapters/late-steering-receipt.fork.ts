import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, heartbeatRunEvents, issueComments, issues, runIdentityContexts, type Db } from "@paperclipai/db";
import { logger } from "../../../middleware/logger.js";
import { logActivity } from "../../../services/activity-log.js";
import { queuedCommentIdsFromWakePayload } from "../../../services/issue-queued-comment-queue.js";
import { boundRunIssueIdSql } from "../../../services/run-task-binding.js";
import { automaticSteeringSends, steeringMessageDigest, waitsAfterStop, type NativeSteeringCommand } from "../../../services/native-runtime/native-steering-delivery.js";
import { steeredInputDeliveryRecords } from "../../../services/queued-comment-delivery.js";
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
  if ("runId" in scope) await settleReadSteers(db, { companyId, issueId: task.issueId, runId: scope.runId });
}

/**
 * Fork: a chat message was sent into a turn and no receipt ever came. Once that run has ended well, its own record that the model
 * read the message, in the turn it was sent to, counts as the receipt: otherwise nobody gives the message back, and it counts as
 * delivered. The send is on record on the waiting request, or, with cross-process work, on the run.
 */
export async function settleReadSteers(db: Db, scope: { companyId: string; issueId: string; runId: string }) {
  // It runs before a reply is posted: a fault here never keeps the reply back.
  await settleReadSends(db, scope).catch(error =>
    logger.warn({ runId: scope.runId, errorName: error instanceof Error ? error.name : typeof error }, "could not settle the messages the model read"));
  // The run's result as it stands now: another finisher can have settled it since the caller read the run.
  const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId)));
  return run?.result;
}

async function settleReadSends(db: Db, { companyId, issueId, runId }: { companyId: string; issueId: string; runId: string }) {
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.conversationAgentId, heartbeatRuns.agentId), eq(issues.id, issueId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "succeeded")));
  if (!run) return;
  const wakes = await db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload} ? 'queuedSteeringReservations'`,
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const commands: NativeSteeringCommand[] = Array.isArray(run.result?.nativeSteeringCommands) ? run.result.nativeSteeringCommands : [];
  const sends = [
    ...wakes.flatMap(wake => Object.entries(parseObject(wake.payload?.queuedSteeringReservations)).map(([commentId, value]) => ({ commentId, sent: parseObject(value) }))
      .filter(({ sent }) => sent.targetRunId === runId).map(({ commentId, sent }) => ({ commentId, queueId: wake.id, turnId: sent.expectedTurnId, sent }))),
    // "rejected" does not prove that nothing was sent: the read record below decides.
    ...automaticSteeringSends(run.result).filter(send => send.state !== "acknowledged").map(({ commentId, queueId, turnId, combinedOpeningId }) =>
      ({ commentId, queueId, turnId, sent: { combinedOpeningId, automatic: true } as Record<string, unknown> })),
    ...commands.filter(command => command.state !== "acknowledged").map(({ input, turnId, combinedOpeningId, authority }) =>
      ({ commentId: input.commentId, queueId: input.queueId, turnId, sent: { combinedOpeningId, steerUserId: authority.userId, automatic: false } as Record<string, unknown> })),
  ];
  // Leave actual receipts to their sender and the late receipt path. Check them in the same read as the input events.
  const entries = await steeredInputDeliveryRecords(db, { companyId, issueId, agentId: run.agentId, commentIds: sends.map(send => send.commentId), runIds: [runId],
    commentCondition: sql`not exists (select 1 from ${heartbeatRunEvents} receipt where receipt.company_id = ${companyId} and receipt.run_id = ${runId}
      and receipt.event_type = 'item.completed' and receipt.source_event_id is not null
      and receipt.payload#>>'{prpEvent,payload,kind}' = 'steering_acknowledgement'
      and receipt.payload#>>'{prpEvent,itemId}' like '%:steer:' || ${issueComments.id}::text
      and receipt.payload#>>'{prpEvent,turnId}' = ${heartbeatRunEvents.payload}#>>'{prpEvent,turnId}')` });
  // Each write needs its own locked recheck. Two entries may share the same wake.
  for (const { commentId, queueId, turnId, sent } of sends) {
    const read = entries.find(entry => entry.id === commentId && entry.turnId === turnId);
    if (!read?.turnId) continue;
    await settle(db, { companyId, issueId, queueId, commentId, runId, sent, turnId: read.turnId, runEnds: true, read })
      .catch(error => logger.warn({ runId, commentId, errorName: error instanceof Error ? error.name : typeof error }, "a message the model read stayed queued"));
  }
}

async function settle(db: Db, late: { companyId: string; issueId: string; queueId: string; commentId: string; runId: string;
  sent: Record<string, unknown>; turnId: string; runEnds: boolean; read?: { at: Date; seq: number } }) {
  const { companyId, issueId, queueId, commentId, runId, sent, turnId, runEnds, read } = late;
  const [issue] = await db.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
  const [comment] = await db.select().from(issueComments).where(and(eq(issueComments.id, commentId), eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt)));
  if (!issue || !comment?.authorUserId || comment.authorAgentId) return;
  const actor = { actorType: "user" as const, actorId: comment.authorUserId, agentId: null, runId: null, agentApiKeyId: null };
  const settled = await createQueuedCommentSteeringAdapter(db, { noSessionRead: true, lateReceipt: true }).withLockedTarget(
    { issue, actor, queueId, revision: "", targetRunId: runId, commentId }, async (locked, tx, wake) => {
      const ids = queuedCommentIdsFromWakePayload(wake?.payload), saved = parseObject(parseObject(wake?.payload?.queuedSteeringReservations)[commentId]);
      // A send recorded on the run has no record on the waiting request.
      const reserved = sent.targetRunId !== undefined, kept = reserved ? saved : sent;
      if (locked.previousAcknowledgement.status === "acknowledged" || wake?.status !== "deferred_issue_execution" || !ids.includes(commentId) ||
          reserved && (saved.targetRunId !== runId || saved.ownerId !== sent.ownerId || saved.expectedTurnId !== sent.expectedTurnId)) return false;
      if (await waitsAfterStop(tx, { companyId, runId, commentId })) return false;
      const [run] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
      if (!runEnds && run?.status !== "running") return false;
      // Words that were changed after they were sent still wait.
      const [now] = await tx.select({ body: issueComments.body, updatedAt: issueComments.updatedAt }).from(issueComments)
        .where(and(eq(issueComments.id, commentId), isNull(issueComments.deletedAt)));
      if (!now || reserved && (now.updatedAt.toISOString() !== saved.commentUpdatedAt || steeringMessageDigest(now.body) !== saved.messageDigest)) return false;
      // The read record says nothing about whose accounts the run uses: only a receipt accepts the sender's identity.
      const [identity] = read ? [] : await tx.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.companyId, companyId),
        eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.messageId, commentId), eq(runIdentityContexts.cause, "steering"))).limit(1);
      const accepted = await locked.acceptAcknowledgement({ identity: identity ?? null, turnId,
        combinedOpeningId: typeof kept.combinedOpeningId === "string" ? kept.combinedOpeningId : undefined, remainingIds: ids.filter(id => id !== commentId),
        ...(read ? { read: { at: read.at, afterEventSeq: read.seq } } : {}) });
      if (accepted === null) return false;
      // Older reservations have no record of the press. Attribute only the system's settlement then.
      return { userId: typeof kept.steerUserId === "string" ? kept.steerUserId : null, automatic: kept.automatic };
    });
  if (settled) await logActivity(db, { companyId, actorType: settled.userId ? "user" : "system", actorId: settled.userId ?? "late-steering-receipt",
    action: "issue.queued_comment_steered", entityType: "issue", entityId: issueId,
    details: { commentId, targetRunId: runId, turnId, duplicate: false,
      ...(typeof settled.automatic === "boolean" ? { automatic: settled.automatic } : {}) } });
}
