import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";

/** The wait a saved message shows after a person's Stop ended the run it woke before that run's first turn. */
export const STOPPED_RUN_MESSAGES_WAIT = {
  reason: "stopped_before_turn",
  message: "The run this message started was stopped before it read it. The message is saved for the agent's next turn.",
} as const;

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

function contextCommentIds(value: unknown): string[] {
  const context = record(value);
  return [...new Set([...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []), context.wakeCommentId, context.commentId]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id)))];
}

/**
 * A person's Stop of a run before its first turn hands back to their composer only the messages they wrote
 * (returnWakeComments). The run's cancel also ends its wake, which was the only receipt of any OTHER person's message
 * that woke it, so that message was kept in the thread but no longer owed to the agent. Those messages are saved here
 * as one deferred receipt, with the original author's authority and a wait the task's queue shows. It starts no run by
 * itself (the release drain does not promote work behind the acknowledged Stop); the agent's next turn adopts it.
 * Returns the saved message ids.
 */
export async function saveStoppedRunMessages(db: Db, input: { companyId: string; id: string }): Promise<string[]> {
  return db.transaction(async tx => {
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.id, input.id))).for("update");
    if (!run || run.status !== "cancelled") return [];
    const result = record(run.resultJson);
    if (result.cancelledByActorType !== "user" || result.firstTurnDispatchCommitted || readFirstTurnQueuedInputReceipt(run)) return [];
    const issueId = run.nativeIssueId ?? run.issueId ?? record(run.contextSnapshot).issueId;
    if (typeof issueId !== "string") return [];
    // A turn the provider took (or was sent) may have read the message; only a run stopped before any turn qualifies.
    const [turn] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      sql`${heartbeatRunEvents.eventType} like 'turn.%'`)).limit(1);
    if (turn) return [];
    const [wake] = run.wakeupRequestId ? await tx.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, run.wakeupRequestId))).limit(1) : [];
    // A chat source keeps its own resumer.
    if (wake?.idempotencyKey?.startsWith("chat-inbound:")) return [];
    const stop = record(result.personStop);
    const handedBack = new Set([...(Array.isArray(stop.returned) ? stop.returned : []),
      ...(Array.isArray(stop.returnedProvider) ? stop.returnedProvider : [])].filter((id): id is string => typeof id === "string"));
    const received = new Set(Object.keys(record(result.queuedSteeringAcknowledgements)));
    const ids = [...new Set([...contextCommentIds(run.contextSnapshot), ...(wake ? queuedCommentIdsFromWakePayload(wake.payload) : [])])]
      .filter(id => !handedBack.has(id) && !received.has(id));
    if (!ids.length) return [];
    // Only a person's own, still-present message is owed.
    const comments = await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId }).from(issueComments).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
      eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), sql`nullif(trim(${issueComments.body}), '') is not null`));
    const authors = new Map(comments.map(comment => [comment.id, comment.authorUserId!]));
    // Never a second copy: a message another receipt still carries, or one a run already delivered, is not saved again.
    const live = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    const carried = new Set(live.flatMap(row => [...queuedCommentIdsFromWakePayload(row.payload),
      ...contextCommentIds(record(row.payload)[DEFERRED_WAKE_CONTEXT_KEY])]));
    const delivered = await deliveredQueuedCommentIds(tx as unknown as Db, { companyId: run.companyId, issueId,
      agentId: run.agentId, commentIds: ids.filter(id => authors.has(id)) });
    const owed = ids.filter(id => authors.has(id) && !carried.has(id) && !delivered.has(id));
    if (!owed.length) return [];
    const idempotencyKey = `stopped-run-messages:${run.id}`;
    const [already] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.idempotencyKey, idempotencyKey))).limit(1);
    if (already) return [];
    const context = withQueuedCommentIdsInRunContext({ ...record(run.contextSnapshot), issueId }, owed);
    const payload = withQueuedCommentIdsInWakePayload({ ...record(wake?.payload), issueId, [DEFERRED_WAKE_CONTEXT_KEY]: context,
      executionWait: { ...STOPPED_RUN_MESSAGES_WAIT } }, owed);
    await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
      source: wake?.source ?? "automation", triggerDetail: wake?.triggerDetail ?? "system", reason: wake?.reason ?? "issue_commented",
      payload, status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: authors.get(owed.at(-1)!)!,
      idempotencyKey });
    return owed;
  });
}
