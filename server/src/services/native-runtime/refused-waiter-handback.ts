import { and, asc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * A refused waiter that ended at its bound (endRefusedOwnerWaitAtBound) sent no provider turn. Its own claimed wake,
 * and the wakes merged into it, can be a person's messages: they started the run, and the run never sent them. Before
 * that claim settles, hand the still-owed messages back once, in their order, as one saved receipt: the failed run's
 * pre-dispatch input handback (`continuous-unanswered:<run>`, as native-predispatch-input.ts), not input-only, so the
 * saved-receipt worker gives it the task's next turn under the task's lock and holds. Nothing starts here. Messages a
 * live run or another saved wake already carries stay theirs. Written under the end's row locks (task, coordinator,
 * run); returns the receipt's id, or null when nothing is owed.
 */
export async function handBackRefusedWaiterMessages(tx: Db, input: {
  run: typeof heartbeatRuns.$inferSelect; issueId: string;
}): Promise<string | null> {
  const { run, issueId } = input;
  const key = `continuous-unanswered:${run.id}`;
  if ((await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.idempotencyKey, key))).limit(1)).length) return null;
  const claims = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), inArray(agentWakeupRequests.status, ["claimed", "coalesced"]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  )).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id)).for("update");
  const context = record(run.contextSnapshot);
  const candidates = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId,
    ...claims.flatMap(claim => [...queuedCommentIdsFromWakePayload(claim.payload), record(claim.payload).commentId,
      record(record(claim.payload)._paperclipWakeContext).wakeCommentId])])]
    .filter((id): id is string => typeof id === "string" && uuid.test(id));
  if (!candidates.length) return null;
  // A live run of this task, or another saved wake, already owns what it carries.
  const owners = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), ne(heartbeatRuns.id, run.id),
    inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`));
  const saved = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const owned = new Set([...owners.flatMap(owner => [...queuedCommentIdsFromRunContext(owner.context), record(owner.context).wakeCommentId]),
    ...saved.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))]);
  // Only a signed-in person's live message is owed; the waiter's own context is not a delivery of it.
  const owed = (await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, candidates),
    eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), sql`nullif(trim(${issueComments.body}), '') is not null`,
  )).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).filter(comment => !owned.has(comment.id));
  if (!owed.length) return null;
  const ids = owed.map(comment => comment.id);
  const own = claims.find(claim => claim.id === run.wakeupRequestId);
  const [receipt] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
    source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
    payload: withQueuedCommentIdsInWakePayload({ issueId, mutation: "comment", preDispatchSourceRunId: run.id,
      _paperclipWakeContext: withQueuedCommentIdsInRunContext({ issueId, source: "issue.comment", wakeReason: "issue_commented" }, ids) }, ids),
    requestedByActorType: "user", requestedByActorId: owed.at(-1)!.authorUserId,
    // It stands for the waiter's own request, so it keeps that request's place in dispatch order.
    requestedAt: own?.requestedAt ?? run.createdAt, idempotencyKey: key,
  }).returning({ id: agentWakeupRequests.id });
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: receipt!.id });
  return receipt!.id;
}
