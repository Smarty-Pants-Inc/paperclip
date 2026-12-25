import { and, asc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { issueService } from "../issues.js";
import { systemNoticePresentation } from "../recovery/notice-format.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import type { SavedDecision } from "./handed-back-input-authority.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** The debug-trace setting of a run, for the run that takes its place. A saved wake is not asked for it again. */
const traceSetting = (context: Record<string, unknown>) => Object.fromEntries(["debug", "providerTraceRequestedBy", "providerTraceRequestSource"]
  .filter(name => context[name] != null).map(name => [name, context[name]]));

/** The payload mark of input a run handed back unsent: saved input, not a new person's act. */
const HANDED_BACK_INPUT_KEY = "handedBackInput";

/** The board decision a handed-back receipt was saved under, or null for any other wake. */
export function handedBackDecision(wakeId: string, payload: unknown): SavedDecision | null {
  const mark = record(record(payload)[HANDED_BACK_INPUT_KEY]);
  if (typeof mark.sourceRunId !== "string" || typeof mark.status !== "string" || typeof mark.statusVersion !== "number") return null;
  return { wakeId, sourceRunId: mark.sourceRunId, kind: "comment", status: mark.status, statusVersion: mark.statusVersion,
    lastStatusDecisionId: typeof mark.lastStatusDecisionId === "string" ? mark.lastStatusDecisionId : null };
}

/** Promotion does not make a returned message new. Under the task lock, compare the block
 * with the receipt again before taking the wait and before reserving the first turn. */
export async function newerBlockHoldsReturnedMessage(tx: Pick<Db, "select">,
  task: Pick<typeof issues.$inferSelect, "id" | "status" | "statusVersion" | "lastStatusDecisionId">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "wakeupRequestId">) {
  if (task.status !== "blocked" || !run.wakeupRequestId) return false;
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.id, run.wakeupRequestId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`));
  const saved = handedBackDecision(run.wakeupRequestId, wake?.payload);
  return saved !== null && (saved.status !== task.status || saved.statusVersion !== task.statusVersion
    || saved.lastStatusDecisionId !== task.lastStatusDecisionId);
}

/** An open task that waits for no other one: the product's own recovery starts its next run. */
export async function taskGoesOnByItself(db: Db, companyId: string, issueId: string): Promise<boolean> {
  const [task] = await db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  return task !== undefined && ["todo", "in_progress"].includes(task.status)
    && (await issueService(db).getDependencyReadiness(issueId, db)).isDependencyReady;
}

/** Only beside the one saved receipt, under the task and run locks. No new wake. An open task that nothing holds is started
 * once more by the product's own recovery, which answers the message: then there is nothing to ask for. */
export async function sayReplacementFailed(tx: Parameters<typeof insertIssueComment>[0], companyId: string, issueId: string) {
  if (await taskGoesOnByItself(tx as unknown as Db, companyId, issueId)) return;
  await insertIssueComment(tx, { companyId, issueId,
    body: "The next run also stopped before it could answer your saved message. Send a new message to try again.",
    presentation: systemNoticePresentation({ tone: "warning", title: "Couldn't answer your message" }) });
}

/** A person's messages that this run would hand back, in their order, or null when it owes none. Read under the task's lock. */
export async function messagesOwed(tx: Db, input: { run: typeof heartbeatRuns.$inferSelect; issueId: string }) {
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
  // Only a signed-in person's live message is owed; the waiter's own context is not a delivery of it. Keep the
  // person's queued order (the run's and wakes' own id order), never a re-sort.
  const live = new Map((await tx.select({ id: issueComments.id, authorUserId: issueComments.authorUserId }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, candidates),
    eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), sql`nullif(trim(${issueComments.body}), '') is not null`,
  ))).map(comment => [comment.id, comment.authorUserId!]));
  const ids = candidates.filter(id => live.has(id) && !owned.has(id));
  if (!ids.length) return null;
  return { claims, context, live, ids };
}

/**
 * A refused waiter that ended at its bound (endRefusedOwnerWaitAtBound) sent no provider turn. Its own claimed wake,
 * and the wakes merged into it, can be a person's messages: they started the run, and the run never sent them. Before
 * that claim settles, hand the still-owed messages back once, in their order, as one saved receipt: the failed run's
 * pre-dispatch input handback (`continuous-unanswered:<run>`, as native-predispatch-input.ts), marked as handed back
 * (`handedBackInput`, with the task's board decision it was saved under), not a new person's act. Nothing starts
 * here: the saved-receipt worker offers it as the task's next turn under the task's lock, and only while it is still
 * current (handed-back-input-authority.ts); a newer block, a Stop or a hold keeps it saved. Messages a live run or another
 * saved wake already carries stay theirs, and the rest keep the person's queued order. Written under the end's row
 * locks (task, coordinator, run); returns the receipt's id, or null when nothing is owed.
 */
export async function handBackRefusedWaiterMessages(tx: Db, input: {
  run: typeof heartbeatRuns.$inferSelect; issueId: string;
}): Promise<string | null> {
  const { run, issueId } = input;
  const key = `continuous-unanswered:${run.id}`;
  const owed = await messagesOwed(tx, input);
  if (!owed) return null;
  const { claims, context, live, ids } = owed;
  const own = claims.find(claim => claim.id === run.wakeupRequestId);
  // A replacement that also waited gets no further automatic turn. Use the normal failed-start
  // receipt so Retry or new input can still carry the unanswered comment.
  const replacement = own && handedBackDecision(own.id, own.payload);
  const requestedAt = own?.requestedAt ?? run.createdAt;
  const [task] = await tx.select({ status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId })
    .from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)));
  if (!task) return null;
  const [receipt] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId,
    source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
    payload: withQueuedCommentIdsInWakePayload({ issueId, mutation: "comment", preDispatchSourceRunId: run.id,
      ...(replacement ? { preDispatchInputOnly: true } : { [HANDED_BACK_INPUT_KEY]: {
        sourceRunId: run.id, status: task.status, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId } }),
      _paperclipWakeContext: withQueuedCommentIdsInRunContext({ issueId, source: "issue.comment", wakeReason: "issue_commented",
        // Both receipts belong to the session that accepted this message, never to a later reset.
        ...(typeof context.conversationSessionGeneration === "number" ? { conversationSessionGeneration: context.conversationSessionGeneration } : {}),
        ...traceSetting(context) }, ids) }, ids),
    requestedByActorType: "user", requestedByActorId: live.get(ids.at(-1)!)!,
    // It stands for the waiter's own request, so it keeps that request's place in dispatch order.
    requestedAt, idempotencyKey: key,
  }).returning({ id: agentWakeupRequests.id });
  if (replacement) await sayReplacementFailed(tx, run.companyId, issueId);
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: receipt!.id });
  return receipt!.id;
}
