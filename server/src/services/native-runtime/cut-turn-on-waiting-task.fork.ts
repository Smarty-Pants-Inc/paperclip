import { and, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, approvals, heartbeatRuns, issueApprovals, issueComments, issues, issueThreadInteractions, personStopReceipts,
  type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { withInteractionDeliveryOrigin } from "../agent-interaction-delivery.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { issueService } from "../issues.js";
import { personStopOutcome } from "../person-stop-result.js";
import { readRunCancellation } from "../run-cancellation.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";

type Task = typeof issues.$inferSelect;
type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "status" | "createdAt" | "contextSnapshot" | "resultJson" | "wakeupRequestId">;

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** What a stop that somebody asked for leaves on its run, beside a person's own Stop. */
const REQUESTED_STOP_KEYS = ["startupCancellation", "nativeCancellation", "executionCancellation", "cancelledByActorType", "cancelledByUserId",
  "operatorInterrupted", "treeHoldTurnStop", "pauseTurnStop", "pauseStop", "personStopHeld", "reassignmentStopRequested"];

/** Read anew under the task's lock: a Stop can have been recorded since the caller read the run. */
async function stopWasAskedFor(tx: Db, run: Run): Promise<boolean> {
  const [row] = await tx.select({ result: heartbeatRuns.resultJson, receipt: sql<boolean>`exists (select 1 from ${personStopReceipts}
    where ${personStopReceipts.runId} = ${heartbeatRuns.id})` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  const result = record(row?.result);
  return !row || row.receipt || readRunCancellation(row.result)?.expected === true || personStopOutcome(result) !== null
    || (Array.isArray(result.personStopPresses) && result.personStopPresses.length > 0) || REQUESTED_STOP_KEYS.some(key => result[key] != null);
}

/** A person has to decide something on this task itself: they are its way on, or a card or an approval of it is open. */
async function waitsForPerson(tx: Db, task: Task): Promise<boolean> {
  const owner = task.unblockDescriptor?.owner;
  if (owner && !record(owner).agentId) return true;
  const [card] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, task.companyId), eq(issueThreadInteractions.issueId, task.id),
    eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition())).limit(1);
  if (card) return true;
  const [approval] = await tx.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, and(
    eq(approvals.id, issueApprovals.approvalId), eq(approvals.companyId, task.companyId))).where(and(
    eq(issueApprovals.companyId, task.companyId), eq(issueApprovals.issueId, task.id), inArray(approvals.status, ["pending", "revision_requested"]))).limit(1);
  return Boolean(approval);
}

/** Every task this one waits for is at work, by the rule that the task's own page uses, or the last of them ended while this run was there. Its open
 * subtasks count only when it waits for no other task by name. */
async function waitsForLiveWork(tx: Db, task: Task, run: Run): Promise<boolean> {
  const tasks = issueService(tx);
  const readiness = (await tasks.listDependencyReadiness(task.companyId, [task.id], tx)).get(task.id);
  const named = readiness?.blockerIssueIds ?? [], unfinished = readiness?.unresolvedBlockerIssueIds ?? [];
  const attention = !named.length || unfinished.length ? (await tasks.listBlockerAttention(task.companyId, [task], tx,
    unfinished.length ? { onlyBlockerIds: new Set(unfinished) } : {})).get(task.id) : null;
  if (attention?.unresolvedBlockerCount) return attention.coveredBlockerCount === attention.unresolvedBlockerCount;
  if (unfinished.length) return false;
  const [ended] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, task.companyId),
    named.length ? inArray(issues.id, named) : eq(issues.parentId, task.id), eq(issues.status, "done"), gt(issues.completedAt, run.createdAt))).limit(1);
  return Boolean(ended);
}

/**
 * A turn was cut off although nobody asked for that, on a task that was Blocked already. The committed cancellation decides nothing for the task,
 * and there is nothing to reconcile: the task goes on when the work it waits for wakes it. A hold for the board would refuse that wake, and every
 * message. Call it under the task's lock, after the cancellation is committed. `released`: an earlier release has let this run go, and
 * something saved since then asks for the task's next turn.
 */
export async function cutTurnNeedsNoHold(tx: Db, task: Task, run: Run, released = false): Promise<boolean> {
  if (run.status !== "cancelled" || task.status !== "blocked" || task.assigneeAgentId !== run.agentId || await stopWasAskedFor(tx, run)) return false;
  return released || (!await waitsForPerson(tx, task) && await waitsForLiveWork(tx, task, run));
}

/**
 * The cut turn was to answer these messages, also the ones that joined it while it ran. Save them once more as the request they were, in its old
 * place in the line, so that the task's queue sends them in the same conversation. Each message only once: when that turn is cut as well, it is not
 * sent a third time. Words of the task's own agent and the server's notices are no such messages, and a linked chat sends its own again.
 */
export async function askAgainAfterCut(tx: Db, task: Task, run: Run): Promise<void> {
  const context = record(run.contextSnapshot), idempotencyKey = `cut-turn:${run.id}`;
  const askedAgain = Array.isArray(context.cutTurnCommentIds) ? context.cutTurnCommentIds.filter((id): id is string => typeof id === "string") : [];
  const joined = Object.entries(record(record(run.resultJson).queuedSteeringAcknowledgements)).filter(([, receipt]) => record(receipt).status === "acknowledged");
  const carried = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId,
    ...readFirstTurnQueuedInputReceipt(run)?.commentIds ?? [], ...joined.map(([id]) => id)])]
    .filter((id): id is string => typeof id === "string" && UUID.test(id) && !askedAgain.includes(id));
  if (!carried.length || !run.wakeupRequestId || task.conversationAgentId || task.originKind === "chat_channel") return;
  const wakes = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    or(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.idempotencyKey, idempotencyKey))));
  const own = wakes.find(wake => wake.id === run.wakeupRequestId);
  if (!own || own.idempotencyKey?.startsWith("chat-inbound:") || wakes.some(wake => wake.idempotencyKey === idempotencyKey)) return;
  const written = new Map((await tx.select().from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id),
    inArray(issueComments.id, carried), isNull(issueComments.deletedAt), sql`nullif(btrim(${issueComments.body}), '') is not null`,
    or(and(eq(issueComments.authorType, "user"), isNull(issueComments.createdByRunId), sql`${issueComments.authorUserId} is not null`),
      and(eq(issueComments.authorType, "agent"), sql`${issueComments.authorAgentId} <> ${run.agentId}`))))).map(comment => [comment.id, comment]));
  const ids = carried.filter(id => written.has(id)), last = written.get(ids.at(-1) ?? "");
  if (!last) return;
  const author = last.authorUserId ?? last.authorAgentId!, sameAuthor = own.requestedByActorId === author;
  const [saved] = await tx.insert(agentWakeupRequests).values({ companyId: run.companyId, agentId: run.agentId, source: own.source,
    triggerDetail: own.triggerDetail, reason: "issue_commented", status: "deferred_issue_execution",
    payload: withInteractionDeliveryOrigin(withQueuedCommentIdsInWakePayload({ issueId: task.id, mutation: "comment",
      _paperclipWakeContext: { issueId: task.id, taskId: task.id, source: "issue.comment", wakeReason: "issue_commented",
        cutTurnCommentIds: [...askedAgain, ...ids] } }, ids), last.authorType, author, sameAuthor ? record(own.payload).interactionOrigin : undefined),
    requestedByActorType: last.authorType, requestedByActorId: author, requestedAt: own.requestedAt, idempotencyKey,
  }).returning({ id: agentWakeupRequests.id });
  await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: saved!.id });
}
