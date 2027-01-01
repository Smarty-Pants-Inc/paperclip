import { and, asc, eq, gte, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { conflict } from "../errors.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds, personAuthorSql } from "./queued-comment-delivery.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

type Task = Pick<typeof issues.$inferSelect, "companyId" | "id" | "assigneeAgentId" | "executionRunId" | "checkoutRunId" | "status">;
type Candidate = { runId: string; agentId: string; wakeId: string | null };

function unstarted(task: Task, runId: string, agentId: string) {
  return and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, agentId),
    eq(boundRunIssueIdSql(), task.id), eq(heartbeatRuns.status, "queued"), isNull(heartbeatRuns.startedAt), isNull(heartbeatRuns.finishedAt));
}

// A hint only. Never adopt this checkout for the caller: a rejected PATCH must leave it untouched.
export async function queuedCompletion(db: Db, task: Task, agentId: string, actorRunId?: string | null): Promise<Candidate | null> {
  const runId = task.executionRunId ?? task.checkoutRunId;
  if (!runId || runId === actorRunId || task.assigneeAgentId !== agentId || ["done", "cancelled"].includes(task.status) ||
      (task.checkoutRunId && task.checkoutRunId !== runId)) return null;
  const [run] = await db.select({ wakeId: heartbeatRuns.wakeupRequestId }).from(heartbeatRuns).where(unstarted(task, runId, agentId));
  return run ? { runId, agentId, wakeId: run.wakeId } : null;
}

export const completionConflict = () => conflict("The queued run or its task changed before completion. Nothing was closed.", {
  code: "issue_status_change_live_run",
});

// Comment POST commits under the same issue lock before deciding whom to wake. Include
// messages saved during this wait even if dispatch hasn't named them yet. Older comments
// still need a carrier; a note from a previous turn must not hold the task open forever.
async function assertNoWaitingComments(tx: Db, task: Task, agentId: string, queuedAt: Date, ids: unknown[]) {
  const commentIds = [...new Set(ids.filter((id): id is string => typeof id === "string" && isUuidLike(id)))];
  const { companyId, id: issueId } = task;
  const person = personAuthorSql(companyId, issueId);
  const comments = await tx.select({ id: issueComments.id, person }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    or(inArray(issueComments.id, commentIds),
      and(eq(issueComments.origin, "comment"), gte(issueComments.createdAt, queuedAt))),
    isNull(issueComments.deletedAt), or(person, ne(issueComments.authorAgentId, agentId))));
  const received = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds: comments.map(c => c.id) });
  const waiting = comments.filter(c => !received.has(c.id));
  if (!waiting.length) return;
  if (waiting.some(c => c.person)) {
    throw conflict("A person's unread comment is waiting for this run. Leave the task open.", { code: "person_message_waits" });
  }
  throw conflict("Another agent's unread comment is waiting for this run. Leave the task open.", { code: "agent_message_waits" });
}

// Under the issue lock, follow dispatch's issue -> wakes -> run order. Keep the run queued until the
// issue service has checked pending human input and accepted the entire write in this transaction.
export async function lockQueuedCompletion(tx: Db, task: Task, candidate: Candidate) {
  const { agentId, runId, wakeId } = candidate;
  if (task.assigneeAgentId !== agentId || (task.executionRunId ?? task.checkoutRunId) !== runId ||
      (task.checkoutRunId && task.checkoutRunId !== runId)) throw completionConflict();
  const wakes = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, agentId),
    or(eq(agentWakeupRequests.runId, runId), wakeId ? eq(agentWakeupRequests.id, wakeId) : undefined,
      and(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`))))
    .orderBy(asc(agentWakeupRequests.id)).for("update");
  const [run] = await tx.select().from(heartbeatRuns).where(unstarted(task, runId, agentId)).for("update");
  if (!run || run.wakeupRequestId !== wakeId) throw completionConflict();
  // A coalesced comment may still be named only on its wake, not on the original run.
  const contexts = [run.contextSnapshot, ...wakes.flatMap(({ payload }) => [payload, parseObject(payload?.[DEFERRED_WAKE_CONTEXT_KEY])])];
  await assertNoWaitingComments(tx, task, agentId, run.createdAt, contexts.flatMap(context =>
    [...queuedCommentIdsFromRunContext(context), context?.commentId, context?.wakeCommentId]));
  return run;
}
