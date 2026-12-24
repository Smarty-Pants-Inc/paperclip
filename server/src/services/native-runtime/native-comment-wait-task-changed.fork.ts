import { and, desc, eq, gte, inArray, isNull, sql } from "drizzle-orm";
import { activityLog, issueComments, type heartbeatRuns, type issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { allowsIssueInteractionWake } from "../../modules/run-dispatch/index.js";
import { BLOCK_ATTRIBUTION_WINDOW_MS } from "../interruption-block-release.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, issueTreeControlService, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status"> & { completedAt?: Date | null };

/** Whether a person finished the task after this moment. Only an entry that changed the status counts: the server also writes down a
 * decision that finds the task finished already. The entry is written beside the change, by some routes just after it, so for a
 * moment nobody is known. */
async function finishedByPerson(tx: Db, task: Task, since: Date): Promise<boolean | null> {
  const [entry] = await tx.select({ actorType: activityLog.actorType }).from(activityLog).where(and(eq(activityLog.companyId, task.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id), eq(activityLog.action, "issue.updated"), gte(activityLog.createdAt, since),
    sql`'done' in (${activityLog.details}->>'status', ${activityLog.details}->>'toStatus', ${activityLog.details}->'changes'->'status'->>'to')
      and coalesce(${activityLog.details}->>'fromStatus', ${activityLog.details}->'_previous'->>'status', '') <> 'done'`))
    .orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  if (entry) return entry.actorType === "user";
  return task.completedAt && Date.now() - task.completedAt.getTime() < BLOCK_ATTRIBUTION_WINDOW_MS ? null : false;
}

type WaitingComment = { gone: boolean; pause: boolean; task: "open" | "reopens" | "closed" | "not_known_yet" };

/** Under the claim's locks: what a comment's run that waits for another server's session can still rely on.
 * `gone`: its writers deleted every comment that it carries. `pause`: a comment starts its run on a paused task too, and the pause
 * that stands is the one under which it was let in. A pause that a person has set since then holds it.
 * `task`: a person's comment reopens a task that an agent or the server has finished meanwhile, as when it waits behind a run on one
 * server. A person who finishes the task after the comment closes it, and a cancelled task isn't opened again. */
export async function readWaitingComment(tx: Db, task: Task, run: Run): Promise<WaitingComment> {
  const context = run.contextSnapshot, nothing: WaitingComment = { gone: false, pause: false, task: "open" };
  if (!context || !allowsIssueInteractionWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)) return nothing;
  const carried = queuedCommentIdsFromRunContext(context);
  if (typeof context.wakeCommentId === "string" && !carried.includes(context.wakeCommentId)) carried.push(context.wakeCommentId);
  if (!carried.length) return nothing;
  const standing = await tx.select({ at: issueComments.createdAt, person: issueComments.authorUserId, writtenBy: issueComments.createdByRunId })
    .from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id),
      inArray(sql`${issueComments.id}::text`, carried), isNull(issueComments.deletedAt))).orderBy(desc(issueComments.createdAt));
  if (!standing.length) return { ...nothing, gone: true };
  const words = standing.find(comment => comment.person && !comment.writtenBy), closed = ["done", "cancelled"].includes(task.status);
  const byPerson = closed && task.status === "done" && words ? await finishedByPerson(tx, task, words.at) : true;
  const letInUnder = (context.activeTreeHold as { holdId?: unknown } | null | undefined)?.holdId;
  return { gone: false, task: !closed ? "open" : byPerson === null ? "not_known_yet" : byPerson ? "closed" : "reopens",
    pause: context.treeHoldInteraction === true && typeof letInUnder === "string"
      && (await issueTreeControlService(tx).getActivePauseHoldGate(run.companyId, task.id))?.holdId === letInUnder
      && await isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId,
        contextSnapshot: context, runId: run.id, wakeupRequestId: run.wakeupRequestId }) };
}
