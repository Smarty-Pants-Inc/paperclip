import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, issueComments, type heartbeatRuns, type issues, type nativeRunFinalizations, type Db } from "@paperclipai/db";
import { allowsIssueInteractionWake, deriveCommentId, extractWakeCommentIds } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId } from "../queued-interaction-response.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** A comment starts its run on a task that waits for another one too, for an answer without a checkout. The run says so. */
export function answersCommentOnBlockedTask(run: Run): boolean {
  // An answered card, too. Its wake names the card and no comment.
  return run.contextSnapshot?.dependencyBlockedInteraction === true
    && (allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)
    || queuedInteractionId(run.contextSnapshot) !== null);
}

/** Under the claim's task, coordinator and run locks. Such a run stays let in while it waits for the session that another
 * server holds: the task was blocked when it was let in, and that is no reason to refuse it later. Only before its first
 * turn, only for the assignee, and only when the comment that started it still stands on this task. A claim handed back
 * after a failed preparation was checked before it was given, and nobody would end that run if it were refused now.
 * A task can wait for another one without saying "blocked". There a claim may have been given because nothing was open
 * then, so the comment is read again until the run was let in once, and one that was taken back before that no longer counts. */
export async function readBlockedTaskComment(tx: Db, task: Task, run: Run, owner: Owner): Promise<boolean> {
  const open = (NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(task.status);
  if ((!open && task.status !== "blocked") || task.checkoutRunId || task.assigneeAgentId !== run.agentId || run.status !== "running"
    || run.contextSnapshot?.issueId !== task.id || !answersCommentOnBlockedTask(run)
    || owner.attempt !== 0 || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(owner))) return false;
  // A person's answer to this agent's card is let in like a comment, for as long as it stands.
  if (queuedInteractionId(run.contextSnapshot) !== null && await isVerifiedDependencyInteractionResponse(tx, {
    companyId: run.companyId, issueId: task.id, agentId: run.agentId, context: run.contextSnapshot })) return true;
  if (!allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)) return false;
  const commentIds = [...new Set([...extractWakeCommentIds(run.contextSnapshot), deriveCommentId(run.contextSnapshot)!])];
  if (carriedOwnerWait(owner)) return true;
  if (open) {
    const [comment] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
      eq(issueComments.issueId, task.id), inArray(issueComments.id, commentIds), isNull(issueComments.deletedAt))).limit(1);
    if (!comment) return false;
  }
  const verified = (asker: { requestedByActorType?: string } = {}) => isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId,
    issueId: task.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot, runId: run.id, wakeupRequestId: run.wakeupRequestId, ...asker });
  if (await verified()) return true;
  // Comments saved while a turn was at work are joined into one request. It names who asked first and carries the latest
  // comment, so with two writers the two never match. Who asked must have written one of them: that one alone would do.
  if (commentIds.length < 2 || !run.wakeupRequestId) return false;
  const [joined] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).innerJoin(issueComments, and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id), inArray(issueComments.id, commentIds),
    or(and(eq(agentWakeupRequests.requestedByActorType, "user"), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId)),
      and(eq(agentWakeupRequests.requestedByActorType, "agent"), sql`${issueComments.authorAgentId}::text = ${agentWakeupRequests.requestedByActorId}`)),
  )).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`)).limit(1);
  // The rest of the check stays: the reason, its source, and that the latest comment is on this task.
  return Boolean(joined) && verified({ requestedByActorType: "system" });
}

/** A run for an answered card whose wait goes on through a failed preparation. */
export function carriedAnswerWait(run: Run, owner: Owner): boolean {
  return answersCommentOnBlockedTask(run) && queuedInteractionId(run.contextSnapshot) !== null && carriedOwnerWait(owner);
}
