import { and, eq, isNull } from "drizzle-orm";
import { issueComments, type heartbeatRuns, type issues, type nativeRunFinalizations, type Db } from "@paperclipai/db";
import { allowsIssueInteractionWake, deriveCommentId } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** A comment starts its run on a task that waits for another one too, for an answer without a checkout. The run says so. */
export function answersCommentOnBlockedTask(run: Run): boolean {
  return run.contextSnapshot?.dependencyBlockedInteraction === true
    && allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS);
}

/** Under the claim's task, coordinator and run locks. Such a run stays let in while it waits for the session that another
 * server holds: the task was blocked when it was let in, and that is no reason to refuse it later. Only before its first
 * turn, only for the assignee, and only when the comment that started it still stands on this task. A claim handed back
 * after a failed preparation was checked before it was given, and nobody would end that run if it were refused now.
 * A task can wait for another one without saying "blocked". There a claim may have been given because nothing was open
 * then, so the comment is read again each time, and one that was taken back no longer counts. */
export async function readBlockedTaskComment(tx: Db, task: Task, run: Run, owner: Owner): Promise<boolean> {
  const open = (NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(task.status);
  if ((!open && task.status !== "blocked") || task.checkoutRunId || task.assigneeAgentId !== run.agentId || run.status !== "running"
    || run.contextSnapshot?.issueId !== task.id || !answersCommentOnBlockedTask(run)
    || owner.attempt !== 0 || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(owner))) return false;
  if (open) {
    const [comment] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
      eq(issueComments.issueId, task.id), eq(issueComments.id, deriveCommentId(run.contextSnapshot)!), isNull(issueComments.deletedAt)));
    if (!comment) return false;
  } else if (carriedOwnerWait(owner)) return true;
  return isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId,
    contextSnapshot: run.contextSnapshot, runId: run.id, wakeupRequestId: run.wakeupRequestId });
}
