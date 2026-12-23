import type { heartbeatRuns, issues, nativeRunFinalizations, Db } from "@paperclipai/db";
import { allowsIssueInteractionWake } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** A comment starts its run on a task that waits for another one too, for an answer without a checkout. The run says so. */
export function answersCommentOnBlockedTask(run: Run): boolean {
  return run.contextSnapshot?.dependencyBlockedInteraction === true
    && allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS);
}

/** A comment starts its run on a paused task too, and the run says so when the pause stood already. */
function answersCommentOnPausedTask(run: Run): boolean {
  return run.contextSnapshot?.treeHoldInteraction === true && allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS);
}

/** Whether what lets no other run in (an open dependency, a pause) was there already when this one was let in. */
export function letInForComment(run: Run): boolean {
  return answersCommentOnBlockedTask(run) || answersCommentOnPausedTask(run);
}

/** Under the claim's task, coordinator and run locks. Such a run stays let in while it waits for the session that another
 * server holds: the task was blocked, waited for another one or was paused when it was let in, and that is no reason to refuse it later. Only before its first
 * turn, only for the assignee, and only when the comment that started it still stands on this task. A claim handed back
 * after a failed preparation is asked the same again; if it is refused, the bound of the wait it carries ends the run.
 * Says what does not refuse it: the open dependency, with the blocked status it brings, and the pause. */
export async function readCommentInput(tx: Db, task: Task, run: Run, owner: Owner): Promise<{ dependency: boolean; pause: boolean }> {
  const none = { dependency: false, pause: false };
  if ((task.checkoutRunId && task.checkoutRunId !== run.id) || task.assigneeAgentId !== run.agentId || run.status !== "running"
    || run.contextSnapshot?.issueId !== task.id || !letInForComment(run)
    || owner.attempt !== 0 || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(owner))) return none;
  const comment = await isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId,
    contextSnapshot: run.contextSnapshot, runId: run.id, wakeupRequestId: run.wakeupRequestId });
  return { pause: comment && answersCommentOnPausedTask(run),
    dependency: comment && !task.checkoutRunId && answersCommentOnBlockedTask(run) };
}
