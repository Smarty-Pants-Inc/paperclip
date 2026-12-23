import type { heartbeatRuns, issues, nativeRunFinalizations, Db } from "@paperclipai/db";
import { allowsIssueInteractionWake } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId } from "../queued-interaction-response.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** A comment, and a person's answer to the agent's card, start their run on a task that waits for another one too, for an
 * answer without a checkout. The run says so. The answer's wake names its card and no comment. */
export function answersPersonOnBlockedTask(run: Run): boolean {
  return run.contextSnapshot?.dependencyBlockedInteraction === true
    && (allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)
      || queuedInteractionId(run.contextSnapshot) !== null);
}

/** Under the claim's task, coordinator and run locks. Such a run stays let in while it waits for the session that another
 * server holds: the task was blocked when it was let in, and that is no reason to refuse it later. Only before its first
 * turn, only for the assignee, and only when the comment or the answered card that started it still stands on this task. A claim handed back
 * after a failed preparation was checked before it was given, and nobody would end that run if it were refused now. */
export async function readBlockedTaskInput(tx: Db, task: Task, run: Run, owner: Owner): Promise<boolean> {
  if (task.status !== "blocked" || task.checkoutRunId || task.assigneeAgentId !== run.agentId || run.status !== "running"
    || run.contextSnapshot?.issueId !== task.id || !answersPersonOnBlockedTask(run)
    || owner.attempt !== 0 || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(owner))) return false;
  return carriedOwnerWait(owner) || await isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId,
    contextSnapshot: run.contextSnapshot, runId: run.id, wakeupRequestId: run.wakeupRequestId })
    || isVerifiedDependencyInteractionResponse(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId, context: run.contextSnapshot });
}
