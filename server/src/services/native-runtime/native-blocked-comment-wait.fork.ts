import { and, eq, isNull } from "drizzle-orm";
import { agentWakeupRequests, issueComments, type Db, type heartbeatRuns, type issues, type nativeRunFinalizations } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { allowsIssueInteractionWake, deriveCommentId, readRunStartDecision } from "../../modules/run-dispatch/index.js";
import { startsPastOpenDependency } from "../heartbeat/queued-dependency-start.fork.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { issueService } from "../issues.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS, waiterDidNoWork, waiterStopRecorded } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId">;

/** Under the claim's task, coordinator and run locks. A run that waits for the session another server holds has done nothing
 * yet, also when a preparation failed after that wait. So the question is the one its own wake was asked when it started,
 * read again: a comment starts a run on a blocked task and past an open dependency, an assignment only on the first. Every
 * other run, and one with a recorded Stop, keeps the stricter rule of a run that broke off. A stalled-blocker notice has a
 * check of its own (readStallWaiter). */
export async function startsAfterItsWait(tx: Db, task: Task, run: Run, owner: Owner, now: Date): Promise<boolean> {
  const context = run.contextSnapshot ?? {}, carried = carriedOwnerWait(owner);
  if (run.status !== "running" || !run.wakeupRequestId || run.processStartedAt || run.sessionIdAfter || context.issueId !== task.id
    || context.wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON || context.blockerStall != null
    || (task.executionRunId && task.executionRunId !== run.id) || (task.checkoutRunId && task.checkoutRunId !== run.id)
    || !run.runnerProfileJson?.nativeExecutionInput || run.runnerProfileJson.nativeControllerRecovery
    || parseObject(run.runnerProfileJson.sessionCheckpoint).activeTurnId != null
    || waiterStopRecorded(run)
    || owner.attempt !== 0 || owner.failureDetail?.restartOnlyRouting || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carried)) return false;
  const commentId = allowsIssueInteractionWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS) ? deriveCommentId(context) : null;
  const since = parseObject(owner.failureDetail.waitingForOwner).since;
  // With no named clock, or once it has run out, keep just the original blocked-comment exception.
  if (typeof since !== "string" || !Number.isFinite(Date.parse(since)) || now.getTime() - Date.parse(since) >= WARM_OWNER_HANDOVER_TIMEOUT_MS) {
    if (!commentId || task.status !== "blocked" || context.dependencyBlockedInteraction !== true || task.checkoutRunId
      || task.assigneeAgentId !== run.agentId || !await isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId,
        issueId: task.id, agentId: run.agentId, contextSnapshot: context, runId: run.id, wakeupRequestId: run.wakeupRequestId })) return false;
  }
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "claimed"))).for("update");
  if (wake?.payload?.issueId !== task.id || !await waiterDidNoWork(tx, run)) return false;
  // A deleted comment retains its row. Recheck even after a hand-back.
  if (commentId && !(await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id), isNull(issueComments.deletedAt)))).length) return false;
  if (!(await issueService(tx).getDependencyReadiness(task.id, tx)).isDependencyReady && !await startsPastOpenDependency(tx, run, task.id)) return false;
  return (await readRunStartDecision(tx, { companyId: run.companyId, runId: run.id, now }))?.stale === false;
}
