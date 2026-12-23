import { and, eq, inArray } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, issueComments, nativeRunnerCheckpoints, nativeRunResults,
  type Db, type heartbeatRuns, type issues, type nativeRunFinalizations } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { allowsIssueInteractionWake, deriveCommentId, readRunStartDecision } from "../../modules/run-dispatch/index.js";
import { startsPastOpenDependency } from "../heartbeat/queued-dependency-start.fork.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS } from "../issue-tree-control.js";
import { issueService } from "../issues.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS, waiterStopRecorded } from "./native-controller-recovery.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { nativeSessionProviderEvidence } from "./native-session-resume.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId">;

/** Under the claim's task, coordinator and run locks. A run that waits for the session another server holds has done nothing
 * yet, also when a preparation failed after that wait. So the question is the one its own wake was asked when it started,
 * read again: a comment starts a run on a blocked task and past an open dependency, an assignment only on the first. Every
 * other run, and one with a recorded Stop, keeps the stricter rule of a run that broke off. A stalled-blocker notice has a
 * check of its own (readStallWaiter). */
export async function startsAfterItsWait(tx: Db, task: Task, run: Run, owner: Owner, now: Date): Promise<boolean> {
  const context = run.contextSnapshot ?? {}, carried = carriedOwnerWait(owner);
  if (run.status !== "running" || !run.wakeupRequestId || run.processStartedAt || run.sessionIdAfter || context.issueId !== task.id
    || context.wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON
    || (task.executionRunId && task.executionRunId !== run.id) || (task.checkoutRunId && task.checkoutRunId !== run.id)
    || !run.runnerProfileJson?.nativeExecutionInput || run.runnerProfileJson.nativeControllerRecovery
    || parseObject(run.runnerProfileJson.sessionCheckpoint).activeTurnId != null
    || waiterStopRecorded(run) || nativeRunHasStopRequest(run.resultJson)
    || owner.attempt !== 0 || owner.failureDetail?.restartOnlyRouting || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carried)) return false;
  // At the bound of its wait a refused run ends and its message goes back in line (endRefusedOwnerWaitAtBound). That stays so.
  // The comment that the queue let past an open dependency on a blocked task is taken up there too, as before.
  const since = parseObject(owner.failureDetail.waitingForOwner).since;
  if (!carried && typeof since === "string" && now.getTime() - Date.parse(since) >= WARM_OWNER_HANDOVER_TIMEOUT_MS
    && !(task.status === "blocked" && context.dependencyBlockedInteraction === true)) return false;
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "claimed"))).for("update");
  if (wake?.payload?.issueId !== task.id || !await didNoProviderWork(tx, run)) return false;
  // The comment that started it still stands. A claim handed back after a failed preparation was checked before it was
  // given, and nobody would end that run if it were refused now.
  const commentId = allowsIssueInteractionWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS) ? deriveCommentId(context) : null;
  if (commentId && !carried && !(await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id)))).length) return false;
  if (!(await issueService(tx).getDependencyReadiness(task.id, tx)).isDependencyReady && !await startsPastOpenDependency(tx, run, task.id)) return false;
  return (await readRunStartDecision(tx, { companyId: run.companyId, runId: run.id, now }))?.stale === false;
}

/** No journal, result, turn, launch or provider event of its own. */
async function didNoProviderWork(tx: Db, run: Run): Promise<boolean> {
  const [journal] = await tx.select({ id: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [turn] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.started", "turn.completed"]))).limit(1);
  return !journal && !result && !turn && !await hasNativeExecutionStartEvidence(tx, run)
    && !(await nativeSessionProviderEvidence(tx, [run.id])).has(run.id);
}
