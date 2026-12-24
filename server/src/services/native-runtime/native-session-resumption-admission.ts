import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agents, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { issueService } from "../issues.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../recovery/pause-hold-guard.js";
import { readRunCancellation } from "../run-cancellation.js";
import { getNativeReviewAssignment } from "./native-review-participant.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { notifyStatusCardIssueChange } from "../status-card-notifications.js";
import { normalizeAgentNameKey } from "../agent-name-key.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";
import { readStallWaiter } from "./native-blocker-stall-resume.fork.js";
import { startsAfterItsWait } from "./native-blocked-comment-wait.fork.js";
import { readWaitingComment } from "./native-comment-wait-task-changed.fork.js";

export async function restoreNativeSessionExecution(db: Db, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "executionRunId">;
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">;
  agentName: string;
  now: Date;
}) {
  const { issue, run, now } = input;
  await notifyStatusCardIssueChange(db, run.companyId);
  const restored = await db.update(issues).set({ executionRunId: run.id,
    executionAgentNameKey: normalizeAgentNameKey(input.agentName), executionLockedAt: now, updatedAt: now,
  }).where(and(eq(issues.id, issue.id), eq(issues.companyId, run.companyId),
    or(isNull(issues.executionRunId), eq(issues.executionRunId, run.id)),
  )).returning({ id: issues.id });
  if (!restored.length) throw new Error("native_session_execution_binding_changed");
  if (issue.executionRunId !== run.id) await appendHeartbeatRunEvent(db, {
    companyId: run.companyId, runId: run.id, agentId: run.agentId,
    eventType: "native.recovery.execution_reclaimed", stream: "system", level: "info",
    message: "Reclaimed the original task execution for native session recovery.", payload: { issueId: issue.id },
  });
}

function nativeSessionResumptionStopped(run: typeof heartbeatRuns.$inferSelect,
  coordinator: typeof nativeRunFinalizations.$inferSelect) {
  const cancellation = readRunCancellation(run.resultJson);
  const nativeCancellation = run.resultJson?.nativeCancellation as { scope?: unknown; dispatchState?: unknown } | undefined;
  return (cancellation?.source === "operator" && cancellation.expected) ||
    (["run", "issue"].includes(String(nativeCancellation?.scope)) &&
      ["pending", "acknowledged"].includes(String(nativeCancellation?.dispatchState))) ||
    typeof coordinator.failureDetail?.successorRunId === "string";
}

type NativeSessionResumptionAdmissionInput = {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId">
    // Fork: only a run that waited for another server is asked who finished its task.
    & { completedAt?: Date | null };
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
};

export async function readNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput) {
  const admission = await admitNativeSessionResumptionAgent(db, input);
  return "agent" in admission ? admission.agent : null;
}

/** `readNativeSessionResumptionAgent`, naming the check that refused the resumption when it is refused. */
export async function admitNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput,
  // Fork: set for a run that has only waited so far, the time of this look. Then its own wake decides, as when it started.
  waitedAt: Date | null = null):
  Promise<{ agent: typeof agents.$inferSelect; stallNotice: boolean; reopens?: true } | { refused: string; obsoleteSince?: number; closed?: true }> {
  const { issue, run, coordinator } = input;
  if (issue.companyId !== run.companyId || issue.id !== run.nativeIssueId ||
      coordinator.companyId !== run.companyId || coordinator.issueId !== issue.id || coordinator.runId !== run.id) return { refused: "task_binding" };
  const stall = waitedAt ? await readStallWaiter(db, issue, run, coordinator) : null;
  // Fork: read only where the status or an open dependency would refuse the run.
  let starts: boolean | undefined;
  const startsByItsWake = async () => starts ??= waitedAt !== null && await startsAfterItsWait(db, issue, run, coordinator, waitedAt);
  if (!stall && !(NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)
      && !await startsByItsWake()) return { refused: "task_status" };
  if ((issue.executionRunId && issue.executionRunId !== run.id) ||
      (issue.checkoutRunId && issue.checkoutRunId !== run.id)) return { refused: "task_held_by_another_run" };
  const [agent] = await db.select().from(agents).where(and(
    eq(agents.companyId, run.companyId), eq(agents.id, run.agentId),
  )).limit(1);
  if (!agent || !(await evaluateAgentInvokabilityFromDb(db, agent)).invokable) return { refused: "agent_not_invokable" };
  if (issue.assigneeAgentId !== run.agentId && !await getNativeReviewAssignment(db, {
    companyId: run.companyId, issueId: issue.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot,
  })) return { refused: "agent_not_assignee" };
  // Fork: a comment's run goes on under the pause that stood when it was let in, as it would have started with one server.
  const comment = waitedAt && !stall ? await readWaitingComment(db, issue, run) : null;
  if (!comment?.pause && await isAutomaticRecoverySuppressedByPauseHold(db, run.companyId, issue.id)) return { refused: "pause_hold" };
  if (!stall && !(await issueService(db).getDependencyReadiness(issue.id, db)).isDependencyReady
      && !await startsByItsWake()) return { refused: "dependencies_not_ready" };
  const [competing] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), ne(heartbeatRuns.id, run.id),
    inArray(heartbeatRuns.status, issue.executionRunId === run.id
      ? ["running", "scheduled_retry"] : ["queued", "running", "scheduled_retry"]),
    or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`),
  )).limit(1);
  if (competing) return { refused: "competing_run" };
  if (nativeSessionResumptionStopped(run, coordinator)) return { refused: "stopped" };
  if (stall && !stall.current) return { refused: "obsolete_blocker_stall", obsoleteSince: stall.since };
  // Fork: last, so a pause, another run and a Stop still win. A comment that nobody can read any more starts nothing, nor does one on a
  // task that was closed for good: that run ends now, as the closing ends a run at work.
  if (comment?.gone) return { refused: "comment_deleted" };
  if (comment?.task === "not_known_yet") return { refused: "task_status" };
  if (comment?.task === "closed") return { refused: "issue_terminalized", closed: true };
  return { agent, stallNotice: stall !== null, ...(comment?.task === "reopens" ? { reopens: true as const } : {}) };
}
