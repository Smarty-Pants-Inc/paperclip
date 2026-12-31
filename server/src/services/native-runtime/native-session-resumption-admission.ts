import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agents, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { blockedByOwnWorkspaceWait } from "../recovery/released-writer-escalation.js";
import { issueService } from "../issues.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../recovery/pause-hold-guard.js";
import { readRunCancellation } from "../run-cancellation.js";
import { getNativeReviewAssignment } from "./native-review-participant.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { notifyStatusCardIssueChange } from "../status-card-notifications.js";
import { normalizeAgentNameKey } from "../agent-name-key.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";
import { readStallWaiter } from "./native-blocker-stall-resume.fork.js";
import { readBlockedTaskComment } from "./native-blocked-comment-wait.fork.js";

export async function restoreNativeSessionExecution(db: Db, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "executionRunId">;
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">;
  agentName: string;
  now: Date;
  waiterId?: string | null;
}) {
  const { issue, run, now } = input;
  await notifyStatusCardIssueChange(db, run.companyId);
  const restored = await db.update(issues).set({ executionRunId: run.id,
    executionAgentNameKey: normalizeAgentNameKey(input.agentName), executionLockedAt: now, updatedAt: now,
  }).where(and(eq(issues.id, issue.id), eq(issues.companyId, run.companyId),
    or(isNull(issues.executionRunId), eq(issues.executionRunId, run.id), input.waiterId ? eq(issues.executionRunId, input.waiterId) : undefined),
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
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId">;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
  retryingRemoteWriter?: boolean;
  /** Locked by restart recovery, waiting solely for this writer. */
  waiterId?: string | null;
};

export async function readNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput) {
  const admission = await admitNativeSessionResumptionAgent(db, input);
  return "agent" in admission ? admission.agent : null;
}

/** `readNativeSessionResumptionAgent`, naming the check that refused the resumption when it is refused. */
export async function admitNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput,
  recheckStall = false):
  Promise<{ agent: typeof agents.$inferSelect } | { refused: string; obsoleteSince?: number }> {
  const { issue, run, coordinator } = input;
  if (issue.companyId !== run.companyId || issue.id !== run.nativeIssueId ||
      coordinator.companyId !== run.companyId || coordinator.issueId !== issue.id || coordinator.runId !== run.id) return { refused: "task_binding" };
  const stall = recheckStall ? await readStallWaiter(db, issue, run, coordinator) : null;
  // Fork: neither the status nor the open dependency refuses a comment's run that was let in with both (no checkout).
  // The claim asks for that re-check only when the task says "blocked"; an open task can wait for another one too.
  const comment = !stall && (recheckStall || issue.status !== "blocked") && await readBlockedTaskComment(db, issue, run, coordinator);
  if (!stall && !comment && !(NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)
    && !(input.retryingRemoteWriter && issue.status === "blocked" &&
      await blockedByOwnWorkspaceWait(db, issue.companyId, issue.id, run.id))) return { refused: "task_status" };
  if ((issue.executionRunId && issue.executionRunId !== run.id && issue.executionRunId !== input.waiterId) ||
      (issue.checkoutRunId && issue.checkoutRunId !== run.id)) return { refused: "task_held_by_another_run" };
  const [agent] = await db.select().from(agents).where(and(
    eq(agents.companyId, run.companyId), eq(agents.id, run.agentId),
  )).limit(1);
  if (!agent || !(await evaluateAgentInvokabilityFromDb(db, agent)).invokable) return { refused: "agent_not_invokable" };
  if (issue.assigneeAgentId !== run.agentId && !await getNativeReviewAssignment(db, {
    companyId: run.companyId, issueId: issue.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot,
  })) return { refused: "agent_not_assignee" };
  if (await isAutomaticRecoverySuppressedByPauseHold(db, run.companyId, issue.id)) return { refused: "pause_hold" };
  if (!stall && !comment && !(await issueService(db).getDependencyReadiness(issue.id, db)).isDependencyReady) return { refused: "dependencies_not_ready" };
  const [competing] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), ne(heartbeatRuns.id, run.id), input.waiterId ? ne(heartbeatRuns.id, input.waiterId) : undefined,
    inArray(heartbeatRuns.status, issue.executionRunId === run.id
      ? ["running", "scheduled_retry"] : ["queued", "running", "scheduled_retry"]),
    or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`),
  )).limit(1);
  if (competing) return { refused: "competing_run" };
  if (nativeSessionResumptionStopped(run, coordinator)) return { refused: "stopped" };
  if (stall && !stall.current) return { refused: "obsolete_blocker_stall", obsoleteSince: stall.since };
  return { agent };
}
