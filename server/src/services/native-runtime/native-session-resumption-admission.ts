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
import { readOwnerWaiterStart, type OwnerWaiterStart } from "./native-owner-waiter-start.fork.js";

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
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId">;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
};

export async function readNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput) {
  const admission = await admitNativeSessionResumptionAgent(db, input);
  return "agent" in admission ? admission.agent : null;
}

/** `readNativeSessionResumptionAgent`, naming the check that refused the resumption when it is refused. */
export async function admitNativeSessionResumptionAgent(db: Db, input: NativeSessionResumptionAdmissionInput,
  // Fork: `ownerWaiterAt` set = a run that only waited on a warm owner is judged by its own wake's start rule at that time.
  recheckStall = false, ownerWaiterAt: Date | null = null):
  Promise<{ agent: typeof agents.$inferSelect; admittedBy?: "stall" | "start_rule" }
    | { refused: string; obsoleteSince?: number; start?: Extract<OwnerWaiterStart, { starts: false }> }> {
  const { issue, run, coordinator } = input;
  if (issue.companyId !== run.companyId || issue.id !== run.nativeIssueId ||
      coordinator.companyId !== run.companyId || coordinator.issueId !== issue.id || coordinator.runId !== run.id) return { refused: "task_binding" };
  const stall = recheckStall ? await readStallWaiter(db, issue, run, coordinator) : null;
  // Fork: read only where the strict rule would refuse, so an open task's re-checks cost what they did.
  let waiter: OwnerWaiterStart | null = null;
  const readWaiter = async () => waiter ??= stall || !ownerWaiterAt ? null : await readOwnerWaiterStart(db, issue, run, coordinator, ownerWaiterAt);
  if (!stall && !(NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)
      && !await readWaiter()) return { refused: "task_status" };
  if ((issue.executionRunId && issue.executionRunId !== run.id) ||
      (issue.checkoutRunId && issue.checkoutRunId !== run.id)) return { refused: "task_held_by_another_run" };
  const [agent] = await db.select().from(agents).where(and(
    eq(agents.companyId, run.companyId), eq(agents.id, run.agentId),
  )).limit(1);
  if (!agent || !(await evaluateAgentInvokabilityFromDb(db, agent)).invokable) return { refused: "agent_not_invokable" };
  if (issue.assigneeAgentId !== run.agentId && !await getNativeReviewAssignment(db, {
    companyId: run.companyId, issueId: issue.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot,
  })) {
    // Fork: a wake its start rule admits keeps the strict refusal. One it refuses goes on through the checks below, so a
    // pause, another run and a Stop still win over the end that refusal brings.
    const start = await readWaiter();
    if (!start || start.starts) return { refused: "agent_not_assignee" };
  }
  if (await isAutomaticRecoverySuppressedByPauseHold(db, run.companyId, issue.id)) return { refused: "pause_hold" };
  // Fork: the start rule read above covers the dependencies too.
  if (!stall && !waiter && !(await issueService(db).getDependencyReadiness(issue.id, db)).isDependencyReady
      && !await readWaiter()) return { refused: "dependencies_not_ready" };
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
  // Fork: last, so a Stop, a pause and another run's claim win over the start rule's answer.
  const start = waiter as OwnerWaiterStart | null;
  if (start && !start.starts) return { refused: start.code, start };
  return { agent, ...(stall ? { admittedBy: "stall" as const } : start ? { admittedBy: "start_rule" as const } : {}) };
}
