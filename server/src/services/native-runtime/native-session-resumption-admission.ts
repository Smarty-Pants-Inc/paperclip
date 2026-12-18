import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { issueService } from "../issues.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../recovery/pause-hold-guard.js";
import { readRunCancellation } from "../run-cancellation.js";
import { getNativeReviewAssignment } from "./native-review-participant.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { notifyStatusCardIssueChange } from "../status-card-notifications.js";
import { normalizeAgentNameKey } from "../agent-name-key.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";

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

/**
 * A stalled blocker wakes its waiter on purpose while the blocker is open (queue admission's `allowsDependencyBlockedWake`),
 * so the assignee can re-delegate, escalate or block. A run admitted that way and then waiting for a warm owner resumes under
 * a narrower exception: the current stall must still be an unresolved dependency of this task. A child can remain stalled
 * after the board removes the dependency, and the wake never authorizes clearing a separate unblock action.
 */
async function stallWakeMayResume(db: Db, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "unblockDescriptor">;
  unresolvedBlockerIssueIds: readonly string[];
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId" | "retryOfRunId">;
}): Promise<boolean> {
  const { issue, run } = input;
  const context = run.contextSnapshot;
  if (!context?.blockerStall || (context.wakeReason !== ISSUE_BLOCKER_STALLED_WAKE_REASON && !run.retryOfRunId)) return false;
  const { stalledIssueId } = context.blockerStall as { stalledIssueId?: unknown };
  if (issue.unblockDescriptor !== null || typeof stalledIssueId !== "string" || !input.unresolvedBlockerIssueIds.includes(stalledIssueId)) return false;
  // The retry scheduler issues its own system receipts even for a person's wake.
  // Check the original wake, failing closed on missing or overlong chains.
  let current: Pick<typeof heartbeatRuns.$inferSelect, "id" | "wakeupRequestId" | "retryOfRunId"> | undefined = run;
  let system = false;
  for (let hop = 0; current && hop < 5; hop++) {
    if (current.wakeupRequestId) {
      const [wake] = await db.select({ actor: agentWakeupRequests.requestedByActorType, reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, run.agentId),
          eq(agentWakeupRequests.id, current.wakeupRequestId))).limit(1);
      if (wake?.actor !== "system") return false;
      if (!current.retryOfRunId) {
        system = wake.reason === ISSUE_BLOCKER_STALLED_WAKE_REASON;
        break;
      }
    }
    if (!current.retryOfRunId) break;
    [current] = await db.select({ id: heartbeatRuns.id, wakeupRequestId: heartbeatRuns.wakeupRequestId, retryOfRunId: heartbeatRuns.retryOfRunId })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
        eq(heartbeatRuns.id, current.retryOfRunId), eq(heartbeatRuns.issueId, issue.id))).limit(1);
  }
  if (!system) return false;
  const { verifyBlockerStallWake } = await import("../recovery/blocker-stall-wakeups.js");
  return verifyBlockerStallWake(db, { companyId: issue.companyId, issueId: issue.id, contextSnapshot: context, requestedByActorType: "system" });
}

export async function readNativeSessionResumptionAgent(db: Db, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "executionRunId" | "checkoutRunId" | "assigneeAgentId" | "unblockDescriptor">;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect;
}) {
  const { issue, run, coordinator } = input;
  if (issue.companyId !== run.companyId || issue.id !== run.nativeIssueId ||
      coordinator.companyId !== run.companyId || coordinator.issueId !== issue.id || coordinator.runId !== run.id ||
      (issue.executionRunId && issue.executionRunId !== run.id) ||
      (issue.checkoutRunId && issue.checkoutRunId !== run.id)) return null;
  if (issue.status !== "blocked" && !(NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)) return null;
  const [agent] = await db.select().from(agents).where(and(
    eq(agents.companyId, run.companyId), eq(agents.id, run.agentId),
  )).limit(1);
  if (!agent || !(await evaluateAgentInvokabilityFromDb(db, agent)).invokable) return null;
  if (issue.assigneeAgentId !== run.agentId && !await getNativeReviewAssignment(db, {
    companyId: run.companyId, issueId: issue.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot,
  })) return null;
  if (await isAutomaticRecoverySuppressedByPauseHold(db, run.companyId, issue.id)) return null;
  const readiness = await issueService(db).getDependencyReadiness(issue.id, db);
  if ((issue.status === "blocked" || !readiness.isDependencyReady) &&
      !await stallWakeMayResume(db, { issue, run, unresolvedBlockerIssueIds: readiness.unresolvedBlockerIssueIds })) return null;
  const [competing] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), ne(heartbeatRuns.id, run.id),
    inArray(heartbeatRuns.status, issue.executionRunId === run.id
      ? ["running", "scheduled_retry"] : ["queued", "running", "scheduled_retry"]),
    or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`),
  )).limit(1);
  if (competing) return null;
  if (nativeSessionResumptionStopped(run, coordinator)) return null;
  return agent;
}
