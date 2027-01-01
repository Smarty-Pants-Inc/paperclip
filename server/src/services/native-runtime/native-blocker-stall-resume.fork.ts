import { and, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { deriveCommentId } from "../../modules/run-dispatch/index.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { notifyLiveResourceRecovery } from "../live-run-recovery-notifications.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { issueBlockerStalledWakeKey, verifyBlockerStallWake } from "../recovery/blocker-stall-wakeups.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RESUME_PREPARATION_FAILED, NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { FROM_SAME_RUN_CLAIM_KEY, sameRunClaimOwnerWait } from "./same-run-resume-disposition.js";
import { settleNativeTerminalWake } from "./native-run-projection.js";
import { nativeSessionProviderEvidence } from "./native-session-resume.js";
import { savedStallNoticeDenied } from "./stall-notice-access.fork.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "executionRunId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** Only a hand-back of the claim that consumed this exact named wait may
 * re-enter the stall check under a different failure code. */
export function carriedStallWait(run: Run, owner: typeof nativeRunFinalizations.$inferSelect) {
  return run.contextSnapshot?.wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON && carriedOwnerWait(owner);
}

/** Whether this failure hands back a claim that consumed a wait on a named owner, and still carries that wait. */
export function carriedOwnerWait(owner: typeof nativeRunFinalizations.$inferSelect) {
  if (owner.attempt !== 0 ||
      !(owner.failureCode === NATIVE_RESUME_PREPARATION_FAILED ||
        (owner.failureCode === NATIVE_AGENT_DIRECTORY_BUSY_WAIT && owner.failureDetail?.[FROM_SAME_RUN_CLAIM_KEY] === true))) return false;
  const prior = sameRunClaimOwnerWait(owner).waitingForOwner;
  const wait = parseObject(owner.failureDetail?.waitingForOwner);
  return !!prior && typeof wait.runId === "string" && typeof wait.controllerBootId === "string" &&
    wait.runId === prior.runId && wait.controllerBootId === prior.controllerBootId && wait.since === prior.since;
}

/** Under the claim's task, coordinator and run locks. Only the original system
 * notification, never an ordinary blocked task, a retry or a person's input. */
export async function readStallWaiter(tx: Db, task: Task, run: Run, owner: typeof nativeRunFinalizations.$inferSelect) {
  const context = run.contextSnapshot;
  const detail = owner.failureDetail;
  const wait = parseObject(detail?.waitingForOwner);
  const checkpoint = parseObject(run.runnerProfileJson?.sessionCheckpoint);
  const identity = parseObject(checkpoint.identity);
  if (task.status !== "blocked" || task.executionRunId !== run.id || task.checkoutRunId || task.assigneeAgentId !== run.agentId ||
      run.status !== "running" || !run.wakeupRequestId || run.retryOfRunId || run.processStartedAt || run.sessionIdAfter ||
      context?.wakeReason !== ISSUE_BLOCKER_STALLED_WAKE_REASON || context.issueId !== task.id ||
      context.dependencyBlockedInteraction !== true || context.retryOfRunId || run.resultJson?.startupCancellation ||
      !run.runnerProfileJson?.nativeExecutionInput || run.runnerProfileJson.nativeControllerRecovery ||
      !run.nativeSessionId || identity.sessionId !== run.nativeSessionId || identity.runId !== run.id ||
      identity.companyId !== run.companyId || identity.agentId !== run.agentId || identity.issueId !== task.id ||
      typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId || checkpoint.activeTurnId != null ||
      run.resultJson?.cancellation || nativeRunHasStopRequest(run.resultJson) || owner.leaseOwner || owner.attempt !== 0 ||
      (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedStallWait(run, owner)) || owner.recoveryState !== "resuming_session" ||
      detail?.recoveryMode !== "same_session_resume" || detail.restartOnlyRouting || detail.providerEventsExist !== false ||
      detail.providerSessionEstablished !== false || typeof wait.since !== "string" || !Number.isFinite(Date.parse(wait.since))) return null;
  const stall = parseObject(context.blockerStall);
  const stalledIssueId = stall.stalledIssueId, recoveryActionId = parseObject(stall.recoveryAction).id;
  if (typeof stalledIssueId !== "string" || typeof recoveryActionId !== "string") return null;
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    inArray(agentWakeupRequests.reason, [ISSUE_BLOCKER_STALLED_WAKE_REASON, "issue_execution_promoted"]),
    eq(agentWakeupRequests.status, "claimed"),
    eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.requestedByActorType, "system"),
    eq(agentWakeupRequests.requestedByActorId, "issue-blocker-stall"), eq(agentWakeupRequests.coalescedCount, 0),
    eq(agentWakeupRequests.idempotencyKey, issueBlockerStalledWakeKey({ waiterIssueId: task.id, stalledIssueId, recoveryActionId })),
  )).for("update");
  if (wake?.payload?.issueId !== task.id || wake.payload.stalledIssueId !== stalledIssueId ||
      parseObject(wake.payload.recoveryAction).id !== recoveryActionId || deriveCommentId(context, wake.payload) ||
      queuedCommentIdsFromWakePayload(wake.payload).length) return null;
  // Admission to the budget can precede this wait. Check actual process, journal,
  // result and provider evidence rather than treating a budget stamp as a turn.
  const [otherWake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id), ne(agentWakeupRequests.id, wake.id))).limit(1);
  const [journal] = await tx.select({ id: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [turn] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.completed"]))).limit(1);
  if (otherWake || journal || result || turn || await hasNativeExecutionStartEvidence(tx, run) ||
      (await nativeSessionProviderEvidence(tx, [run.id])).has(run.id)) return null;
  const current = await verifyBlockerStallWake(tx, { companyId: run.companyId, issueId: task.id,
    contextSnapshot: context, requestedByActorType: wake.requestedByActorType });
  return { current: current && !await savedStallNoticeDenied(tx, run), since: Date.parse(wait.since) };
}

/** The deferred-receipt worker may drain behind a proven no-turn cancellation,
 * not behind a generic failed finalization or a different run's receipt.
 * A run whose comments were all taken back ends with the same receipt. */
export async function hasObsoleteStallReceipt(tx: Db, run: Pick<Run,
  "companyId" | "id" | "nativeIssueId" | "wakeupRequestId" | "errorCode" | "status" | "runtimeMode">, issueId: string | null) {
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || (run.errorCode !== STALL_OBSOLETE.code && run.errorCode !== COMMENTS_WITHDRAWN.code) ||
      !run.wakeupRequestId || !issueId || run.nativeIssueId !== issueId) return false;
  // The drain read its run before locking the task. Recheck Stop under that lock:
  // the first board write revokes execution before the second records cancellation.
  const [receipt] = await tx.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.wakeupRequestId, run.wakeupRequestId),
      sql`${heartbeatRuns.resultJson}->'executionCancellation' is null`))
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, run.errorCode), isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
    ));
  return receipt?.detail?.obsoleteStallWakeId === run.wakeupRequestId && receipt.detail.providerEventsExist === false &&
    receipt.detail.providerSessionEstablished === false;
}

const STALL_OBSOLETE = { code: "issue_dependencies_blocked", cause: "obsolete_blocker_stall",
  reason: "The stalled dependency notification is no longer current. No provider turn started." };
/** As the queue ends a run whose comments are all gone before it is claimed. */
export const COMMENTS_WITHDRAWN = { code: "queued_comment_discarded", cause: "comments_withdrawn", reason: "Queued messages were discarded before dispatch" };

export const settleObsoleteStallWaiter = (tx: Db, run: Run, issueId: string, now: Date) => endWaitBeforeItBegan(tx, run, issueId, now, STALL_OBSOLETE);

/** An obsolete notification, or a run whose comments were all taken back, has no provider turn to cancel. Settle only its
 * claimed wake and its own execution lock. Keep the block and saved session. */
export async function endWaitBeforeItBegan(tx: Db, run: Run, issueId: string, now: Date, { code, reason, cause }: { code: string; reason: string; cause: string }) {
  const scope = { companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id };
  await notifyNativeFinalizationWork(tx, scope);
  await notifyExecutionRunWork(tx, scope);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.obsoleteStallTraceSeal);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
  await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, recoveryState: null,
    // The server it waited for can still be at work in the sandbox (waiter-sandbox.fork.ts).
    failureCode: code, failureDetail: sql`jsonb_strip_nulls(jsonb_build_object('waitingForOwner', ${nativeRunFinalizations.failureDetail}->'waitingForOwner'))
      || ${JSON.stringify({ message: reason, providerEventsExist: false, providerSessionEstablished: false, obsoleteStallWakeId: run.wakeupRequestId })}::jsonb`,
    leaseExpiresAt: null, controlDeadlineAt: null, updatedAt: now }).where(and(
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.runId, run.id)));
  const [ended] = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now,
    nativePhase: "terminal_failure", nativePhaseUpdatedAt: now, error: reason, errorCode: code,
    resultJson: { ...run.resultJson, stopReason: code, cancellation: requestedRunCancellation({}, reason) },
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, run.id))).returning();
  await settleNativeTerminalWake(tx, ended!);
  await tx.update(issues).set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt: now })
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.executionRunId, run.id)));
  await notifyDeferredWakesForIssue(tx, scope);
  // It had prepared the task's folder, and its lease names the sandbox: the next run must find neither of them in use.
  await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
  await notifyLiveResourceRecovery(tx, { companyId: run.companyId, runId: run.id });
  await appendHeartbeatRunEvent(tx, { ...scope, eventType: "lifecycle", level: "info", stream: "system", message: reason,
    payload: { code, reason: cause, wakeupRequestId: run.wakeupRequestId } });
}
