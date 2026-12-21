import { and, eq, inArray, isNull, not, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { LEGACY_LAUNCH_UNPREPARED_FAILURE, RESTART_CLASS_FAILURE_CODES, isLegacyLaunchUnpreparedFailure,
  isRestartClassFailureCode } from "./continuation-cause.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { continueFreshInTransaction, PROVIDER_CRASH_BOARD_REASONS, recordFreshContinuationCheck } from "./fresh-continuation-fallback.js";
import { logActivityAfterCommit } from "./activity-log.js";
import { logRecoveryAssignment } from "./issue-recovery-actions.js";
import { issueService } from "./issues.js";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { hasNewerIssueRun } from "./native-runtime/native-run-ownership.js";
import { notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { nativeReplacementPending } from "./native-runtime/native-safe-replacement.js";
import { crashDecisionCurrent, isAmbiguousNativeInterruption, isSystemHeldInheritedIngress, isSystemHeldProviderCrash,
  NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemHeldInheritedIngressCondition, systemHeldNativeTerminalHoldCondition,
  systemHeldProviderCrashCondition } from "./native-runtime/native-terminal-hold.js";

export function nativeInterruptionHold() {
  return and(
    or(inArray(issueRecoveryActions.cause, [...RESTART_CLASS_FAILURE_CODES]), systemHeldProviderCrashCondition(),
      systemHeldInheritedIngressCondition(),
      and(eq(issueRecoveryActions.cause, LEGACY_LAUNCH_UNPREPARED_FAILURE.code),
        sql`strpos(coalesce(${heartbeatRuns.error}, ''), ${LEGACY_LAUNCH_UNPREPARED_FAILURE.marker}) > 0`)),
    eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativePhase, "terminal_failure"),
    eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.nextAttemptAt),
    not(nativeReplacementPending()!),
  )!;
}

/** Both refusal and age handoff must stop ordinary automatic admission. Take the task
 * lock first, as admission does. A new assignment, status decision or run owns its own status. */
export async function handOffProviderCrash(tx: Db, candidate: typeof issueRecoveryActions.$inferSelect, reason: string, now: Date) {
  const { companyId, sourceIssueId: issueId } = candidate;
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.id, candidate.id),
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId), systemHeldProviderCrashCondition(),
    sql`${issueRecoveryActions.evidence}->>'runId' = ${candidate.evidence.runId}`,
    reason === "recovery_time_bound" ? sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')` : undefined)).for("update");
  const runId = action?.evidence.runId;
  if (!task || !action || typeof runId !== "string") return;
  if (task.assigneeAgentId !== action.returnOwnerAgentId || task.assigneeUserId || task.executionRunId || task.checkoutRunId
    || task.statusVersion !== action.evidence.crashStatusVersion || task.lastStatusDecisionId !== action.evidence.crashStatusDecisionId
    || !["in_progress", "in_review"].includes(task.status) || await hasNewerIssueRun(tx, { companyId, issueId, runId })) {
    await tx.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", updatedAt: now, resolvedAt: now,
      resolutionNote: "A newer task decision superseded the provider crash." }).where(eq(issueRecoveryActions.id, action.id));
    return;
  }
  await blockForProviderCrash(tx, task, action, runId, reason, now);
}

/** A delivered keep has consumed its one attempt. If the adapter changed, return
 * its own watchdog to the board, never another run's or a later task decision's. */
export async function handOffChangedCrashProvider(db: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const { companyId, agentId, retryOfRunId } = run;
  if (!retryOfRunId) return;
  await db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    if (!task || task.assigneeAgentId !== agentId || task.assigneeUserId || task.executionRunId !== run.id
      || (task.checkoutRunId && task.checkoutRunId !== run.id)) return;
    const [current] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id),
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running"),
      eq(heartbeatRuns.retryOfRunId, retryOfRunId))).for("update");
    if (!current || await hasNewerIssueRun(tx as unknown as Db, { companyId, issueId, runId: run.id })) return;
    const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.returnOwnerAgentId, agentId),
      eq(issueRecoveryActions.kind, "active_run_watchdog"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE),
      eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.status, "resolved"),
      sql`${issueRecoveryActions.id}::text = ${run.contextSnapshot?.recoveryActionId}`,
      sql`${issueRecoveryActions.evidence}->>'runId' = ${retryOfRunId}`,
      sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${run.id}`,
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'delivered'`)).for("update");
    if (!action || !crashDecisionCurrent(task, action.evidence)) return;
    await blockForProviderCrash(tx as unknown as Db, task, action, retryOfRunId, "provider_changed", new Date());
  });
}

/** Caller holds the task and exact watchdog locks and has checked the status decision. */
export async function blockForProviderCrash(tx: Db, task: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status">,
  action: typeof issueRecoveryActions.$inferSelect, runId: string, reason: string, now: Date) {
  const { companyId, id: issueId } = task;
  const blocked = await issueService(tx).update(issueId, { status: "blocked" }, tx);
  if (blocked?.status !== "blocked") throw new Error("provider_crash_block_not_recorded");
  await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now,
    ...(reason === "provider_changed" || reason === "session_changed" ? {
      status: "active", outcome: null, resolvedAt: null, resolutionNote: null,
      nextAction: reason === "session_changed"
        ? "The saved conversation changed or was reset. Review the task before retrying."
        : "The agent's provider changed. Restore the Pi provider before retrying the saved conversation." } : {}),
    evidence: { ...action.evidence, nativeFailureBlock: { runId, statusVersion: blocked.statusVersion },
      ...(reason === "session_changed" ? { continuationDelivery: "invalidated", continuationInvalidatedReason: reason } : {}) },
  }).where(eq(issueRecoveryActions.id, action.id));
  await logActivityAfterCommit(tx, { companyId, actorType: "system", actorId: "execution-recovery",
    action: "issue.updated", entityType: "issue", entityId: issueId, runId,
    details: { status: "blocked", previousStatus: task.status, reason: action.cause, unblockOwner: "board" } });
  await notifyIssueGraphRecovery(tx, { companyId, issueId });
  await logRecoveryAssignment(tx, { ...action, ownerType: "board" }, action, reason);
}

export async function continueNativeInterruption(tx: Db, input: {
  action: typeof issueRecoveryActions.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect | undefined;
  current: boolean;
  now: Date;
}): Promise<boolean> {
  const { action, run, coordinator, now } = input;
  if ((!isRestartClassFailureCode(action.cause) && !isSystemHeldProviderCrash(action) && !isSystemHeldInheritedIngress(action)
    && !isLegacyLaunchUnpreparedFailure(action.cause, run))
    || run.runtimeMode !== "native" || run.nativePhase !== "terminal_failure"
    || coordinator?.phase !== "terminal_failure" || coordinator.nextAttemptAt || coordinator.leaseOwner || coordinator.resultId)
    return false;
  const fresh = await continueFreshInTransaction(tx, { companyId: action.companyId, runId: run.id, trigger: "recovery_refused", now });
  // A provider crash the system cannot continue in its own session is the board's now, never a fresh session.
  if (isSystemHeldProviderCrash(action) && fresh.kind === "person_owned"
    && (PROVIDER_CRASH_BOARD_REASONS as readonly string[]).includes(fresh.reason)) {
    await handOffProviderCrash(tx, action, fresh.reason, now);
    return true;
  }
  await recordFreshContinuationCheck(tx, { companyId: action.companyId, actionId: action.id }, fresh, now);
  // A changed task can itself cause a refusal. Only hand off a hold the
  // stopped run still owns, under the disposition pass's task and run locks.
  if (action.ownerType === "system" && isAmbiguousNativeInterruption(action.cause, action.evidence.recoveryMode,
    action.evidence.inheritedCheckpointOnly) &&
      (fresh.kind === "person_owned" || fresh.kind === "dependency_wait" || fresh.kind === "not_applicable")) {
    // A chat that is waiting for its person shows that wait, with its named
    // reason, instead of disappearing under a silent system hold. The waiting
    // chat's stopped run is already superseded, but its wait still belongs on
    // the task, not hidden in a system-owned hold.
    const [task] = await tx.select({ conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId }).from(issues).where(and(eq(issues.companyId, action.companyId),
      eq(issues.id, action.sourceIssueId))).limit(1);
    const chatWaitReason = fresh.kind === "person_owned" ? fresh.reason : undefined;
    const chatWait = isConversation(task) && chatWaitReason !== undefined
      ? { "in_review": "This chat is waiting for its person's review or next message.",
          "approval_pending": "This chat is waiting for its person's approval.",
          "question_pending": "This chat is waiting for its person's answer." }[chatWaitReason]
      : undefined;
    if (!input.current && !chatWait) return true;
    const [assigned] = await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now,
      ...(chatWait ? { nextAction: chatWait, resolutionNote: chatWaitReason } : {}) })
      .where(and(eq(issueRecoveryActions.id, action.id), systemHeldNativeTerminalHoldCondition())).returning();
    if (assigned) {
      await notifyIssueGraphRecovery(tx, { companyId: action.companyId, issueId: action.sourceIssueId });
      await logRecoveryAssignment(tx, assigned, action, "recovery_refused");
    }
  }
  return true;
}

export async function nextNativeInterruptionCheckAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ at: sql<string | null>`min((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint)` })
    .from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(sql`${issueRecoveryActions.status} in ('active', 'escalated')`, eq(issueRecoveryActions.kind, "active_run_watchdog"),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}' is not null`,
      inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted", "cancelled"]),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId), nativeInterruptionHold()));
  return row?.at ? Number(row.at) : null;
}
