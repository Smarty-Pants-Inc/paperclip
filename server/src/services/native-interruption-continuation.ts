import { and, eq, inArray, isNull, not, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { LEGACY_LAUNCH_UNPREPARED_FAILURE, RESTART_CLASS_FAILURE_CODES, isLegacyLaunchUnpreparedFailure,
  isRestartClassFailureCode } from "./continuation-cause.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { continueFreshInTransaction, recordFreshContinuationCheck } from "./fresh-continuation-fallback.js";
import { nativeReplacementPending } from "./native-runtime/native-safe-replacement.js";
import { isAmbiguousNativeInterruption, NATIVE_TERMINAL_HOLD_HANDOFF_MS, systemHeldNativeTerminalHoldCondition } from "./native-runtime/native-terminal-hold.js";
import { persistActivity } from "./activity-log.js";
import { notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";

export function nativeInterruptionHold() {
  return and(
    or(inArray(issueRecoveryActions.cause, [...RESTART_CLASS_FAILURE_CODES]),
      and(eq(issueRecoveryActions.cause, LEGACY_LAUNCH_UNPREPARED_FAILURE.code),
        sql`strpos(coalesce(${heartbeatRuns.error}, ''), ${LEGACY_LAUNCH_UNPREPARED_FAILURE.marker}) > 0`)),
    eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativePhase, "terminal_failure"),
    eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.nextAttemptAt),
    not(nativeReplacementPending()!),
  )!;
}

export async function continueNativeInterruption(tx: Db, input: {
  action: typeof issueRecoveryActions.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect;
  coordinator: typeof nativeRunFinalizations.$inferSelect | undefined;
  now: Date;
}): Promise<boolean> {
  const { action, run, coordinator, now } = input;
  if ((!isRestartClassFailureCode(action.cause) && !isLegacyLaunchUnpreparedFailure(action.cause, run)) || run.runtimeMode !== "native" || run.nativePhase !== "terminal_failure"
    || coordinator?.phase !== "terminal_failure" || coordinator.nextAttemptAt || coordinator.leaseOwner || coordinator.resultId)
    return false;
  const fresh = await continueFreshInTransaction(tx, { companyId: action.companyId, runId: run.id, trigger: "recovery_refused", now });
  await recordFreshContinuationCheck(tx, { companyId: action.companyId, actionId: action.id }, fresh, now);
  if (action.ownerType === "system" && isAmbiguousNativeInterruption(action.cause, action.evidence.recoveryMode) &&
      (fresh.kind === "person_owned" || fresh.kind === "dependency_wait" || fresh.kind === "not_applicable")) {
    await handOffNativeTerminalHolds(tx, now, action.id);
  }
  return true;
}

/** A refusal names just the locked hold. The timed sweep covers all due holds.
 * Both transfer ownership once, and neither takes a workspace worker's hold. */
export async function handOffNativeTerminalHolds(tx: Db, now: Date, refusedId?: string) {
  const handedOff = await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now })
    .where(and(systemHeldNativeTerminalHoldCondition(), refusedId ? eq(issueRecoveryActions.id, refusedId)
      : sql`date_trunc('milliseconds', ${issueRecoveryActions.createdAt})
          <= ${new Date(now.getTime() - NATIVE_TERMINAL_HOLD_HANDOFF_MS).toISOString()}::timestamptz`))
    .returning({ id: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId,
      sourceIssueId: issueRecoveryActions.sourceIssueId });
  for (const action of handedOff) {
    await notifyIssueGraphRecovery(tx, { companyId: action.companyId, issueId: action.sourceIssueId });
    await persistActivity(tx, {
      companyId: action.companyId, actorType: "system", actorId: "execution-recovery",
      action: "issue.execution_recovery_handed_off", entityType: "issue", entityId: action.sourceIssueId,
      details: { recoveryActionId: action.id, ownerType: "board", reason: refusedId ? "recovery_refused" : "recovery_time_bound" },
    });
  }
}

export async function nextNativeInterruptionCheckAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ at: sql<string | null>`min((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint)` })
    .from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(inArray(issueRecoveryActions.status, ["active", "escalated"]), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}' is not null`,
      inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted", "cancelled"]),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId), nativeInterruptionHold()));
  return row?.at ? Number(row.at) : null;
}
