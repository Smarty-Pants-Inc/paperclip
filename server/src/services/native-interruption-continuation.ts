import { and, eq, inArray, isNull, not, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { LEGACY_LAUNCH_UNPREPARED_FAILURE, RESTART_CLASS_FAILURE_CODES, isLegacyLaunchUnpreparedFailure,
  isRestartClassFailureCode } from "./continuation-cause.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { continueFreshInTransaction, PROVIDER_CRASH_BOARD_REASONS, recordFreshContinuationCheck } from "./fresh-continuation-fallback.js";
import { persistActivity } from "./activity-log.js";
import { notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { nativeReplacementPending } from "./native-runtime/native-safe-replacement.js";
import { isSystemHeldProviderCrash, systemHeldProviderCrashCondition } from "./native-runtime/native-terminal-hold.js";

export function nativeInterruptionHold() {
  return and(
    or(inArray(issueRecoveryActions.cause, [...RESTART_CLASS_FAILURE_CODES]), systemHeldProviderCrashCondition(),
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
  if ((!isRestartClassFailureCode(action.cause) && !isSystemHeldProviderCrash(action) && !isLegacyLaunchUnpreparedFailure(action.cause, run))
    || run.runtimeMode !== "native" || run.nativePhase !== "terminal_failure"
    || coordinator?.phase !== "terminal_failure" || coordinator.nextAttemptAt || coordinator.leaseOwner || coordinator.resultId)
    return false;
  const fresh = await continueFreshInTransaction(tx, { companyId: action.companyId, runId: run.id, trigger: "recovery_refused", now });
  // A provider crash the system cannot continue in its own session is the board's now, never a fresh session.
  if (isSystemHeldProviderCrash(action) && fresh.kind === "person_owned"
    && (PROVIDER_CRASH_BOARD_REASONS as readonly string[]).includes(fresh.reason)) {
    const [handed] = await tx.update(issueRecoveryActions).set({ ownerType: "board", updatedAt: now })
      .where(and(eq(issueRecoveryActions.id, action.id), eq(issueRecoveryActions.companyId, action.companyId),
        eq(issueRecoveryActions.ownerType, "system"), inArray(issueRecoveryActions.status, ["active", "escalated"])))
      .returning({ id: issueRecoveryActions.id });
    if (handed) {
      // The stall sweep wakes whoever waits on the task, as at the age hand-off.
      await notifyIssueGraphRecovery(tx, { companyId: action.companyId, issueId: action.sourceIssueId });
      await persistActivity(tx, { companyId: action.companyId, actorType: "system", actorId: "execution-recovery",
        action: "issue.execution_recovery_handed_off", entityType: "issue", entityId: action.sourceIssueId,
        details: { recoveryActionId: action.id, ownerType: "board", reason: fresh.reason } });
    }
    return true;
  }
  await recordFreshContinuationCheck(tx, { companyId: action.companyId, actionId: action.id }, fresh, now);
  return true;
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
