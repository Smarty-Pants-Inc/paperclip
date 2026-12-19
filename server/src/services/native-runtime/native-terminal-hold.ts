import { and, eq, exists, inArray, ne, notExists, or, sql } from "drizzle-orm";
import { issueRecoveryActions, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
import { nativeCancelledTerminalCondition } from "./native-accepted-outcome.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";

/**
 * A native run that stops before it finishes on its assignee's open task leaves a terminal hold. The system owns
 * it while the execution-disposition pass can still continue the task in a fresh run, so no person is asked to act
 * on it yet. The pass hands it to the board on a definitive refusal, or once it is older than
 * NATIVE_TERMINAL_HOLD_HANDOFF_MS.
 */
export const NATIVE_TERMINAL_HOLD_CAUSE = "native_continuation_requires_reconciliation";
export const UNVERIFIED_PROVIDER_FAILURE = "provider_failure_meaning_unverified";
export const NATIVE_HANDOFF_CAUSES = [NATIVE_TERMINAL_HOLD_CAUSE, UNVERIFIED_PROVIDER_FAILURE];

// Neither the failure code nor the recovery mode alone implies a system wait.
const INTERRUPTION = "native_session_interrupted";
const AMBIGUOUS = "ambiguous_state";
export function isAmbiguousNativeInterruption(cause: string, recoveryMode: unknown) {
  return cause === INTERRUPTION && recoveryMode === AMBIGUOUS;
}

/**
 * The fallback's own longest wait: saved-work recovery that is still advancing keeps this window before the fresh
 * continuation gives up. A shorter bound would ask a person to act while the system may still rescue the work.
 */
export const NATIVE_TERMINAL_HOLD_HANDOFF_MS = HELD_RECOVERY_BOUND_MS;

/**
 * An open native terminal hold the system still owns and the disposition pass acts on. A hold that workspace
 * recovery adopted (`systemRecovery` evidence) is left to that recovery and its own board handoff.
 */
export function systemHeldNativeTerminalHoldCondition() {
  return and(
    eq(issueRecoveryActions.ownerType, "system"),
    eq(issueRecoveryActions.kind, "active_run_watchdog"),
    or(
      and(eq(issueRecoveryActions.status, "active"), inArray(issueRecoveryActions.cause, NATIVE_HANDOFF_CAUSES)),
      // A third attempt can escalate the same interruption after two retryable bootstrap failures.
      and(
        inArray(issueRecoveryActions.status, ["active", "escalated"]),
        eq(issueRecoveryActions.cause, INTERRUPTION),
        sql`${issueRecoveryActions.evidence}->>'recoveryMode' = ${AMBIGUOUS}`,
      ),
    ),
    sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
  )!;
}

/** A committed cancellation can just release run resources. It gives the task no new direction. */
export function runOnlyCancellationCondition(db: Db) {
  return exists(db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
    eq(nativeRunResults.runId, nativeRunFinalizations.runId),
    eq(nativeRunResults.issueId, nativeRunFinalizations.issueId),
    eq(nativeRunResults.id, nativeRunFinalizations.resultId),
    eq(nativeRunResults.schemaStatus, "accepted"),
    nativeCancelledTerminalCondition(nativeRunResults.resultJson),
    notExists(db.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
      eq(statusDecisions.id, nativeRunFinalizations.decisionId),
      eq(statusDecisions.applicationState, "applied"),
      ne(statusDecisions.reasonCode, "cancellation_run_only"),
    ))),
  )));
}

/** When the oldest system-held native terminal hold is due for its board handoff (epoch ms), if any. */
export async function nextNativeTerminalHoldHandOffAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ at: sql<string | null>`min(${issueRecoveryActions.createdAt})` })
    .from(issueRecoveryActions).where(systemHeldNativeTerminalHoldCondition());
  return row?.at ? new Date(row.at).getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS : null;
}
