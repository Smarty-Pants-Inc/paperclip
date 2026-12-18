import { and, eq, exists, ne, notExists, sql } from "drizzle-orm";
import { issueRecoveryActions, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";

/**
 * A native run that stops before it finishes on its assignee's open task leaves a terminal hold. The system owns
 * it while the execution-disposition pass can still continue the task in a fresh run, so no person is asked to act
 * on it yet. The pass hands it to the board on a definitive refusal, or once it is older than
 * NATIVE_TERMINAL_HOLD_HANDOFF_MS.
 */
export const NATIVE_TERMINAL_HOLD_CAUSE = "native_continuation_requires_reconciliation";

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
    eq(issueRecoveryActions.status, "active"),
    eq(issueRecoveryActions.ownerType, "system"),
    eq(issueRecoveryActions.kind, "active_run_watchdog"),
    eq(issueRecoveryActions.cause, NATIVE_TERMINAL_HOLD_CAUSE),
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
    // An interrupted turn also ends the run as cancelled, but keeps ordinary queue recovery.
    eq(nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson), "cancelled"),
    eq(nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson, "turnTerminalState"), "cancelled"),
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
