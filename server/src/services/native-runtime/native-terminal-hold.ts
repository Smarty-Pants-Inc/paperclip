import { and, desc, eq, exists, inArray, ne, notExists, or, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
import { nativeCancelledTerminalCondition } from "./native-accepted-outcome.js";
import { dependencyCheckoutVersion, settledDependencyDecision } from "../issue-dependency-wakeups.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";

/**
 * A native run that stops before it finishes on its assignee's open task leaves a terminal hold. The system owns
 * it while the execution-disposition pass can still continue the task in a fresh run, so no person is asked to act
 * on it yet. The pass hands it to the board on a definitive refusal, or once it is older than
 * NATIVE_TERMINAL_HOLD_HANDOFF_MS.
 */
export const NATIVE_TERMINAL_HOLD_CAUSE = "native_continuation_requires_reconciliation";
export const UNVERIFIED_PROVIDER_FAILURE = "provider_failure_meaning_unverified";

/**
 * A provider process crash at start ends its run but leaves the saved session alone, and the next run on it resumes
 * it. The executor holds it for the system only for a driver whose saved session the continuation keeps (a Pi run);
 * any other driver's crash is the board's (native-session-executor.ts).
 */
export const NATIVE_PROVIDER_CRASH_HOLD_CAUSE = "native_provider_process_crashed";
export const NATIVE_HANDOFF_CAUSES = [NATIVE_TERMINAL_HOLD_CAUSE, UNVERIFIED_PROVIDER_FAILURE, NATIVE_PROVIDER_CRASH_HOLD_CAUSE];

export const SIGN_IN_HANDOFF = "The Runner could not resume the saved Pi conversation. Automatic retries stopped. Check the computer connection, then retry the task.";
// Fork: keep old, unproved ingress failures out of automatic recovery.
export function systemSignInWait(hold: Pick<typeof issueRecoveryActions.$inferSelect, "cause" | "status" | "ownerType" | "kind" | "evidence">) {
  return hold.cause === "runner_ingress_startup_failed" && hold.kind === "active_run_watchdog"
    && hold.status === "active" && hold.ownerType === "system"
    && (hold.evidence.piSignInWait === "process_exit" || hold.evidence.piSignInWait === "await_remote_stop");
}
export function systemSignInWaitCondition() {
  return and(eq(issueRecoveryActions.cause, "runner_ingress_startup_failed"), eq(issueRecoveryActions.kind, "active_run_watchdog"),
    eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.ownerType, "system"),
    sql`${issueRecoveryActions.evidence}->>'piSignInWait' in ('process_exit','await_remote_stop')`)!;
}

/** Only the system wake needs the old task decision. A person's own message or Retry
 * may carry the same session requirement, but has its own admission authority. */
export function automaticCrashResume(context: Record<string, unknown>) {
  return context.requireSameSession === true &&
    (context.source === "execution.reconciled" || context.crashStatusVersion !== undefined);
}

export function crashDecisionCurrent(task: { status: string; statusVersion: number; lastStatusDecisionId: string | null },
  receipt: Record<string, unknown>) {
  return task.status === "in_progress" && task.statusVersion === receipt.crashStatusVersion
    && task.lastStatusDecisionId === receipt.crashStatusDecisionId;
}

/** Launch and first-turn reservation each hold the task lock. The automatic
 * run may only start work while it still owns the checkout it acquired. */
export const crashTurnTaskFields = {
  id: issues.id, status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId,
  assigneeAgentId: issues.assigneeAgentId, executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId,
};
export function automaticTurnStillOwned(task: Pick<typeof issues.$inferSelect, keyof typeof crashTurnTaskFields> | undefined,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "contextSnapshot" | "wakeupRequestId">) {
  const context = run.contextSnapshot ?? {};
  const dependency = settledDependencyDecision(run);
  if (!dependency && !automaticCrashResume(context)) return true;
  if (!task || task.id !== context.issueId || task.assigneeAgentId !== run.agentId ||
      task.executionRunId !== run.id || task.checkoutRunId !== run.id) return false;
  return dependency ? task.status === "in_progress" && task.statusVersion === dependencyCheckoutVersion(dependency)
    && task.lastStatusDecisionId === dependency.lastStatusDecisionId : crashDecisionCurrent(task, context);
}

type RunBinding = { companyId: string; issueId: string; agentId: string; runId: string };
type CrashSession = { nativeSessionId: string; sessionId: string; providerSessionId: string };
export type KeptPiCrash = CrashSession & RunBinding & { sourceRunId: string };

/** The watchdog records the exact three identities only on the first crash of a saved Pi session.
 * A second failure consumes no more attempts, even with a different sandbox (or none). */
export async function firstPiCrashSession(db: Db, binding: RunBinding): Promise<CrashSession | null> {
  const [run] = await db.select({ nativeSessionId: heartbeatRuns.nativeSessionId,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.driverKind, "pi_rpc")));
  if (!run?.nativeSessionId) return null;
  const checkpoint = run.checkpoint as Partial<CrashSession> & { identity?: Partial<RunBinding> & { sessionId?: string } } | null;
  const identity = checkpoint?.identity;
  if (!identity || identity.runId !== binding.runId || identity.companyId !== binding.companyId
    || identity.issueId !== binding.issueId || identity.agentId !== binding.agentId || identity.sessionId !== run.nativeSessionId
    || typeof checkpoint?.sessionId !== "string" || !checkpoint.sessionId
    || typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId) return null;
  const [previous] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.nativeSessionId, run.nativeSessionId),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select source.created_at, source.id from heartbeat_runs source
      where source.company_id = ${binding.companyId} and source.id = ${binding.runId})`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (previous?.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE) return null;
  return { nativeSessionId: run.nativeSessionId, sessionId: checkpoint.sessionId, providerSessionId: checkpoint.providerSessionId };
}

/** Admission holds the task lock. Serialize the handoff with a session reset;
 * a historical checkpoint alone must never grant a wake. */
export async function crashSourceStillSaved(tx: Db, binding: RunBinding) {
  const [saved] = await tx.select({ id: agentTaskSessions.id }).from(agentTaskSessions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, agentTaskSessions.companyId), eq(heartbeatRuns.agentId, agentTaskSessions.agentId),
    eq(heartbeatRuns.id, agentTaskSessions.lastRunId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,identity,sessionId}'`,
  )).where(and(eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, binding.issueId),
    eq(agentTaskSessions.lastRunId, binding.runId))).for("share", { of: agentTaskSessions });
  return Boolean(saved);
}

/** A wake can demand an exact resume, but only the watchdog's committed delivery can authorize one.
 * In particular an unrelated wake naming a resolved hold cannot use its predecessor. */
export async function readKeptPiCrash(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
  const [row] = await db.select({ sourceRunId: heartbeatRuns.retryOfRunId, evidence: issueRecoveryActions.evidence })
    .from(heartbeatRuns).innerJoin(issueRecoveryActions, and(
      eq(issueRecoveryActions.companyId, heartbeatRuns.companyId), eq(issueRecoveryActions.sourceIssueId, binding.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, heartbeatRuns.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.outcome, "restored"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE),
      sql`${issueRecoveryActions.id}::text = ${heartbeatRuns.contextSnapshot}->>'recoveryActionId'`,
      sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${heartbeatRuns.id}::text`,
    )).innerJoin(agentTaskSessions, and(
      eq(agentTaskSessions.companyId, heartbeatRuns.companyId), eq(agentTaskSessions.agentId, heartbeatRuns.agentId),
      eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
      eq(agentTaskSessions.lastRunId, heartbeatRuns.retryOfRunId),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${issueRecoveryActions.evidence}#>>'{crashSession,nativeSessionId}'`,
    )).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.agentId, binding.agentId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${binding.issueId}`));
  const fresh = row?.evidence.freshContinuation as { session?: string; failureCode?: string; sourceRunId?: string } | undefined;
  const saved = row?.evidence.crashSession as Partial<CrashSession> | undefined;
  if (!row?.sourceRunId || row.evidence.runId !== row.sourceRunId || row.evidence.continuationDelivery !== "delivered"
    || fresh?.sourceRunId !== row.sourceRunId || fresh?.session !== "kept" || fresh.failureCode !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE
    || typeof saved?.nativeSessionId !== "string" || !saved.nativeSessionId || typeof saved.sessionId !== "string" || !saved.sessionId
    || typeof saved.providerSessionId !== "string" || !saved.providerSessionId) return null;
  return { ...binding, sourceRunId: row.sourceRunId, nativeSessionId: saved.nativeSessionId,
    sessionId: saved.sessionId, providerSessionId: saved.providerSessionId };
}

/**
 * A crash hold the system's pass continues, as it does an interruption: only while the system owns it. A crash the
 * board holds (another driver's, or one handed off) is never continued by the system; the crash cause is therefore
 * not a restart-class code (continuation-cause.ts), which every driver's run would share.
 */
export function isSystemHeldProviderCrash(hold: { cause: string; ownerType: string; status: string; kind: string }): boolean {
  return hold.cause === NATIVE_PROVIDER_CRASH_HOLD_CAUSE && hold.ownerType === "system"
    && hold.status === "active" && hold.kind === "active_run_watchdog";
}

/** SQL twin of `isSystemHeldProviderCrash`. */
export function systemHeldProviderCrashCondition() {
  return and(eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.ownerType, "system"),
    eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.kind, "active_run_watchdog"))!;
}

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
      systemSignInWaitCondition(),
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

/** Fork: evidence key of a superseded review's hold. Only the proof that its Runner ended clears it. */
export const AWAITS_REVIEW_STOP_KEY = "awaitsReviewStop";
const awaitsReviewStop = () => sql`${issueRecoveryActions.evidence} ? ${sql.raw(`'${AWAITS_REVIEW_STOP_KEY}'`)}`;

/** Fork: the holds that the 30-minute bound hands to the board. A superseded review's hold counts also when the recovery
 * pass closed it without replay, but only while its task still waits for it and no other hold is open there. */
export function timedNativeTerminalHoldCondition() {
  return or(and(systemHeldNativeTerminalHoldCondition(), sql`not (${awaitsReviewStop()})`), and(
    eq(issueRecoveryActions.ownerType, "system"), awaitsReviewStop(),
    or(eq(issueRecoveryActions.status, "active"), sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`),
    sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
    sql`exists (select 1 from issues held_task where held_task.company_id = ${issueRecoveryActions.companyId}
      and held_task.id = ${issueRecoveryActions.sourceIssueId} and held_task.assignee_agent_id = ${issueRecoveryActions.returnOwnerAgentId}
      and held_task.status not in ('done', 'cancelled')
      and (held_task.execution_run_id is null or held_task.execution_run_id::text = ${issueRecoveryActions.evidence}->>'runId'))`,
    sql`not exists (select 1 from issue_recovery_actions other where other.company_id = ${issueRecoveryActions.companyId}
      and other.source_issue_id = ${issueRecoveryActions.sourceIssueId} and other.id <> ${issueRecoveryActions.id}
      and other.status in ('active', 'escalated'))`,
  ))!;
}

/** Fork: a superseded review's hold that the board has. The recovery pass does not close it again. */
export function boardHeldReviewStopCondition() {
  return and(eq(issueRecoveryActions.ownerType, "board"), awaitsReviewStop())!;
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
    .from(issueRecoveryActions).where(timedNativeTerminalHoldCondition()); // Fork: also a superseded review's hold.
  return row?.at ? new Date(row.at).getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS : null;
}
