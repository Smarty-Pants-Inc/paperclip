import { and, desc, eq, exists, inArray, ne, notExists, or, sql } from "drizzle-orm";
import { activityLog, agentTaskSessions, approvals, heartbeatRunEvents, heartbeatRuns, issueApprovals, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
import { nativeCancelledTerminalCondition } from "./native-accepted-outcome.js";
import { dependencyCheckoutVersion, settledDependencyDecision } from "../issue-dependency-wakeups.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { readRunCancellation } from "../run-cancellation.js";
import { hasRequestedStopMark } from "../explicit-native-continuation.js";
import { personStoppedRun } from "./native-status-retry-supersession.js";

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
  // Fork: a cut without a saved checkpoint still needs the same board-decision fence.
  return (context.requireSameSession === true || typeof context.piCutDecisionId === "string") &&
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
export type KeptPiCrash = CrashSession & RunBinding & { sourceRunId: string; cancelledTurn?: true };

/** The watchdog records the exact three identities only on the first crash of a saved Pi session.
 * A second failure consumes no more attempts, even with a different sandbox (or none). */
export async function firstPiCrashSession(db: Db, binding: RunBinding): Promise<CrashSession | null> {
  const session = await piCheckpointSession(db, binding);
  if (!session) return null;
  const [previous] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.nativeSessionId, session.nativeSessionId),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select source.created_at, source.id from heartbeat_runs source
      where source.company_id = ${binding.companyId} and source.id = ${binding.runId})`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return previous?.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE ? null : session;
}

// Fork: a committed Pi cancellation and an attach crash need the same three identities.
// Only an absent checkpoint (undefined) permits a new conversation. A rejected one (null) never does.
export async function piCheckpointSession(db: Db, binding: RunBinding): Promise<CrashSession | null | undefined> {
  const [run] = await db.select({ nativeSessionId: heartbeatRuns.nativeSessionId,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.driverKind, "pi_rpc")));
  if (!run) return null;
  if (run.checkpoint == null) return undefined;
  if (!run.nativeSessionId) return null;
  const checkpoint = run.checkpoint as Partial<CrashSession> & { identity?: Partial<RunBinding> & { sessionId?: string } };
  const identity = checkpoint?.identity;
  if (!identity || identity.runId !== binding.runId || identity.companyId !== binding.companyId
    || identity.issueId !== binding.issueId || identity.agentId !== binding.agentId || identity.sessionId !== run.nativeSessionId
    || typeof checkpoint?.sessionId !== "string" || !checkpoint.sessionId
    || typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId) return null;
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
  const [row] = await db.select({ sourceRunId: heartbeatRuns.retryOfRunId, evidence: issueRecoveryActions.evidence, cause: issueRecoveryActions.cause })
    .from(heartbeatRuns).innerJoin(issueRecoveryActions, and(
      eq(issueRecoveryActions.companyId, heartbeatRuns.companyId), eq(issueRecoveryActions.sourceIssueId, binding.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, heartbeatRuns.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.outcome, "restored"),
      or(eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), piCutWatchdog()),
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
  const cut = row?.cause === NATIVE_TERMINAL_HOLD_CAUSE;
  if (!row?.sourceRunId || row.evidence.runId !== row.sourceRunId || row.evidence.continuationDelivery !== "delivered"
    || fresh?.sourceRunId !== row.sourceRunId || fresh?.session !== "kept" || fresh.failureCode !== (cut ? "cancelled" : NATIVE_PROVIDER_CRASH_HOLD_CAUSE)
    || typeof saved?.nativeSessionId !== "string" || !saved.nativeSessionId || typeof saved.sessionId !== "string" || !saved.sessionId
    || typeof saved.providerSessionId !== "string" || !saved.providerSessionId) return null;
  if (cut && !await appliedPiCutDecision(db, { ...binding, runId: row.sourceRunId }, row.evidence.piCutDecisionId)) return null;
  return { ...binding, ...(cut && { cancelledTurn: true as const }), sourceRunId: row.sourceRunId, nativeSessionId: saved.nativeSessionId,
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

// Fork: only the release writer can mint this receipt. It is never inferred from the incoming wake.
export function piCutWatchdog() {
  return and(eq(issueRecoveryActions.cause, NATIVE_TERMINAL_HOLD_CAUSE),
    sql`${issueRecoveryActions.evidence}->>'piCutDecisionId' is not null`)!;
}

// Fork: a linked decision need not change the task version. Recheck the same
// waits under the task lock at settlement and when starting either carrier.
// Only a cut also waits for a refusal linked or decided since that turn ended.
export async function taskDecisionWait(db: Db, companyId: string, issueId: string, cutRunId?: string) {
  const [approval] = await db.select({ status: approvals.status }).from(issueApprovals).innerJoin(approvals, and(
    eq(approvals.companyId, companyId), eq(approvals.id, issueApprovals.approvalId)))
    .where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issueId),
      or(inArray(approvals.status, ["pending", "revision_requested"]), cutRunId ? and(eq(approvals.status, "rejected"),
        exists(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, cutRunId),
          sql`greatest(${approvals.decidedAt}, ${issueApprovals.createdAt}) >= ${heartbeatRuns.finishedAt}`)))) : undefined)))
    .limit(1);
  if (approval) return approval.status === "rejected" ? "approval_rejected" : "approval_pending";
  const [pending] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
    eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition())).limit(1);
  return pending ? "question_pending" : null;
}

// Fork: the chat publisher and the release writer require the same positive proof.
export async function unrequestedPiCut(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "nativeIssueId" | "runtimeMode" | "driverKind" | "status" | "errorCode" | "resultJson" | "contextSnapshot">,
  issueId: string, decisionId: unknown) {
  if (process.env.PAPERCLIP_PI_CUT_CONTINUATION !== "on" || run.runtimeMode !== "native" || run.driverKind !== "pi_rpc" ||
      run.nativeIssueId !== issueId || run.status !== "cancelled" || run.errorCode !== "cancelled") return false;
  const cancel = readRunCancellation(run.resultJson);
  return cancel?.source === "unknown" && !cancel.expected && cancel.initiator.type === "system" && !hasRequestedStopMark(run) &&
    !await personStoppedRun(db, run) && await appliedPiCutDecision(db,
      { companyId: run.companyId, agentId: run.agentId, runId: run.id, issueId }, decisionId);
}

// Fork: the worker can check out its own To do task *inside* the turn. A version
// bump by itself proves neither that checkout nor a person's decision to stop.
export async function piCutStatusAuthor(db: Db, binding: RunBinding,
  task: Pick<typeof issues.$inferSelect, "status" | "statusVersion" | "lastStatusDecisionId">, dispatched: number) {
  if (task.lastStatusDecisionId) {
    const [decision] = await db.select({ runId: statusDecisions.runId }).from(statusDecisions).where(and(
      eq(statusDecisions.companyId, binding.companyId), eq(statusDecisions.issueId, binding.issueId),
      eq(statusDecisions.id, task.lastStatusDecisionId), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.toStatus, task.status), ne(statusDecisions.reasonCode, "cancellation_run_only"),
      sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${String(task.statusVersion)}`));
    if (decision) return decision.runId === binding.runId ? "self" : "other";
  }
  // Activity isn't versioned. Attribute only a single change witnessed by a
  // single matching transition since the provider accepted this run's opening.
  if (task.statusVersion !== dispatched + 1) return "unknown";
  const changes = await db.select({ runId: activityLog.runId, actor: activityLog.actorType, agentId: activityLog.agentId })
    .from(activityLog).where(and(eq(activityLog.companyId, binding.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, binding.issueId), inArray(activityLog.action, ["issue.checked_out", "issue.updated"]),
      sql`${activityLog.details}->>'status' = ${task.status}`,
      sql`${activityLog.details}#>>'{_previous,status}' <> ${task.status}`,
      sql`${activityLog.createdAt} >= (select min(${heartbeatRunEvents.createdAt}) from ${heartbeatRunEvents}
        where ${heartbeatRunEvents.companyId} = ${binding.companyId} and ${heartbeatRunEvents.runId} = ${binding.runId}
        and ${heartbeatRunEvents.eventType} = 'turn.accepted')`)).limit(2);
  const [change] = changes;
  if (!change || changes.length !== 1) return "unknown";
  if (change.actor === "user" || (change.runId && change.runId !== binding.runId)) return "other";
  return change.runId === binding.runId && change.actor === "agent" && change.agentId === binding.agentId ? "self" : "unknown";
}

export async function appliedPiCutDecision(db: Db, binding: RunBinding, decisionId: unknown) {
  if (typeof decisionId !== "string") return false;
  const [decision] = await db.select({ id: statusDecisions.id }).from(statusDecisions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.driverKind, "pi_rpc"),
      eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "cancelled")))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, binding.companyId),
      eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.runId, binding.runId),
      eq(nativeRunFinalizations.phase, "committed"), eq(nativeRunFinalizations.decisionId, statusDecisions.id)))
    .where(and(eq(statusDecisions.companyId, binding.companyId), eq(statusDecisions.issueId, binding.issueId),
      eq(statusDecisions.runId, binding.runId), sql`${statusDecisions.id}::text = ${decisionId}`,
      eq(statusDecisions.reasonCode, "cancellation_run_only"), eq(statusDecisions.applicationState, "applied"),
      runOnlyCancellationCondition(db)));
  return Boolean(decision);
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
