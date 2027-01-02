import { and, desc, eq, exists, inArray, isNull, ne, notExists, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentTaskSessions, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
import { nativeCancelledTerminalCondition } from "./native-accepted-outcome.js";
import { dependencyCheckoutVersion, settledDependencyDecision } from "../issue-dependency-wakeups.js";
import { savedDecision } from "../saved-receipt-authority.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-recovery-wait-codes.js";
import { HELD_RECOVERY_BOUND_MS } from "../held-recovery-stop-at.js";
import { COMMENT_AGAIN_KEY } from "../../lib/queued-comment-context.js";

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
export { NATIVE_PROVIDER_CRASH_HOLD_CAUSE };
/** A terminal failure whose failure transaction also records the system's save of that run's files. */
export const NATIVE_SAVED_WORK_HOLD_CAUSES = ["native_provider_terminal_failed", "native_session_retry_exhausted",
  "native_restart_recovery_blocked"] as const;
/** Evidence of a hold whose run left the task's saved files exactly as they were, so no save was recorded beside it. */
export const WORKSPACE_UNCHANGED_KEY = "workspaceUnchanged";
export const NATIVE_HANDOFF_CAUSES = [NATIVE_TERMINAL_HOLD_CAUSE, UNVERIFIED_PROVIDER_FAILURE, NATIVE_PROVIDER_CRASH_HOLD_CAUSE,
  ...NATIVE_SAVED_WORK_HOLD_CAUSES];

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
  // Fork: recorded recovery and dependency wakes both require their own checkout.
  const saved = savedDecision(run);
  const automatic = saved?.kind === "dependency" || saved?.kind === "recorded" ? saved : null;
  if (!automatic && !automaticCrashResume(context)) return true;
  if (!task || task.id !== context.issueId || task.assigneeAgentId !== run.agentId ||
      task.executionRunId !== run.id || task.checkoutRunId !== run.id) return false;
  // The adjacent savedRunCurrent verifies the version, including runnable moves by people or agents.
  if (automatic?.kind === "recorded") return ["todo", "in_progress"].includes(task.status)
    && task.lastStatusDecisionId === automatic.lastStatusDecisionId;
  return automatic ? task.status === "in_progress" && task.statusVersion === dependencyCheckoutVersion(automatic)
    && task.lastStatusDecisionId === automatic.lastStatusDecisionId : crashDecisionCurrent(task, context);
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

/** Fork: the hold names the one run that goes on after the crash. That run can have to wait before it starts, for example for the
 * agent's account, and then its retry starts in its place. This follows such retries back to the run that the hold names. Each
 * run between them ended before any provider work and was made for the same hold. */
async function namedCrashRun(db: Db, binding: RunBinding): Promise<string> {
  const waited = alias(heartbeatRuns, "waited");
  let runId = binding.runId;
  for (let steps = 0; steps < 64; steps++) {
    const [prior] = await db.select({ id: waited.id }).from(heartbeatRuns).innerJoin(waited, and(eq(waited.companyId, heartbeatRuns.companyId),
      eq(waited.id, heartbeatRuns.retryOfRunId), eq(waited.agentId, heartbeatRuns.agentId), inArray(waited.status, ["cancelled", "failed"]),
      isNull(waited.nativeSessionId), sql`${waited.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb`,
      sql`${waited.contextSnapshot}->'requireSameSession' = 'true'::jsonb`,
      sql`${waited.contextSnapshot}->>'recoveryActionId' = ${heartbeatRuns.contextSnapshot}->>'recoveryActionId'`))
      .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, binding.agentId)));
    if (!prior) break;
    runId = prior.id;
  }
  return runId;
}

// A dependency wake has an ordinary reconciliation record, not a provider crash hold.
const afterDependencies = sql`${issueRecoveryActions.evidence}#>'{freshContinuation,awaitedTasksDone}' = 'true'::jsonb`;

/** A wake can demand an exact resume, but only the watchdog's committed delivery can authorize one.
 * In particular an unrelated wake naming a resolved hold cannot use its predecessor. */
export async function readKeptPiCrash(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
  const namedRunId = await namedCrashRun(db, binding);
  const [row] = await db.select({ sourceRunId: heartbeatRuns.retryOfRunId, evidence: issueRecoveryActions.evidence })
    .from(heartbeatRuns).innerJoin(issueRecoveryActions, and(
      eq(issueRecoveryActions.companyId, heartbeatRuns.companyId), eq(issueRecoveryActions.sourceIssueId, binding.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, heartbeatRuns.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.outcome, "restored"),
      or(eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), afterDependencies),
      sql`${issueRecoveryActions.id}::text = ${heartbeatRuns.contextSnapshot}->>'recoveryActionId'`,
      sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${heartbeatRuns.id}::text`,
    )).innerJoin(agentTaskSessions, and(
      eq(agentTaskSessions.companyId, heartbeatRuns.companyId), eq(agentTaskSessions.agentId, heartbeatRuns.agentId),
      eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
      eq(agentTaskSessions.lastRunId, heartbeatRuns.retryOfRunId),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${issueRecoveryActions.evidence}#>>'{crashSession,nativeSessionId}'`,
    )).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, namedRunId),
      eq(heartbeatRuns.agentId, binding.agentId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${binding.issueId}`,
      // Fork: the run of a comment that came back can still turn out to be another person's while it is prepared. Then it is not given this conversation.
      sql`((${heartbeatRuns.contextSnapshot}->${sql.raw(`'${COMMENT_AGAIN_KEY}'`)} is null and (${afterDependencies}) is not true)
        or exists (select 1 from heartbeat_runs fallen where fallen.company_id = ${heartbeatRuns.companyId}
        and fallen.id = ${heartbeatRuns.retryOfRunId} and fallen.responsible_user_id is not distinct from ${heartbeatRuns.responsibleUserId}))`));
  const fresh = row?.evidence.freshContinuation as { session?: string; failureCode?: string; sourceRunId?: string } | undefined;
  const saved = row?.evidence.crashSession as Partial<CrashSession> | undefined;
  if (!row?.sourceRunId || row.evidence.runId !== row.sourceRunId || row.evidence.continuationDelivery !== "delivered"
    || fresh?.sourceRunId !== row.sourceRunId || fresh?.session !== "kept" || fresh.failureCode !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE
    || typeof saved?.nativeSessionId !== "string" || !saved.nativeSessionId || typeof saved.sessionId !== "string" || !saved.sessionId
    || typeof saved.providerSessionId !== "string" || !saved.providerSessionId) return null;
  return { ...binding, sourceRunId: row.sourceRunId, nativeSessionId: saved.nativeSessionId,
    sessionId: saved.sessionId, providerSessionId: saved.providerSessionId };
}

/** Fork: whether a run that goes on after a crash need not have the saved conversation: it brings a comment back (comment-after-crash.fork.ts). When the
 * server itself refuses that conversation before Pi is asked for it, for example because the agent has another provider's model since, such a run
 * begins a new one. After any other crash the refusal stands, and a person is asked. */
export async function mayBeginAnew(db: Db, binding: RunBinding, context: Record<string, unknown> | null): Promise<boolean> {
  if (context?.requireSameSession !== true || typeof context.recoveryActionId !== "string") return false;
  const [record] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, binding.companyId),
    eq(issueRecoveryActions.sourceIssueId, binding.issueId), eq(issueRecoveryActions.returnOwnerAgentId, binding.agentId), eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.id}::text = ${context.recoveryActionId}`, sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${await namedCrashRun(db, binding)}`,
    or(sql`${issueRecoveryActions.evidence}#>'{freshContinuation,commentAgain}' is not null`, afterDependencies))).limit(1);
  return record !== undefined;
}

/** The same for a run of which only the id is at hand, while it is prepared. */
export async function runMayBeginAnew(db: Db, binding: RunBinding): Promise<boolean> {
  const [run] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId)));
  return run !== undefined && await mayBeginAnew(db, binding, run.context);
}

/** Takes the demand for the saved conversation off such a run. The selection that follows is an ordinary one. */
export async function withdrawKeptPiCrash(db: Db, binding: RunBinding, context: Record<string, unknown>): Promise<boolean> {
  if (!await mayBeginAnew(db, binding, context)) return false;
  delete context.requireSameSession;
  await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'requireSameSession'` })
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId)));
  return true;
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
/** Fork: how long after its due time the system's own check may still run before the hold goes to the board. */
export const NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS = 2 * 60_000;

/**
 * The system's own save of the same run is still able to act (or has completed and the fresh continuation can act).
 * An exhausted save has handed back to the board and no longer covers this terminal hold.
 */
export function savedWorkspaceForRunCondition() {
  return sql<boolean>`exists (
    select 1 from issue_recovery_actions saved
    where saved.company_id = ${issueRecoveryActions.companyId}
      and saved.source_issue_id = ${issueRecoveryActions.sourceIssueId}
      and saved.kind = 'active_run_watchdog'
      and saved.fingerprint = 'native-workspace:' || (${issueRecoveryActions.evidence}->>'runId')
      and saved.status = 'resolved'
      and saved.evidence ? 'systemRecovery'
      and saved.evidence #>> '{systemRecovery,schema}' = 'paperclip.system-recovery.v1'
      and saved.evidence #>> '{systemRecovery,sourceRunId}' = ${issueRecoveryActions.evidence}->>'runId'
  )`;
}

function savedWorkspaceStillSystems() {
  return sql<boolean>`exists (
    select 1 from issue_recovery_actions saved
    where saved.company_id = ${issueRecoveryActions.companyId}
      and saved.source_issue_id = ${issueRecoveryActions.sourceIssueId}
      and saved.kind = 'active_run_watchdog'
      and saved.fingerprint = 'native-workspace:' || (${issueRecoveryActions.evidence}->>'runId')
      and saved.status = 'resolved'
      and saved.owner_type = 'system'
      and saved.evidence ? 'systemRecovery'
      and saved.evidence #>> '{systemRecovery,schema}' = 'paperclip.system-recovery.v1'
      and saved.evidence #>> '{systemRecovery,sourceRunId}' = ${issueRecoveryActions.evidence}->>'runId'
      and saved.evidence #>> '{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence', 'complete')
  )`;
}

/**
 * An open native terminal hold the system still owns and the disposition pass acts on. A hold that workspace
 * recovery adopted (`systemRecovery` evidence) is left to that recovery and its own board handoff. A terminal
 * hold written beside the system's save of the same run stays the system's only while that save or its fresh
 * continuation can still act; an exhausted save or a refused continuation hands it to the board once.
 */
export function systemHeldNativeTerminalHoldCondition() {
  return and(
    eq(issueRecoveryActions.ownerType, "system"),
    eq(issueRecoveryActions.kind, "active_run_watchdog"),
    or(
      and(eq(issueRecoveryActions.status, "active"),
        inArray(issueRecoveryActions.cause, [NATIVE_TERMINAL_HOLD_CAUSE, UNVERIFIED_PROVIDER_FAILURE]),
        // A newer same-run continuation written beside the system's save is
        // covered only while that save still systems. An exhausted save hands
        // the newest same-run hold to the board; it no longer covers this one.
        or(sql`not (${savedWorkspaceForRunCondition()})`, savedWorkspaceStillSystems())),
      // Fork: a crash keeps its bound also after the save has given up: nothing else would tell a person then.
      and(eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE)),
      and(eq(issueRecoveryActions.status, "active"),
        inArray(issueRecoveryActions.cause, [...NATIVE_SAVED_WORK_HOLD_CAUSES]),
        // A run proven not to have changed a file needs no save: its last saved version is what the continuation uses.
        or(savedWorkspaceStillSystems(), sql`${issueRecoveryActions.evidence}->'${sql.raw(WORKSPACE_UNCHANGED_KEY)}' = 'true'::jsonb`)),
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

/** Fork: a hold whose task only waits for another task has nothing to hand off. That can take longer than the bound.
 * A wait for a cancelled task never ends by itself: a person must say what comes in its place. */
export function nativeTerminalHoldHandOffCondition() {
  return and(systemHeldNativeTerminalHoldCondition(), sql`not ${waitsForPauseEnd()}`,
    sql`(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' is distinct from 'dependency_wait' or exists (
      select 1 from issue_relations awaits inner join issues awaited on awaited.company_id = awaits.company_id and awaited.id = awaits.issue_id
      where awaits.company_id = ${issueRecoveryActions.companyId} and awaits.related_issue_id = ${issueRecoveryActions.sourceIssueId}
        and awaits.type = 'blocks' and awaited.status = 'cancelled'))`)!;
}

/** Fork: when the bound of a hold begins: with the hold, or, if its task waited after that for another task or for the end of a pause, with the end of that wait. */
export function nativeTerminalHoldBoundFromSql() {
  return sql`greatest(date_trunc('milliseconds', ${issueRecoveryActions.createdAt}),
    to_timestamp((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,waitedUntil}')::bigint / 1000.0))`;
}

/** Fork: evidence key of a superseded review's hold. Only the proof that its Runner ended clears it. */
export const AWAITS_REVIEW_STOP_KEY = "awaitsReviewStop";
const awaitsReviewStop = () => sql`${issueRecoveryActions.evidence} ? ${sql.raw(`'${AWAITS_REVIEW_STOP_KEY}'`)}`;

/** Fork: the holds that the 30-minute bound hands to the board. A superseded review's hold counts also when the recovery
 * pass closed it without replay, but only while its task still waits for it and no other hold is open there. */
export function timedNativeTerminalHoldCondition() {
  return or(and(nativeTerminalHoldHandOffCondition(), sql`not (${awaitsReviewStop()})`), and(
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

const crashInReview = () => sql`(${issueRecoveryActions.cause} = ${NATIVE_PROVIDER_CRASH_HOLD_CAUSE} and exists (select 1 from issues reviewed
  where reviewed.company_id = ${issueRecoveryActions.companyId} and reviewed.id = ${issueRecoveryActions.sourceIssueId} and reviewed.status = 'in_review'))`;

/** Fork: what the last check of a hold found when the agent or the company is paused (fresh-continuation-fallback.ts, personOwnedTaskWait). */
export const PAUSE_WAIT_REASONS = ["agent_not_available", "company_paused"] as const;
/** Fork: Pi crashed on a task in review while the agent or the company is paused. The comment is heard when the pause ends, however long it lasts
 * (comment-after-crash.fork.ts), so nobody is asked before that. An agent that is gone does not come back: then a person is asked at the bound. */
function waitsForPauseEnd() {
  return sql`(${crashInReview()} and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'person_owned'
    and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' in (${sql.join(PAUSE_WAIT_REASONS.map(reason => sql`${reason}`), sql`, `)})
    and exists (select 1 from agents paused where paused.company_id = ${issueRecoveryActions.companyId} and paused.id = ${issueRecoveryActions.returnOwnerAgentId}
      and paused.status not in ('terminated', 'pending_approval')))`;
}

/** Fork: when a timed hold goes to the board (epoch ms): at its bound, or, when the hourly back-off had already set the
 * system's own next check by then, just after that check is due. A check made after the bound earns no further wait.
 * On a task in review a crash goes there at its bound in any case: everybody else waits for that (crash-start-owed.fork.ts). */
export function nativeTerminalHoldHandOffAtSql() {
  const check = (key: "checkedAt" | "nextCheckAt") => sql`(${issueRecoveryActions.evidence}#>>${sql.raw(`'{freshContinuationCheck,${key}}'`)})::bigint`;
  const bound = sql`((extract(epoch from ${nativeTerminalHoldBoundFromSql()}) * 1000)::bigint
    + ${sql.raw(String(NATIVE_TERMINAL_HOLD_HANDOFF_MS))})`;
  return sql<string>`(case when not (${awaitsReviewStop()}) and not ${crashInReview()} and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'backoff'
    and ${check("checkedAt")} < ${bound}
    then greatest(${bound}, ${check("nextCheckAt")} + ${sql.raw(String(NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS))}) else ${bound} end)`;
}

/** When the oldest system-held native terminal hold is due for its board handoff (epoch ms), if any. */
export async function nextNativeTerminalHoldHandOffAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ at: sql<string | null>`min(${nativeTerminalHoldHandOffAtSql()})` })
    .from(issueRecoveryActions).where(timedNativeTerminalHoldCondition()); // Fork: also a superseded review's hold.
  return row?.at ? Number(row.at) : null;
}
