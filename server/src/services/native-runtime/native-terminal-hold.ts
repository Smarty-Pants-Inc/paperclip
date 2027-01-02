import { and, desc, eq, exists, inArray, isNull, ne, notExists, or, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, type Db } from "@paperclipai/db";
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
export type KeptPiCrash = CrashSession & RunBinding & { sourceRunId: string; stoppedOpening?: true };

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
  if (await previousStartCrashed(db, binding, run.nativeSessionId)) return null;
  return { nativeSessionId: run.nativeSessionId, sessionId: checkpoint.sessionId, providerSessionId: checkpoint.providerSessionId };
}

export async function previousStartCrashed(db: Pick<Db, "select">, binding: RunBinding, nativeSessionId: string) {
  const [previous] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.nativeSessionId, nativeSessionId),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select source.created_at, source.id from heartbeat_runs source
      where source.company_id = ${binding.companyId} and source.id = ${binding.runId})`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return previous?.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE;
}

/** Admission holds the task lock. Serialize the handoff with a session reset;
 * a historical checkpoint alone must never grant a wake. */
export async function crashSourceStillSaved(tx: Pick<Db, "select">, binding: RunBinding) {
  const [saved] = await tx.select({ id: agentTaskSessions.id }).from(agentTaskSessions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, agentTaskSessions.companyId), eq(heartbeatRuns.agentId, agentTaskSessions.agentId),
    eq(heartbeatRuns.id, agentTaskSessions.lastRunId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,identity,sessionId}'`,
  )).where(and(eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, binding.issueId),
    eq(agentTaskSessions.lastRunId, binding.runId))).for("share", { of: agentTaskSessions });
  return Boolean(saved);
}

/** Fork: a start that got no answer from Pi while it opened the task's saved conversation. Its own hold names that
 * conversation, also once somebody closed the hold. A second such start in a row has no `crashSession`, and a later
 * run or a reset moves the saved pointer: neither is one. Nor is a start that was stopped, or one after which another
 * agent worked on the task. For the person's own next run, never the system's recovery. */
async function unansweredOpening(db: Pick<Db, "select">, binding: RunBinding) {
  const [row] = await db.select({ saved: sql<CrashSession>`${issueRecoveryActions.evidence}->'crashSession'`,
    pin: sql<unknown>`${nativeRunFinalizations.failureDetail}->'unadmittedOpening'` }).from(issueRecoveryActions)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.runId, binding.runId),
      eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`(${nativeRunFinalizations.failureDetail}#>>'{providerCrash,failedStage}' in ('initialize', 'thread_open')
        or ${nativeRunFinalizations.failureDetail}->'unadmittedOpening' is not null)`,
      sql`${nativeRunFinalizations.failureDetail}->'providerEventsExist' = 'false'::jsonb`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
      sql`not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'startupCancellation', 'cancelledByUserId', 'cancellation'], false)`,
      sql`not exists (select 1 from heartbeat_runs other where other.company_id = ${binding.companyId} and other.native_issue_id = ${binding.issueId}
        and other.agent_id <> ${binding.agentId} and other.created_at >= ${heartbeatRuns.createdAt})`))
    .innerJoin(agentTaskSessions, and(eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
      eq(agentTaskSessions.taskKey, binding.issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
      eq(agentTaskSessions.lastRunId, binding.runId),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${issueRecoveryActions.evidence}#>>'{crashSession,nativeSessionId}'`))
    .where(and(eq(issueRecoveryActions.companyId, binding.companyId), eq(issueRecoveryActions.sourceIssueId, binding.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, binding.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'runId' = ${binding.runId}`)).limit(1);
  return row;
}

// This only restricts the owner's message. Losing the stop, no-work proof or save must never
// change an exact opening into permission for a fresh one. The worker checks those proofs.
export async function messageOpeningPolicy(db: Pick<Db, "select">, binding: RunBinding) {
  const row = await unansweredOpening(db, binding);
  return row?.pin ? "exact" : row?.saved ? "keep" : null;
}

export async function unansweredPiStart(db: Pick<Db, "select">, binding: RunBinding): Promise<CrashSession | null> {
  const row = await unansweredOpening(db, binding);
  if (row?.pin && !await (await import("./unadmitted-opening.fork.js")).stoppedOpening(db, binding, row.pin)) return null;
  return row?.saved ?? null;
}

// A message can win before the watchdog delivers. Only its own committed continuation
// receipt binds the message to this run. Recheck the person, pointer, stop and save on every read.
async function explicitOpening(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
  const { companyId, issueId, agentId, runId } = binding;
  const context = heartbeatRuns.contextSnapshot;
  const receipt = sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'`;
  const [source] = await db.select({ id: sql<string>`${receipt}->>'previousRunId'` }).from(heartbeatRuns)
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "cancelled"),
      sql`${receipt}->>'runId' = ${heartbeatRuns.id}::text`,
      sql`${receipt}->>'actorId' = ${heartbeatRuns.responsibleUserId}`,
      sql`${receipt}->>'commentId' = ${context}#>>'{explicitUserContinuation,commentId}'`,
      sql`${receipt}->>'previousRunId' = ${context}#>>'{explicitUserContinuation,previousRunId}'`))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      sql`${nativeRunFinalizations.runId}::text = ${receipt}->>'previousRunId'`,
      sql`${nativeRunFinalizations.failureDetail}->'unadmittedOpening' is not null`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId),
      sql`${context}->'requireSameSession' = 'true'::jsonb and ${context}->>'issueId' = ${issueId}`)).limit(1);
  const kept = source && await personsPiCrash(db, binding, source.id);
  return kept ? { ...kept, stoppedOpening: true } : null;
}

/** A wake can demand an exact resume, but only a committed delivery or explicit message can authorize one.
 * In particular an unrelated wake naming a resolved hold cannot use its predecessor. */
export async function readKeptPiCrash(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
  const { allocationRetryChain, onlyStartsSince } = await import("./unadmitted-opening.fork.js");
  const direct = await deliveredCrash(db, binding);
  if (direct) return !direct.stoppedOpening || await onlyStartsSince(db, binding, direct.sourceRunId, [binding.runId]) ? direct : null;
  // A transient failure to get a replacement has no Pi checkpoint. Keep the
  // scheduler's immediate parent for accounting, not as the source of the save.
  const chain = await allocationRetryChain(db, binding);
  const first = { ...binding, runId: chain?.at(-1) ?? binding.runId };
  const delivered = chain && await deliveredCrash(db, first), kept = delivered ?? await boundOpening(db, first);
  return kept?.stoppedOpening && await onlyStartsSince(db, binding, kept.sourceRunId, chain ?? [binding.runId], !delivered)
    ? { ...kept, runId: binding.runId } : null;
}

// The run was bound to this opening when it started (openingToContinue). The mark alone proves nothing.
async function boundOpening(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
  const context = heartbeatRuns.contextSnapshot;
  const [run] = await db.select({ opening: sql<string | null>`${context}->>'stoppedOpeningRunId'` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.id, binding.runId),
    isNull(heartbeatRuns.scheduledRetryReason), sql`${context}->'requireSameSession' = 'true'::jsonb and ${context}->>'issueId' = ${binding.issueId}`));
  if (!run?.opening || await messageOpeningPolicy(db, { ...binding, runId: run.opening }) !== "exact") return null;
  const kept = await personsPiCrash(db, binding, run.opening);
  return kept ? { ...kept, stoppedOpening: true } : null;
}

async function deliveredCrash(db: Db, binding: RunBinding): Promise<KeptPiCrash | null> {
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
  if (!row) return explicitOpening(db, binding);
  const fresh = row.evidence.freshContinuation as { session?: string; failureCode?: string; sourceRunId?: string } | undefined;
  const saved = row?.evidence.crashSession as Partial<CrashSession> | undefined;
  if (!row?.sourceRunId || row.evidence.runId !== row.sourceRunId || row.evidence.continuationDelivery !== "delivered"
    || fresh?.sourceRunId !== row.sourceRunId || fresh?.session !== "kept" || fresh.failureCode !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE
    || typeof saved?.nativeSessionId !== "string" || !saved.nativeSessionId || typeof saved.sessionId !== "string" || !saved.sessionId
    || typeof saved.providerSessionId !== "string" || !saved.providerSessionId) return null;
  if (row.evidence.unadmittedOpening && !await (await import("./unadmitted-opening.fork.js")).stoppedOpening(db,
    { ...binding, runId: row.sourceRunId }, row.evidence.unadmittedOpening)) return null;
  return { ...binding, ...(row.evidence.unadmittedOpening ? { stoppedOpening: true as const } : {}),
    sourceRunId: row.sourceRunId, nativeSessionId: saved.nativeSessionId,
    sessionId: saved.sessionId, providerSessionId: saved.providerSessionId };
}

/** The same for a run that the system's pass did not deliver: a message or a Retry of the person that start acted for,
 * or an agent's comment for that same person. Never with another person's words in it. */
export async function personsPiCrash(db: Db, binding: RunBinding, failedRunId: unknown): Promise<KeptPiCrash | null> {
  if (typeof failedRunId !== "string" || !await actsForSamePerson(db, binding, failedRunId)) return null;
  const saved = await unansweredPiStart(db, { ...binding, runId: failedRunId });
  return saved ? { ...binding, ...saved, sourceRunId: failedRunId } : null;
}

/** The run acts for the person the failed one acted for, and nobody else wrote in it or asked for a new conversation. */
export async function actsForSamePerson(db: Pick<Db, "select">, binding: RunBinding, failedRunId: string) {
  const context = heartbeatRuns.contextSnapshot, person = heartbeatRuns.responsibleUserId;
  const [own] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.agentId, binding.agentId),
    sql`${context}->'forceFreshSession' is distinct from 'true'::jsonb`,
    sql`exists (select 1 from heartbeat_runs failed where failed.company_id = ${binding.companyId} and failed.id::text = ${failedRunId}
      and failed.responsible_user_id = ${person})`,
    sql`not exists (select 1 from agent_wakeup_requests asked where asked.company_id = ${binding.companyId} and asked.id = ${heartbeatRuns.wakeupRequestId}
      and asked.requested_by_actor_type = 'user' and asked.requested_by_actor_id is distinct from ${person})`,
    sql`not exists (select 1 from ${issueComments} where ${issueComments.companyId} = ${binding.companyId}
      and ${issueComments.issueId} = ${binding.issueId} and ${issueComments.authorType} = 'user' and ${issueComments.authorUserId} is distinct from ${person}
      and (${issueComments.id}::text = ${context}->>'wakeCommentId' or ${context}->'wakeCommentIds' ? ${issueComments.id}::text))`));
  return Boolean(own);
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
