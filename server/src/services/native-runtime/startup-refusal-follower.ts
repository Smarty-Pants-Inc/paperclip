import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
  piModelRefusedBeforeTurn, readFailedBeforeProviderTurnRecord, STARTUP_REFUSED_SESSION_CAUSE, type FailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { journalSuspendCompleted, PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Journal = Awaited<ReturnType<typeof loadNativeRunnerCheckpoint>>;
/** The run's native coordinator row; it records the terminal attempt's own failure. */
type TerminalAttempt = Pick<typeof nativeRunFinalizations.$inferSelect, "phase" | "failureCode" | "failureDetail">;

export { STARTUP_REFUSED_SESSION_CAUSE };

/** Commands that settle or close a Runner without doing provider work (durable-prp-control-plane.ts workCommandIds). */
const MAINTENANCE_COMMANDS = new Set(["turn.stop", "runner.drain", "runner.suspend", "session.snapshot", "session.close"]);

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** A run.attach the Runner definitely refused while it reopened the saved provider session under this run's own
 * authority. The Runner opens the provider session inside that command (provider_backend.rs run.attach), so a
 * failed command with the provider's typed startup refusal opened none. A hand-over to a next run's authority
 * (paperclipNextAuthority) or an unknown outcome is not this. */
function refusedOwnRunAttach(command: Record<string, unknown>): boolean {
  const outcome = object(object(command.result).result);
  return command.type === "run.attach" && command.status === "failed" && object(command.payload).paperclipNextAuthority === undefined
    && outcome.code === "command_execution_failed" && readProviderFailure(outcome.providerFailure)?.phase === "startup";
}

/** The run's own complete controller journal: a Runner of this run whose every attempt to open a provider session
 * was refused (a session.open, or the run.attach that restores a saved session), after at most a completed
 * run.prepare, and which journaled no other work command. The controller journals every command before it sends
 * it, so no session of this run opened and no turn of it reached the provider. Anything else proves nothing. */
function journalShowsRefusedSessionOpen(journal: Journal, run: Run, requireModelAttach = false): boolean {
  if (!journal || journal.predecessor !== null) return false;
  let state: Record<string, unknown>;
  try { state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state); } catch { return false; }
  // A compacted journal may have dropped a command it once held.
  if (object(state.identity).runId !== run.id || state.compactedThroughControllerSeq != null
    || state.completedWarmTransition != null || state.warmTransition != null || state.stagedRunAttachment != null) return false;
  const work: Record<string, unknown>[] = [];
  for (const [part, value] of journal.records) {
    if (!part.startsWith("command:")) continue;
    let command: Record<string, unknown>;
    try { command = object(JSON.parse(value)); } catch { return false; }
    if (!MAINTENANCE_COMMANDS.has(String(command.type))) work.push(command);
  }
  // A restored session is this run's own session, and its journal also holds the Runner's own events; none of
  // them may be provider work.
  if (work.some(command => command.type === "run.attach") && object(state.identity).normalizedSessionId !== run.nativeSessionId) return false;
  if (work.some(command => command.type === "run.attach")) for (const [part, value] of journal.records) {
    if (!part.startsWith("event:")) continue;
    try { if ((PROVIDER_WORK_EVENT_TYPES as readonly string[]).includes(String(object(JSON.parse(value)).eventType))) return false; }
    catch { return false; }
  }
  // Fork: the suspension may be read only for the refused attachment itself.
  // A session.open (including an attempt at replacement) is not that attachment.
  if (requireModelAttach) {
    if (work.length !== 1 || !refusedOwnRunAttach(work[0]!)) return false;
    const failure = readProviderFailure(object(object(work[0]!.result).result).providerFailure);
    return failure?.category === "model_unavailable" && failure.retryability === "requires_action";
  }
  return work.some(command => command.type === "session.open" || command.type === "run.attach")
    && work.every(command => (command.type === "session.open" && command.status === "failed") || refusedOwnRunAttach(command)
      || (command.type === "run.prepare" && command.status === "completed"));
}

/** The terminal attempt's typed refusal. The coordinator keeps the terminal attempt's providerFailure, or, for a
 * refusal met while a saved session was reopened, only its recoveryProviderFailure, which counts only when that
 * attempt recorded no provider work (providerEventsExist false). Without a coordinator record, the run row's. */
function terminalAttemptRefusal(run: Run, terminal: TerminalAttempt | null | undefined) {
  const detail = terminal?.phase === "terminal_failure" && terminal.failureCode === run.errorCode
    ? object(terminal.failureDetail) : null;
  const direct = readProviderFailure(detail?.providerFailure);
  if (direct) return direct;
  if (detail && Object.hasOwn(detail, "recoveryProviderFailure"))
    return detail.providerEventsExist === false ? readProviderFailure(detail.recoveryProviderFailure) : null;
  return readProviderFailure(run.resultJson?.providerFailure);
}

/** Every proof except the record itself: a failed native run whose terminal attempt's provider failure is a startup
 * refusal, with no recorded provider session, no result, no provider-work event, no turn in its checkpoint, and its
 * own journal showing the refused session.open and no other work (journalShowsRefusedSessionOpen). */
async function startupRefusalEvidence(db: Pick<Db, "select">, run: Run, terminal?: TerminalAttempt | null,
  suspendedAttachment?: NonNullable<Journal>): Promise<boolean> {
  if (run.status !== "failed" || run.runtimeMode !== "native" || !run.nativeIssueId || run.sessionIdAfter !== null) return false;
  if (terminalAttemptRefusal(run, terminal)?.phase !== "startup") return false;
  const checkpoint = object(object(run.runnerProfileJson).sessionCheckpoint);
  if (checkpoint.activeTurnId != null || checkpoint.semanticResult != null || checkpoint.terminal != null
    || (Array.isArray(checkpoint.terminalTurns) && checkpoint.terminalTurns.length > 0)) return false;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  if (result) return false;
  const [work] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  if (work) return false;
  if (suspendedAttachment) return journalShowsRefusedSessionOpen(suspendedAttachment, run, true);
  return journalShowsRefusedSessionOpen(await loadNativeRunnerCheckpoint(db, {
    companyId: run.companyId, issueId: run.nativeIssueId, runId: run.id,
  }).catch(() => null), run);
}

// Fork: after a cold rotation the suspended Runner belongs to the refused
// run, even though the conversation and pack still belong to its predecessor.
// This permits a read of that exact suspension, never adoption of a live Runner.
export async function suspendedModelRefusal(db: Pick<Db, "select">, binding: {
  companyId: string; issueId: string; runId: string;
}) {
  const [row] = await db.select({ run: heartbeatRuns, terminal: nativeRunFinalizations }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.issueId, binding.issueId)))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.errorCode, "native_provider_model_rejected")));
  if (!row) return null;
  const { run, terminal } = row;
  if (!piModelRefusedBeforeTurn(run) || !run.finishedAt || terminal.phase !== "terminal_failure" ||
      terminal.failureCode !== run.errorCode || terminal.leaseOwner || terminal.resultId ||
      (terminal.recoveryState && terminal.recoveryState !== "blocked")) return null;
  const { companyId, issueId, runId } = binding;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
  if (!journal || journal.recoveryEvidence.runnerInstanceId !== run.runnerInstanceId ||
      journal.recoveryEvidence.normalizedSessionId !== run.nativeSessionId || !journalSuspendCompleted(journal) ||
      !await startupRefusalEvidence(db, run, terminal, journal)) return null;
  return journal;
}

/**
 * #23884: the provider refused to open the session of a native run (for example a model its catalog does not offer),
 * so no provider turn ran and no tool touched the workspace. When every proof of startupRefusalEvidence holds, this
 * records the same before-provider-turn proof a failed setup records (failed-before-provider-turn.ts), with this
 * technical cause. The run keeps its own failure and remedy. Anything missing or contrary records nothing.
 */
export async function recordStartupRefusalBeforeProviderTurn(tx: Pick<Db, "select" | "update">, run: Run,
  terminal?: TerminalAttempt | null): Promise<Run> {
  if (readFailedBeforeProviderTurnRecord(run.runnerProfileJson) !== null || !await startupRefusalEvidence(tx, run, terminal)) return run;
  const record: FailedBeforeProviderTurnRecord = { schema: FAILED_BEFORE_PROVIDER_TURN_SCHEMA,
    cause: NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, technicalCause: STARTUP_REFUSED_SESSION_CAUSE,
    proof: { source: "runner_ledger", noProviderTurn: true, provenAt: new Date().toISOString() } };
  const [updated] = await tx.update(heartbeatRuns).set({
    runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [FAILED_BEFORE_PROVIDER_TURN_KEY]: record })}::jsonb`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "failed")))
    .returning();
  return updated ?? run;
}

/** The run carries the recorded startup-refusal proof. */
export function refusedAtStartupWithoutProviderTurn(run: Pick<Run, "runnerProfileJson">): boolean {
  return readFailedBeforeProviderTurnRecord(run.runnerProfileJson)?.technicalCause === STARTUP_REFUSED_SESSION_CAUSE;
}

/**
 * Hands the exact host-synced workspace descriptor of a run with that proof on at its saved version, as
 * settleUnchangedNativeWorkspace does for a run stopped before its Runner attached: nothing ran in the sandbox,
 * so it is no longer a pending export source and is torn down or reused normally. Only that failed run, its
 * unchanged prepared descriptor and the recorded proof qualify; the caller holds the run lock.
 */
export async function settleStartupRefusedNativeWorkspace(tx: Pick<Db, "update">, run: Run): Promise<Run | null> {
  const descriptor = object(run.runnerProfileJson).nativeWorkspaceSync;
  if (!refusedAtStartupWithoutProviderTurn(run) || object(descriptor).state !== "prepared") return null;
  const [settled] = await tx.update(heartbeatRuns).set({
    runnerProfileJson: sql`(${heartbeatRuns.runnerProfileJson} - 'nativeWorkspaceSync')
      || jsonb_build_object('nativeWorkspaceSyncReleasedUnchanged', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync')`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "failed"),
    sql`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync' = ${JSON.stringify(descriptor)}::jsonb`,
    sql`coalesce(${heartbeatRuns.runnerProfileJson}->'remoteWorkspace', 'null'::jsonb) = 'null'::jsonb`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{failedBeforeProviderTurn,technicalCause}' = ${STARTUP_REFUSED_SESSION_CAUSE}`,
  )).returning();
  return settled ?? null;
}
