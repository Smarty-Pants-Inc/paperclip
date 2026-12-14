import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
  readFailedBeforeProviderTurnRecord, type FailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

type Run = typeof heartbeatRuns.$inferSelect;

/** The technical cause of a run whose provider refused to open its session (#23884). */
export const STARTUP_REFUSED_SESSION_CAUSE = "provider_session_open_refused";

/** Commands that settle or close a Runner without doing provider work (durable-prp-control-plane.ts workCommandIds). */
const MAINTENANCE_COMMANDS = new Set(["turn.stop", "runner.drain", "runner.suspend", "session.snapshot", "session.close"]);

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The run's own complete controller journal: a fresh Runner of this run that prepared the run, then had its
 * session.open refused, and journaled no other work command. The controller journals every command before it
 * sends it, so no session of this run opened and no turn of it reached the provider. Anything else proves nothing. */
async function journalShowsRefusedSessionOpen(db: Pick<Db, "select">, run: Run): Promise<boolean> {
  const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId: run.nativeIssueId!, runId: run.id })
    .catch(() => null);
  if (!journal || journal.predecessor !== null) return false;
  let state: Record<string, unknown>;
  try { state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state); } catch { return false; }
  // A compacted journal may have dropped a command it once held.
  if (object(state.identity).runId !== run.id || state.compactedThroughControllerSeq != null
    || state.completedWarmTransition != null) return false;
  const work: Record<string, unknown>[] = [];
  for (const [part, value] of journal.records) {
    if (!part.startsWith("command:")) continue;
    let command: Record<string, unknown>;
    try { command = object(JSON.parse(value)); } catch { return false; }
    if (!MAINTENANCE_COMMANDS.has(String(command.type))) work.push(command);
  }
  const opens = work.filter(command => command.type === "session.open");
  return opens.length > 0 && opens.every(command => command.status === "failed")
    && work.every(command => command.type === "session.open" || (command.type === "run.prepare" && command.status === "completed"));
}

/** Every proof except the record itself: a failed native run whose provider failure is a startup refusal, with no
 * recorded provider session, no result, no provider-work event, no turn in its checkpoint, and its own journal
 * showing the refused session.open and no other work (journalShowsRefusedSessionOpen). */
async function startupRefusalEvidence(db: Pick<Db, "select">, run: Run): Promise<boolean> {
  if (run.status !== "failed" || run.runtimeMode !== "native" || !run.nativeIssueId || run.sessionIdAfter !== null) return false;
  if (readProviderFailure(run.resultJson?.providerFailure)?.phase !== "startup") return false;
  const checkpoint = object(object(run.runnerProfileJson).sessionCheckpoint);
  if (checkpoint.activeTurnId != null || checkpoint.semanticResult != null || checkpoint.terminal != null
    || (Array.isArray(checkpoint.terminalTurns) && checkpoint.terminalTurns.length > 0)) return false;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  if (result) return false;
  const [work] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  return !work && await journalShowsRefusedSessionOpen(db, run);
}

/**
 * #23884: the provider refused to open the session of a native run (for example a model its catalog does not offer),
 * so no provider turn ran and no tool touched the workspace. When every proof of startupRefusalEvidence holds, this
 * records the same before-provider-turn proof a failed setup records (failed-before-provider-turn.ts), with this
 * technical cause. The run keeps its own failure and remedy. Anything missing or contrary records nothing.
 */
export async function recordStartupRefusalBeforeProviderTurn(tx: Pick<Db, "select" | "update">, run: Run): Promise<Run> {
  if (readFailedBeforeProviderTurnRecord(run.runnerProfileJson) !== null || !await startupRefusalEvidence(tx, run)) return run;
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
