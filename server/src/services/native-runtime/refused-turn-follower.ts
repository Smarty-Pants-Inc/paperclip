import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
  PROVIDER_TURN_EVENT_TYPES, readFailedBeforeProviderTurnRecord, REFUSED_TURN_COMMAND_CAUSE, REFUSED_TURN_COMMAND_MESSAGE,
  type FailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { NATIVE_RUN_PAYLOAD_TOO_LARGE } from "./native-run-payload-too-large.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { handedOverWithoutWork, journalSuspendCompleted } from "./stopped-follower.js";

type Run = typeof heartbeatRuns.$inferSelect;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The provider session of the run whose Runner `runId` took over, when its profile names one. */
export async function inheritedSessionId(db: Pick<Db, "select">, companyId: string, runId: string,
  profile: unknown): Promise<string | null> {
  const inherited = object(profile).inheritedProcessIdentityRunId;
  if (typeof inherited !== "string" || !inherited || inherited === runId) return null;
  const [predecessor] = await db.select({ sessionIdAfter: heartbeatRuns.sessionIdAfter }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, inherited))).limit(1);
  return predecessor?.sessionIdAfter ?? null;
}

/** The follower's own journal proves no turn of it reached the Runner; a missing or unreadable one proves nothing. */
export async function journalShowsNoTurn(db: Pick<Db, "select">, run: Pick<Run, "companyId" | "id">,
  issueId: string, inherited: string, suspended: boolean): Promise<boolean> {
  const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId, runId: run.id }).catch(() => null);
  if (!journal) return false;
  // A compacted journal may have dropped a turn command it once held.
  let header: Record<string, unknown>;
  try { header = object(object(JSON.parse(journal.records.get("header") ?? "null")).state); } catch { return false; }
  return header.compactedThroughControllerSeq == null && handedOverWithoutWork(journal, run.id, inherited)
    && (!suspended || journalSuspendCompleted(journal));
}

/** Every proof except the record itself: the controller's own refusal (the same failure code also covers other
 * payload bounds), the inherited Runner and its provider session, no turn in the rebound checkpoint, results or
 * events, and the follower's own journal holding only the handover and no work command. */
async function refusedTurnEvidence(db: Pick<Db, "select">, run: Run, suspended: boolean): Promise<boolean> {
  if (run.status !== "failed" || run.errorCode !== NATIVE_RUN_PAYLOAD_TOO_LARGE
    || !run.error?.includes(REFUSED_TURN_COMMAND_MESSAGE) || !run.nativeIssueId) return false;
  const profile = object(run.runnerProfileJson);
  const inherited = profile.inheritedProcessIdentityRunId;
  if (typeof inherited !== "string" || !inherited || inherited === run.id) return false;
  if (run.sessionIdAfter !== null
    && run.sessionIdAfter !== await inheritedSessionId(db, run.companyId, run.id, run.runnerProfileJson)) return false;
  const checkpoint = object(profile.sessionCheckpoint);
  if (object(checkpoint.identity).runId !== run.id || checkpoint.activeTurnId != null || checkpoint.semanticResult != null
    || checkpoint.terminal != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)
    || (checkpoint.terminalTurns != null && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length > 0))) return false;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  if (result) return false;
  const [turnEvent] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES))).limit(1);
  return !turnEvent && await journalShowsNoTurn(db, run, run.nativeIssueId, inherited, suspended);
}

/**
 * A warm follow-up failed with native_run_payload_too_large because the controller refused its turn as larger
 * than one journaled command can carry. The refusal comes before the command is journaled, and the controller
 * journals every turn command before sending it, so the provider never saw that turn. When every proof of
 * refusedTurnEvidence holds, this records the same before-provider-turn proof a failed setup records. The
 * unchanged-files proof then hands the workspace on at the saved version the files still are, so no restore
 * hold blocks the task. The run keeps its own failure and remedy. Anything missing or contrary records nothing.
 */
export async function recordRefusedTurnBeforeProviderTurn(tx: Pick<Db, "select" | "update">, run: Run): Promise<Run> {
  if (readFailedBeforeProviderTurnRecord(run.runnerProfileJson) !== null || !await refusedTurnEvidence(tx, run, false)) return run;
  const record: FailedBeforeProviderTurnRecord = { schema: FAILED_BEFORE_PROVIDER_TURN_SCHEMA,
    cause: NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, technicalCause: REFUSED_TURN_COMMAND_CAUSE,
    proof: { source: "runner_ledger", noProviderTurn: true, provenAt: new Date().toISOString() } };
  const [updated] = await tx.update(heartbeatRuns).set({
    runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [FAILED_BEFORE_PROVIDER_TURN_KEY]: record })}::jsonb`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "failed")))
    .returning();
  return updated ?? run;
}

/**
 * The refused warm follow-up after its Runner settled: it carries the recorded proof, every proof still holds,
 * and its journal ends the handover with a completed suspend. Like a follow-up a Stop ended before its first
 * turn, it leaves the same provider session on the same suspended Runner, so the next run of the session may
 * read that Runner instead of failing for a missing result. Any missing or contrary evidence, or a failed read,
 * answers false.
 */
export async function refusedTurnFollowerDidNoProviderWork(db: Pick<Db, "select">, input: {
  companyId: string; runId: string;
}): Promise<boolean> {
  try {
    const [run] = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
    return Boolean(run && readFailedBeforeProviderTurnRecord(run.runnerProfileJson)?.technicalCause === REFUSED_TURN_COMMAND_CAUSE
      && await refusedTurnEvidence(db, run, true));
  } catch {
    return false;
  }
}
