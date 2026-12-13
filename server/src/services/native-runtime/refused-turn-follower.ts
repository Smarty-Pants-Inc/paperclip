import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
  readFailedBeforeProviderTurnRecord, REFUSED_TURN_COMMAND_CAUSE, type FailedBeforeProviderTurnRecord } from "./failed-before-provider-turn.js";
import { NATIVE_RUN_PAYLOAD_TOO_LARGE } from "./native-run-payload-too-large.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { handedOverWithoutWork } from "./stopped-follower.js";

type Run = typeof heartbeatRuns.$inferSelect;

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The follower's own journal proves no turn of it reached the Runner; a missing or unreadable one proves nothing. */
async function journalShowsNoTurn(db: Pick<Db, "select">, run: Run, issueId: string, inherited: string): Promise<boolean> {
  const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId, runId: run.id }).catch(() => null);
  if (!journal) return false;
  // A compacted journal may have dropped a turn command it once held.
  let header: Record<string, unknown>;
  try { header = object(object(JSON.parse(journal.records.get("header") ?? "null")).state); } catch { return false; }
  return header.compactedThroughControllerSeq == null && handedOverWithoutWork(journal, run.id, inherited);
}

/**
 * A warm follow-up failed with native_run_payload_too_large because the controller refused its turn as larger
 * than one journaled command can carry. The refusal comes before the command is journaled, and the controller
 * journals every turn command before sending it, so the provider never saw that turn. When the follow-up's own
 * journal holds only the handover of the Runner it inherited and no work command, and its rebound checkpoint
 * and results hold no turn, this records the same before-provider-turn proof a failed setup records. The
 * unchanged-files proof then hands the workspace on at the saved version the files still are, so no restore
 * hold blocks the task and the next message continues the same session. The run keeps its own failure and
 * remedy. Anything missing or contrary records nothing.
 */
export async function recordRefusedTurnBeforeProviderTurn(tx: Pick<Db, "select" | "update">, run: Run): Promise<Run> {
  if (run.status !== "failed" || run.errorCode !== NATIVE_RUN_PAYLOAD_TOO_LARGE || !run.nativeIssueId
    || readFailedBeforeProviderTurnRecord(run.runnerProfileJson) !== null) return run;
  const profile = object(run.runnerProfileJson);
  const inherited = profile.inheritedProcessIdentityRunId;
  if (typeof inherited !== "string" || !inherited || inherited === run.id) return run;
  const checkpoint = object(profile.sessionCheckpoint);
  if (object(checkpoint.identity).runId !== run.id || checkpoint.activeTurnId != null || checkpoint.semanticResult != null
    || checkpoint.terminal != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)
    || (checkpoint.terminalTurns != null && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length > 0))) return run;
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  if (result || !await journalShowsNoTurn(tx, run, run.nativeIssueId, inherited)) return run;
  const record: FailedBeforeProviderTurnRecord = { schema: FAILED_BEFORE_PROVIDER_TURN_SCHEMA,
    cause: NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, technicalCause: REFUSED_TURN_COMMAND_CAUSE,
    proof: { source: "runner_ledger", noProviderTurn: true, provenAt: new Date().toISOString() } };
  const [updated] = await tx.update(heartbeatRuns).set({
    runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [FAILED_BEFORE_PROVIDER_TURN_KEY]: record })}::jsonb`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "failed")))
    .returning();
  return updated ?? run;
}
