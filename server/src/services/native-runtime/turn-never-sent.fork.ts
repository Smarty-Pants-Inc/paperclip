import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { PROVIDER_TURN_EVENT_TYPES } from "./failed-before-provider-turn.js";
import { runnerdStateHasNoTurnCommand } from "./native-bootstrap-proof.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROVIDER_PROGRESS_EVENT_TYPES, PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";

const TURN_EVENT_TYPES = [...new Set<string>([...PROVIDER_TURN_EVENT_TYPES, ...PROVIDER_TURN_ACCEPTED_EVENT_TYPES,
  ...PROVIDER_PROGRESS_EVENT_TYPES, "turn.submitted"])];

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * Proof that an ended native run sent no turn to its Runner, so its sandbox holds nothing of it. The controller writes each
 * command to the run's journal before it sends it: a complete journal without a turn command is the proof. The reservation of
 * the first turn, a turn event or a result speaks against it. A failure code, or a missing or incomplete journal, proves nothing.
 */
export async function nativeRunSentNoTurn(db: Pick<Db, "select">, companyId: string, runId: string): Promise<boolean> {
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, finishedAt: heartbeatRuns.finishedAt, runtimeMode: heartbeatRuns.runtimeMode,
    reserved: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!run?.finishedAt || !run.issueId || run.runtimeMode !== "native" || run.reserved) return false;
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, TURN_EVENT_TYPES))).limit(1);
  if (event) return false;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  if (result) return false;
  try {
    const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId: run.issueId, runId });
    if (!journal || journal.predecessor !== null) return false;
    const state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state);
    // The saved journal keeps the acknowledged position apart from its header.
    const { ackedSourceSeq } = object(JSON.parse(journal.records.get("cursor") ?? "null"));
    const entries = (prefix: string) => [...journal.records].filter(([part]) => part.startsWith(prefix))
      .sort(([a], [b]) => Number(a.slice(prefix.length)) - Number(b.slice(prefix.length))).map(([, value]) => JSON.parse(value) as unknown);
    return object(state.identity).runId === runId
      && runnerdStateHasNoTurnCommand({ ...state, ackedSourceSeq, commands: entries("command:"), committedEvents: entries("event:") });
  } catch { return false; }
}
