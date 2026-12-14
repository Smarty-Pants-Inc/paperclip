import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { hasAcknowledgedNativeRunStopReceipt } from "../acknowledged-native-stop.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROVIDER_PROGRESS_EVENT_TYPES, PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";
import type { DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { runnerdStateSuspendedBeforeTurn } from "./native-bootstrap-proof.js";
import { interruptedPackHandover } from "./pi-pack-interruption.js";

/** Events that mean the provider session opened or worked. Taking over the warm
 * process (`native.process_start_requested`) is not one of them. */
export const PROVIDER_WORK_EVENT_TYPES = ["harness.ready", "session.started", "session.resumed", "session.updated",
  "turn.submitted", ...PROVIDER_TURN_ACCEPTED_EVENT_TYPES, "turn.completed", "turn.failed", "provider.event", "provider.rpc_result",
  "tool.execution.started", "item.started", ...PROVIDER_PROGRESS_EVENT_TYPES];

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The follower's own journal. Warm, taking over the live Runner: a completed run.attach from the inherited
 * run to this one (the decoder has checked its receipt against the completed
 * command), then no work command and a completed suspend. Per-turn, or warm after the warm session had
 * already closed (no hand-over: the follow-up restored the saved session into its own fresh Runner): that
 * Runner, stopped and suspended before any turn (runnerdStateSuspendedBeforeTurn). */
function handedOverThenSuspended(journal: DurablePrpCheckpoint, runId: string, inherited: string, perTurn: boolean): boolean {
  const state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state);
  if (perTurn || state.completedWarmTransition == null) {
    if (object(state.identity).runId !== runId || journal.predecessor !== null) return false;
    const seqs = (prefix: string) => [...journal.records.keys()].filter(part => part.startsWith(prefix))
      .map(part => Number(part.slice(prefix.length))).sort((a, b) => a - b);
    return runnerdStateSuspendedBeforeTurn({ ...state,
      commands: seqs("command:").map(seq => JSON.parse(journal.records.get(`command:${seq}`)!)),
      committedEvents: seqs("event:").map(seq => JSON.parse(journal.records.get(`event:${seq}`)!)) });
  }
  return handedOverWithoutWork(journal, runId, inherited) && journalSuspendCompleted(journal);
}

/** The journal holds a completed runner.suspend: the Runner settled suspended under this run. */
export function journalSuspendCompleted(journal: DurablePrpCheckpoint): boolean {
  return [...journal.records].some(([part, value]) => {
    const command = part.startsWith("command:") ? object(JSON.parse(value)) : {};
    return command.type === "runner.suspend" && command.status === "completed";
  });
}

/** A warm follower's own journal: the completed run.attach that handed the live Runner over from the inherited run
 * to this one (the decoder has checked its receipt against the completed command), then no work command. The
 * controller journals each turn command before it sends it, so no turn of this run reached the Runner. */
export function handedOverWithoutWork(journal: DurablePrpCheckpoint, runId: string, inherited: string): boolean {
  const state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state);
  const handover = object(state.completedWarmTransition), receipt = object(handover.receipt);
  return object(state.identity).runId === runId && object(handover.command).type === "run.attach"
    && object(receipt.oldIdentity).runId === inherited && object(receipt.newIdentity).runId === runId
    && journal.workCommandIds.length === 0;
}

export type StoppedFollower = { issueId: string; inheritedFromRunId: string };

/**
 * A follow-up that a Stop (a person's, or a pause's) ended before any provider
 * work: cancelled by an acknowledged Stop, its process inherited, no
 * provider-session or turn event, no result, its rebound checkpoint without a
 * turn, and its own complete controller journal. A warm follow-up's journal
 * shows the completed handover from the inherited run, then only the Stop's
 * maintenance ending in a completed suspend. A per-turn follow-up's, or a warm
 * follow-up's that found its session already closed and restored it, shows its
 * own fresh Runner, stopped and suspended before any turn. Any missing or
 * contrary evidence, or a failed read, answers null: today's handling stays.
 */
export async function stoppedFollowerDidNoProviderWork(db: Pick<Db, "select">, input: {
  companyId: string; runId: string; includeInterruptedPack?: boolean;
}): Promise<StoppedFollower | null> {
  try {
    const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status,
      nativeIssueId: heartbeatRuns.nativeIssueId, resultJson: heartbeatRuns.resultJson, runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
    if (!run?.nativeIssueId) return null;
    const pack = input.includeInterruptedPack && run.status === "failed";
    if (!pack && (run.status !== "cancelled" || !hasAcknowledgedNativeRunStopReceipt(run))) return null;
    const profile = object(run.runnerProfileJson);
    const inherited = profile.inheritedProcessIdentityRunId;
    if (typeof inherited !== "string" || !inherited || inherited === run.id) return null;
    const checkpoint = object(profile.sessionCheckpoint);
    if (object(checkpoint.identity).runId !== run.id || checkpoint.activeTurnId != null || checkpoint.semanticResult != null
      || checkpoint.terminal != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)
      || (checkpoint.terminalTurns != null && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length > 0))) return null;
    const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
    if (event) return null;
    const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
      eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
    if (result) return null;
    // A missing journal proves nothing; the loader refuses an incomplete one.
    const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId: run.nativeIssueId, runId: run.id });
    const perTurn = object(object(object(profile.nativeExecutionInput).session).lifecyclePolicy).mode === "per_turn";
    if (!journal || !handedOverThenSuspended(journal, run.id, inherited, perTurn)) return null;
    if (pack && !await interruptedPackHandover(db, run, inherited, journal)) return null;
    return { issueId: run.nativeIssueId, inheritedFromRunId: inherited };
  } catch {
    return null;
  }
}
