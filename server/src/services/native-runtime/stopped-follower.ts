import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunResults, type Db } from "@paperclipai/db";
import { hasAcknowledgedNativeRunStopReceipt } from "../acknowledged-native-stop.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROVIDER_PROGRESS_EVENT_TYPES, PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";
import type { DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";

/** Events that mean the provider session opened or worked. Taking over the warm
 * process (`native.process_start_requested`) is not one of them. */
export const PROVIDER_WORK_EVENT_TYPES = ["harness.ready", "session.started", "session.resumed", "session.updated",
  "turn.submitted", ...PROVIDER_TURN_ACCEPTED_EVENT_TYPES, "turn.completed", "turn.failed", "provider.event", "provider.rpc_result",
  "tool.execution.started", "item.started", ...PROVIDER_PROGRESS_EVENT_TYPES];

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The follower's own journal: a completed run.attach from the inherited run to
 * this one (the decoder has checked its receipt against the completed command),
 * then no work command and a completed suspend. */
function handedOverThenSuspended(journal: DurablePrpCheckpoint, runId: string, inherited: string): boolean {
  const state = object(object(JSON.parse(journal.records.get("header") ?? "null")).state);
  const handover = object(state.completedWarmTransition), receipt = object(handover.receipt);
  if (object(state.identity).runId !== runId || object(handover.command).type !== "run.attach"
    || object(receipt.oldIdentity).runId !== inherited || object(receipt.newIdentity).runId !== runId
    || journal.workCommandIds.length > 0) return false;
  return [...journal.records].some(([part, value]) => {
    const command = part.startsWith("command:") ? object(JSON.parse(value)) : {};
    return command.type === "runner.suspend" && command.status === "completed";
  });
}

export type StoppedFollower = { issueId: string; inheritedFromRunId: string };

/**
 * A warm follow-up that a person stopped after it took over the previous run's
 * Runner and before any provider work: cancelled by an acknowledged Stop, its
 * process inherited, no provider-session or turn event, no result, its rebound
 * checkpoint without a turn, and its own complete controller journal showing the
 * completed handover from the inherited run, then only the Stop's maintenance
 * ending in a completed suspend. Any missing or contrary
 * evidence, or a failed read, answers null: today's handling stays.
 */
export async function stoppedFollowerDidNoProviderWork(db: Pick<Db, "select">, input: {
  companyId: string; runId: string;
}): Promise<StoppedFollower | null> {
  try {
    const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status,
      nativeIssueId: heartbeatRuns.nativeIssueId, resultJson: heartbeatRuns.resultJson, runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
    if (!run || run.status !== "cancelled" || !run.nativeIssueId || !hasAcknowledgedNativeRunStopReceipt(run)) return null;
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
    if (!journal || !handedOverThenSuspended(journal, run.id, inherited)) return null;
    return { issueId: run.nativeIssueId, inheritedFromRunId: inherited };
  } catch {
    return null;
  }
}
