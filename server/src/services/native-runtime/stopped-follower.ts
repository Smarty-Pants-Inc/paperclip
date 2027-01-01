import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { hasAcknowledgedNativeRunStopReceipt, hasAcknowledgedNativeRunStopRequest, nativeExecutionHasStopped } from "../acknowledged-native-stop.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./provider-event-types.fork.js";
import type { DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { runnerdStateSuspendedBeforeTurn } from "./native-bootstrap-proof.js";
import { claimedOnlyForRetry } from "./same-run-resume-disposition.js";

export { PROVIDER_WORK_EVENT_TYPES };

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

/** The run's rebound checkpoint names this run and holds no turn, result, terminal or pending request. */
function checkpointWithoutTurn(profile: Record<string, unknown>, runId: string): boolean {
  const checkpoint = object(profile.sessionCheckpoint);
  return !(object(checkpoint.identity).runId !== runId || checkpoint.activeTurnId != null || checkpoint.semanticResult != null
    || checkpoint.terminal != null || (Array.isArray(checkpoint.pendingRuntimeRequests) && checkpoint.pendingRuntimeRequests.length > 0)
    || (checkpoint.terminalTurns != null && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length > 0)));
}

/** The run recorded a provider-session or turn event, or a result. */
async function providerWorkOrResult(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  if (event) return true;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  return Boolean(result);
}

/** Written by the executor whose provider start a person's Stop ended; read by `personStartupStopDidNoProviderWork`. */
export async function recordStartEndedByStop(db: Pick<Db, "update">, binding: { companyId: string; runId: string }): Promise<void> {
  // A key of its own: the run's settlement writes `startupCancellation` anew.
  await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"providerStartEndedByStop":true}'::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId)));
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
    if (!checkpointWithoutTurn(profile, run.id) || await providerWorkOrResult(db, run)) return null;
    // A missing journal proves nothing; the loader refuses an incomplete one.
    const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId: run.nativeIssueId, runId: run.id });
    const perTurn = object(object(object(profile.nativeExecutionInput).session).lifecyclePolicy).mode === "per_turn";
    if (!journal || !handedOverThenSuspended(journal, run.id, inherited, perTurn)) return null;
    return { issueId: run.nativeIssueId, inheritedFromRunId: inherited };
  } catch {
    return null;
  }
}

/**
 * A person's Stop that landed while the run was still starting, and the next message is that same person's.
 * The run was cancelled by that person's startup Stop: their startup cancellation, and an acknowledged run-only
 * Stop that reached no Runner (`dispatched: false`). Its first turn was never reserved: the executor sends the
 * first turn only after it commits `firstTurnDispatchCommitted` while no startup cancellation is recorded, and a
 * startup Stop is recorded only before that commit. It has no provider-session or turn event and no result, its
 * checkpoint names it without a turn, and no Runner work command of it is known: its journal holds none, or it
 * has no journal and no executor ever claimed it (the server's own retry may have). A remote Runner's controller writes each command to the journal
 * before it sends it; a local Runner keeps no journal, and the executor starts or attaches a Runner only after its
 * claim. Or the executor itself recorded that this Stop ended the provider's start before there was a session (`providerStartEndedByStop`):
 * then the commands known are the start's own. Any missing or contrary evidence, or a failed read, answers false: today's handling stays.
 */
export async function personStartupStopDidNoProviderWork(db: Pick<Db, "select">, input: {
  companyId: string; runId: string; userId: string; commentId: string; waitingWakeId?: string;
}): Promise<boolean> {
  try {
    const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status,
      nativeIssueId: heartbeatRuns.nativeIssueId, resultJson: heartbeatRuns.resultJson, runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
    if (!run || run.status !== "cancelled" || !run.nativeIssueId || !hasAcknowledgedNativeRunStopRequest(run)) return false;
    const result = object(run.resultJson), startup = result.startupCancellation;
    if (object(result.nativeCancellation).dispatched !== false || !startup || typeof startup !== "object" || Array.isArray(startup)
      || result.firstTurnDispatchCommitted === true) return false;
    if (result.cancelledByActorType !== "user") return false;
    if (result.cancelledByUserId !== input.userId) {
      // A board comment already queued for this opening should get ordinary
      // session matching. A different writer arriving after Stop still starts fresh.
      const at = object(result.personStop).requestedAt;
      if (typeof at !== "string" || !input.waitingWakeId) return false;
      const [waiting] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .innerJoin(issueComments, and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, run.nativeIssueId),
          eq(issueComments.id, input.commentId), sql`${issueComments.createdAt} < ${at}::timestamptz`))
        .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.waitingWakeId),
          eq(agentWakeupRequests.requestedByActorType, "user"),
          sql`${agentWakeupRequests.payload}->>'issueId' = ${run.nativeIssueId}
            and ${agentWakeupRequests.payload}->>'commentId' = ${input.commentId}`));
      if (!waiting) return false;
    }
    const [comment] = await db.select({ authorType: issueComments.authorType, authorUserId: issueComments.authorUserId })
      .from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, run.nativeIssueId),
        eq(issueComments.id, input.commentId), isNull(issueComments.deletedAt))).limit(1);
    if (comment?.authorType !== "user" || comment.authorUserId !== input.userId) return false;
    if (!checkpointWithoutTurn(object(run.runnerProfileJson), run.id) || await providerWorkOrResult(db, run)) return false;
    if (result.providerStartEndedByStop === true) return true;
    // The loader refuses an incomplete journal.
    const journal = await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId: run.nativeIssueId, runId: run.id });
    if (journal) return journal.workCommandIds.length === 0;
    const [coordinator] = await db.select({ attempt: nativeRunFinalizations.attempt, controllerBootId: nativeRunFinalizations.controllerBootId,
      controllerGeneration: nativeRunFinalizations.controllerGeneration, recoveryHistory: nativeRunFinalizations.recoveryHistory })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, run.companyId),
        eq(nativeRunFinalizations.runId, run.id))).limit(1);
    if (coordinator?.attempt === 0 && (coordinator.controllerBootId == null || claimedOnlyForRetry(coordinator))) return true;
    // Fork: the start was claimed, and the Stop came before any Runner of it was heard from. One that was asked for may still come up, so its
    // sandbox has to be on record as stopped. The next start looks into it before it opens anything there. It also waits for the server that ran
    // this one to let go of it, so a run that is still held is no reason against it here, just as it is none above when there is a journal.
    const [start] = await db.select({ agentId: heartbeatRuns.agentId, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
    if (!start?.sessionId) return false;
    const { startStoppedBeforeRunner } = await import("./stopped-start-proof.fork.js");
    const stopped = await startStoppedBeforeRunner(db as Db, { companyId: run.companyId, agentId: start.agentId, issueId: run.nativeIssueId,
      normalizedSessionId: start.sessionId, runId: run.id }, true);
    return stopped !== null && await nativeExecutionHasStopped(db as Db, stopped);
  } catch {
    return false;
  }
}
