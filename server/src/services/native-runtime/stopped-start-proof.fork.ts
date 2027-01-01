import { and, eq, gt, inArray, ne, notExists } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { readLastSavedTurnPin, runsPassedOver } from "./last-saved-turn-pin.fork.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { personStoppedStart } from "./stopped-start.fork.js";

/**
 * Fork: a person's Stop ended the start of this run before there was a session, and it is on record that its Runner put its state in
 * order: no turn, no event of work, no result, and nobody works on the run any more. The conversation is as the run before left it.
 * What the Runner left in the sandbox is for the caller to check.
 */
export async function startEndedByStop(db: Db, start: Start): Promise<typeof heartbeatRuns.$inferSelect | null> {
  const run = await stoppedWithoutWork(db, start);
  return run?.resultJson?.providerStartEndedByStop === true ? run : null;
}

/** Fork: the same Stop came even earlier: at most a Runner was asked for. None is on record as running or heard from, and none was sent a
 * command: each stands in the journal before it is sent. A Runner writes its state before all else, so an empty place in the sandbox says it too.
 * `mayBeHeld` is for a caller that opens nothing itself: the server that ran the start may not have let go of it yet. */
export async function startStoppedBeforeRunner(db: Db, start: Start, mayBeHeld = false): Promise<typeof heartbeatRuns.$inferSelect | null> {
  const run = await stoppedWithoutWork(db, start, mayBeHeld);
  if (!run) return null;
  // The number of the process before it, given to this start when it was admitted, stays on it for a while after its end. One of its own is
  // recorded together with an event, asked for below.
  const inherited = typeof run.runnerProfileJson?.inheritedProcessIdentityRunId === "string";
  if ((run.processPid || run.processGroupId) && !inherited) return null;
  const [heard] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, start.companyId),
    eq(heartbeatRunEvents.runId, start.runId), executionStartedEventPredicate(), ne(heartbeatRunEvents.eventType, PROCESS_START_REQUESTED))).limit(1);
  if (heard) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId: start.companyId, issueId: start.issueId, runId: start.runId });
  return journal?.workCommandIds.length ? null : run;
}

/** Fork: one of the two. For a reader that asks only what the conversation is, not what lies in the sandbox. */
export async function stoppedStartDidNothing(db: Db, start: Start): Promise<boolean> {
  return (await startEndedByStop(db, start) ?? await startStoppedBeforeRunner(db, start)) !== null;
}

type Start = { companyId: string; agentId: string; issueId: string; normalizedSessionId: string; runId: string };

async function stoppedWithoutWork(db: Db, { companyId, agentId, issueId, normalizedSessionId, runId }: Start, mayBeHeld = false) {
  const [found] = await db.select({ run: heartbeatRuns, phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, runId))).limit(1);
  if (!found || !personStoppedStart(found.run)
    || found.run.runtimeMode !== "native" || found.run.driverKind !== "pi_rpc" || found.run.nativeSessionId !== normalizedSessionId
    || found.phase !== "terminal_failure" || found.resultId || found.leaseOwner && !mayBeHeld) return null;
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  return event || result ? null : found.run;
}

type Selection = Omit<Parameters<typeof findNativeSessionResumeRun>[1], "includeProgressBarrier" | "passOver">;

/** Fork: the newest run of the session, and the starts behind which it stands that a person's Stop ended (`startEndedByStop`), newest first. */
export async function runBeforeStoppedStarts(db: Db, selection: Selection, ended = startEndedByStop):
  Promise<{ run: Awaited<ReturnType<typeof findNativeSessionResumeRun>>; stopped: string[] }> {
  const stopped: string[] = [], passOver: string[] = [], find = () => findNativeSessionResumeRun(db, { ...selection, includeProgressBarrier: true, passOver });
  const newest = await find();
  let run = newest;
  while (run?.status === "cancelled" && stopped.length < NATIVE_RESUME_CANDIDATE_WINDOW && await ended(db, { ...selection, runId: run.id })) {
    stopped.push(run.id);
    // A start that went back to the last saved turn (last-saved-turn.fork.ts) stands behind that one, not behind the turns it does without.
    const pin = await readLastSavedTurnPin(db, { companyId: selection.companyId, runId: run.id });
    passOver.push(run.id, ...(pin ? runsPassedOver(pin) : []));
    run = await find();
  }
  // Without an earlier run there is no conversation to go on with. Everything stays as it was.
  return run ? { run, stopped } : { run: newest, stopped: [] };
}

/** Fork: the run before this start can have saved the conversation before its own turn or while it was still in progress.
 * Keep its current save only if no turn began or ended after that save. */
export async function turnBeforeIsSaved(db: Db, { companyId, agentId, issueId, normalizedSessionId, runId }: {
  companyId: string; agentId: string; issueId: string; normalizedSessionId: string; runId: string }): Promise<boolean> {
  const [current] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!current) return false;
  const { run } = await runBeforeStoppedStarts(db, { companyId, agentId, issueId, normalizedSessionId, currentRunId: runId, beforeCreatedAt: current.createdAt });
  if (!run) return false;
  const [save] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, run.id), eq(nativeHarnessBackups.status, "current"),
    notExists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, run.id), gt(heartbeatRunEvents.createdAt, nativeHarnessBackups.createdAt),
      inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.started", "turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"]),
    ))))).limit(1);
  return save !== undefined;
}
