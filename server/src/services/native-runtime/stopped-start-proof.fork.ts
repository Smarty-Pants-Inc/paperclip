import { and, eq, inArray, ne } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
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
  if (!run || run.processPid || run.processGroupId) { zq(`beforeRunner run=${start.runId.slice(0, 8)} found=${!!run} pid=${run?.processPid} group=${run?.processGroupId}`); return null; }
  const [heard] = await db.select({ id: heartbeatRunEvents.id, type: heartbeatRunEvents.eventType, at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, start.companyId),
    eq(heartbeatRunEvents.runId, start.runId), executionStartedEventPredicate(), ne(heartbeatRunEvents.eventType, PROCESS_START_REQUESTED))).limit(1);
  if (heard) { zq(`beforeRunner run=${start.runId.slice(0, 8)} HEARD ${heard.type} ${heard.at?.toISOString?.()}`); return null; }
  const journal = await loadNativeRunnerCheckpoint(db, { companyId: start.companyId, issueId: start.issueId, runId: start.runId });
  if (journal?.workCommandIds.length) zq(`beforeRunner run=${start.runId.slice(0, 8)} JOURNAL ${JSON.stringify(journal.workCommandIds).slice(0, 200)}`);
  return journal?.workCommandIds.length ? null : run;
}

type Start = { companyId: string; agentId: string; issueId: string; normalizedSessionId: string; runId: string };

const zq = (text: string): void => console.log(`ZZ p${process.pid} ${text} ${Date.now()}`);

async function stoppedWithoutWork(db: Db, { companyId, agentId, issueId, normalizedSessionId, runId }: Start, mayBeHeld = false) {
  const [found] = await db.select({ run: heartbeatRuns, phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, runId))).limit(1);
  if (!found || !personStoppedStart(found.run)
    || found.run.runtimeMode !== "native" || found.run.driverKind !== "pi_rpc" || found.run.nativeSessionId !== normalizedSessionId
    || found.phase !== "terminal_failure" || found.resultId || found.leaseOwner && !mayBeHeld) {
    zq(`withoutWork run=${runId.slice(0, 8)} NO found=${!!found} person=${found ? personStoppedStart(found.run) : null} mode=${found?.run.runtimeMode} driver=${found?.run.driverKind} session=${found?.run.nativeSessionId === normalizedSessionId} phase=${found?.phase} result=${found?.resultId} owner=${found?.leaseOwner} mayBeHeld=${mayBeHeld} status=${found?.run.status}`);
    return null;
  }
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  if (event || result) zq(`withoutWork run=${runId.slice(0, 8)} NO event=${!!event} result=${!!result}`);
  return event || result ? null : found.run;
}

type Selection = Omit<Parameters<typeof findNativeSessionResumeRun>[1], "includeProgressBarrier" | "passOver">;

/** Fork: the newest run of the session, and the starts behind which it stands that a person's Stop ended (`startEndedByStop`), newest first. */
export async function runBeforeStoppedStarts(db: Db, selection: Selection, ended = startEndedByStop):
  Promise<{ run: Awaited<ReturnType<typeof findNativeSessionResumeRun>>; stopped: string[] }> {
  const stopped: string[] = [], find = () => findNativeSessionResumeRun(db, { ...selection, includeProgressBarrier: true, passOver: stopped });
  const newest = await find();
  let run = newest;
  while (run?.status === "cancelled" && stopped.length < NATIVE_RESUME_CANDIDATE_WINDOW && await ended(db, { ...selection, runId: run.id })) {
    stopped.push(run.id);
    run = await find();
  }
  // Without an earlier run there is no conversation to go on with. Everything stays as it was.
  return run ? { run, stopped } : { run: newest, stopped: [] };
}

/** Fork: the conversation as this start found it is in the store: the current save is that of the run before it. */
export async function turnBeforeIsSaved(db: Db, { companyId, agentId, issueId, normalizedSessionId, runId }: {
  companyId: string; agentId: string; issueId: string; normalizedSessionId: string; runId: string }): Promise<boolean> {
  const [current] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!current) return false;
  const { run } = await runBeforeStoppedStarts(db, { companyId, agentId, issueId, normalizedSessionId, currentRunId: runId, beforeCreatedAt: current.createdAt });
  if (!run) return false;
  const [save] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, run.id), eq(nativeHarnessBackups.status, "current"))).limit(1);
  return save !== undefined;
}
