import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { personStoppedStart } from "./stopped-start.fork.js";

/**
 * Fork: a person's Stop ended the start of this run before there was a session, and it is on record that its Runner put its state in
 * order: no turn, no event of work, no result, and nobody works on the run any more. The conversation is as the run before left it.
 * What the Runner left in the sandbox is for the caller to check.
 */
export async function startEndedByStop(db: Db, { companyId, agentId, issueId, normalizedSessionId, runId }: {
  companyId: string; agentId: string; issueId: string; normalizedSessionId: string; runId: string }): Promise<typeof heartbeatRuns.$inferSelect | null> {
  const [found] = await db.select({ run: heartbeatRuns, phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, runId))).limit(1);
  if (!found || !personStoppedStart(found.run) || found.run.resultJson?.providerStartEndedByStop !== true
    || found.run.runtimeMode !== "native" || found.run.driverKind !== "pi_rpc" || found.run.nativeSessionId !== normalizedSessionId
    || found.phase !== "terminal_failure" || found.resultId || found.leaseOwner) return null;
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  return event || result ? null : found.run;
}

type Selection = Omit<Parameters<typeof findNativeSessionResumeRun>[1], "includeProgressBarrier" | "passOver">;

/** Fork: the newest run of the session, and the starts behind which it stands that a person's Stop ended (`startEndedByStop`), newest first. */
export async function runBeforeStoppedStarts(db: Db, selection: Selection):
  Promise<{ run: Awaited<ReturnType<typeof findNativeSessionResumeRun>>; stopped: string[] }> {
  const stopped: string[] = [], find = () => findNativeSessionResumeRun(db, { ...selection, includeProgressBarrier: true, passOver: stopped });
  const newest = await find();
  let run = newest;
  while (run?.status === "cancelled" && stopped.length < NATIVE_RESUME_CANDIDATE_WINDOW && await startEndedByStop(db, { ...selection, runId: run.id })) {
    stopped.push(run.id);
    run = await find();
  }
  // Without an earlier run there is no conversation to go on with. Everything stays as it was.
  return run ? { run, stopped } : { run: newest, stopped: [] };
}
