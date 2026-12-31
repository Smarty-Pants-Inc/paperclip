import { and, eq, inArray, isNotNull, sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED, RUNNER_LAUNCH_SENT } from "../native-process-start-events.js";
import { nativeRunnerNeverAuthenticated } from "./native-runner-checkpoint.js";

/** Fork: the receipt that a Runner may run from now on. A launch whose receipt can't be written isn't sent. Like the identity
 * that follows it, it is written under the run's row lock (`runUpdate`), and it changes nothing else on the run. */
export async function recordRunnerLaunch(db: Db, { companyId, agentId, runId }: { companyId: string; agentId: string; runId: string }): Promise<void> {
  await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: RUNNER_LAUNCH_SENT, stream: "system", level: "info",
    message: "Runner launch sent to the sandbox.", payload: { sentAt: new Date().toISOString() }, runUpdate: {} });
}

/** Fork: a start that goes on with a saved conversation has one opening order, the attachment. This one wrote it down and
 * ended for good before it launched a Runner: its server was killed while it brought files into the sandbox, or the provider
 * gave no answer as it was asked for the Runner's address, and the run's further tries found no Runner to take over.
 * So neither the conversation nor the task's files were touched. Every server that asked for this start must have been one
 * that writes a receipt before it launches; without that word, a Runner may have run and only its identity wasn't recorded.
 * A start that failed by itself at its first try, for example at a refused upload, has said so (`beforeFirstTurn`): it has
 * checks of its own, which ask for more and hand its stopped sandbox on (pre-turn-session.ts). */
export async function attachmentNeverLeft(db: Pick<Db, "select">, { companyId, runId }: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, normalizedSessionId: heartbeatRuns.nativeSessionId,
    runnerInstanceId: heartbeatRuns.runnerInstanceId, mayHaveLaunched: sql<boolean>`exists (select 1 from ${heartbeatRunEvents} launch
      where launch.company_id = ${companyId} and launch.run_id = ${runId} and (launch.event_type in (${PROCESS_IDENTITY_RECORDED}, ${RUNNER_LAUNCH_SENT})
        or launch.event_type = ${PROCESS_START_REQUESTED} and launch.payload->'launchReceipt' is distinct from 'true'::jsonb))`,
  }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runtimeMode, "native"),
      // Over for good: between two tries of a run nobody holds it, and the next one may still launch.
      inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted", "cancelled"]), isNotNull(heartbeatRuns.finishedAt),
      eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`${nativeRunFinalizations.leaseOwner} is null and ${nativeRunFinalizations.resultId} is null
        and coalesce(${nativeRunFinalizations.failureDetail}->'beforeFirstTurn', 'false'::jsonb) <> 'true'::jsonb`));
  const { issueId, normalizedSessionId, runnerInstanceId } = run ?? {};
  return run?.mayHaveLaunched === false && Boolean(issueId && normalizedSessionId && runnerInstanceId)
    && nativeRunnerNeverAuthenticated(db, { companyId, issueId: issueId!, runId },
      { runId, normalizedSessionId: normalizedSessionId!, runnerInstanceId: runnerInstanceId! }, "attach");
}

/** When a run was last claimed. One that ended without a claim counts from its end. */
const claimedAt = (run: SQL) => sql`coalesce((select claim.created_at from ${nativeRunFinalizations} claim
  where claim.company_id = ${run}.company_id and claim.run_id = ${run}.id), ${run}.finished_at)`;

/** Fork: a start that never launched a Runner can still have put the last Runner's state aside. What came after `goodRunId` in
 * this conversation, the current run left out: no start at all; only starts that were no more than their opening order; or one
 * that can have had a Runner, and then the last Runner's state is no longer where the conversation stands. Only a run that has
 * ended and was claimed before `goodRunId` is left out; a run whose place isn't certain counts, and must prove the same. */
export async function startsSince(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; normalizedSessionId: string; goodRunId: string; currentRunId: string;
}): Promise<"none" | "undelivered" | "other"> {
  const { companyId, goodRunId } = input;
  const later = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
    sql`(${heartbeatRuns.finishedAt} is not null and ${claimedAt(sql`${heartbeatRuns}`)} < (select ${claimedAt(sql.raw("good"))} from ${heartbeatRuns} good
      where good.company_id = ${companyId}::uuid and good.id = ${goodRunId}::uuid)) is not true`)).limit(35);
  const starts = later.filter(({ id }) => id !== goodRunId && id !== input.currentRunId);
  if (!starts.length) return "none";
  if (starts.length > 32) return "other";
  for (const start of starts) if (!await attachmentNeverLeft(db, { companyId, runId: start.id })) return "other";
  return "undelivered";
}
