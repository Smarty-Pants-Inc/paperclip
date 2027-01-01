import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { PROCESS_IDENTITY_RECORDED } from "../native-process-start-events.js";
import { nativeRunnerNeverAuthenticated } from "./native-runner-checkpoint.js";
import { cameAfter } from "./native-run-order.fork.js";

/** Fork: a start that goes on with a saved conversation has one opening order, the attachment. This one wrote it down and
 * ended before it had recorded a Runner, for example because its server was killed while it brought files into the sandbox.
 * No Runner ever signed in for it, so neither the conversation nor the task's files were touched. A start that failed by
 * itself, for example at a refused upload, has said so (`beforeFirstTurn`): it has checks of its own, which ask for more
 * and hand its stopped sandbox on (pre-turn-session.ts). A killed one can't say it. */
export async function attachmentNeverLeft(db: Pick<Db, "select">, { companyId, runId }: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, normalizedSessionId: heartbeatRuns.nativeSessionId,
    runnerInstanceId: heartbeatRuns.runnerInstanceId, launched: sql<boolean>`exists (select 1 from ${heartbeatRunEvents} launch
      where launch.company_id = ${companyId} and launch.run_id = ${runId} and launch.event_type = ${PROCESS_IDENTITY_RECORDED})`,
    reported: sql<boolean>`exists (select 1 from ${nativeRunFinalizations} claim where claim.company_id = ${companyId}
      and claim.run_id = ${runId} and claim.failure_detail->'beforeFirstTurn' = 'true'::jsonb)`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runtimeMode, "native")));
  const { issueId, normalizedSessionId, runnerInstanceId } = run ?? {};
  return run?.launched === false && run.reported === false && Boolean(issueId && normalizedSessionId && runnerInstanceId)
    && nativeRunnerNeverAuthenticated(db, { companyId, issueId: issueId!, runId },
      { runId, normalizedSessionId: normalizedSessionId!, runnerInstanceId: runnerInstanceId! }, "attach");
}

/** Fork: a start that never had a Runner of its own can still have put the last Runner's state aside. What came after
 * `goodRunId` in this conversation, the current run left out: no start at all; only starts that were no more than their
 * opening order; or one that can have had a Runner, and then the last Runner's state is no longer where the conversation stands. */
export async function startsSince(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; normalizedSessionId: string; goodRunId: string; currentRunId: string;
}): Promise<"none" | "undelivered" | "other"> {
  const { companyId } = input;
  const later = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId), cameAfter(companyId, input.goodRunId))).limit(35);
  const starts = later.filter(({ id }) => id !== input.goodRunId && id !== input.currentRunId);
  if (!starts.length) return "none";
  if (starts.length > 32) return "other";
  for (const start of starts) if (!await attachmentNeverLeft(db, { companyId, runId: start.id })) return "other";
  return "undelivered";
}
