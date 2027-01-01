// Fork: whether a run has done nothing at all so far, when its start is refused for a damaged file of the server.
import { and, eq, inArray, isNull, notExists, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { REFUSED_ARTIFACT_KEY } from "../runner-artifact-wait.fork.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./provider-event-types.fork.js";

/** No turn was handed over, no Runner of this run was ever written down, and nothing came from the model. Anything else may have reached the
 * conversation, and is left to the recovery of an interrupted turn. */
export async function nativeRunNeverBegan(db: Pick<Db, "select">, run: { companyId: string; runId: string }): Promise<boolean> {
  const own = (table: typeof nativeRunnerCheckpoints | typeof nativeRunResults | typeof toolInvocations) =>
    notExists(db.select({ runId: table.runId }).from(table).where(and(eq(table.companyId, run.companyId), eq(table.runId, run.runId))));
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId), isNull(heartbeatRuns.sessionIdAfter),
    sql`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted', 'null'::jsonb) = 'null'::jsonb`,
    sql`coalesce(${heartbeatRuns.resultJson}#>>'{executionRecovery,providerWorkStarted}', 'false') <> 'true'`,
    notExists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
      eq(heartbeatRunEvents.runId, run.runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES)))),
    own(nativeRunnerCheckpoints), own(nativeRunResults), own(toolInvocations))).limit(1);
  return !!row;
}

/** Whether this run ended so, and still has done nothing. The mark alone is not enough: a late event of the run would speak against it. */
export async function startWasRefused(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  const [start] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
    isNull(nativeRunFinalizations.resultId), sql`${nativeRunFinalizations.failureDetail} ? ${REFUSED_ARTIFACT_KEY}`)).limit(1);
  return !!start && nativeRunNeverBegan(db, { companyId: run.companyId, runId: run.id });
}
