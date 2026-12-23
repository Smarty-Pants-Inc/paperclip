import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { checkpointEvents } from "./kept-restart-source.fork.js";
import { hasNativeRunnerOriginatedEvidence } from "./native-restart-recovery.js";

/** Fork: a run in a sandbox whose Runner never got an order. Every order is written to the journal before it is sent, so
 * without a journal none was. A journal can also be missing because an older server kept none, or because it was cleared:
 * then the Runner's own events are there, and they decide: every one of them, whatever its kind, and a call of the adapter.
 * That the server asked for the process and wrote down which one it is, is no word of the Runner. */
export async function runnerGotNoOrder(db: Db, input: { companyId: string; runId: string }): Promise<boolean> {
  const { companyId, runId } = input;
  const [run] = await db.select({ journal: sql<boolean>`exists (select 1 from ${nativeRunnerCheckpoints}
      where ${nativeRunnerCheckpoints.companyId} = ${companyId} and ${nativeRunnerCheckpoints.runId} = ${runId})` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runtimeMode, "native"),
      sql`${heartbeatRuns.runnerProfileJson}->>'remoteWorkspace' is not null`));
  return run?.journal === false && !await hasNativeRunnerOriginatedEvidence(db, { companyId, id: runId })
    && (await checkpointEvents(db, companyId, [runId])).length === 0;
}
