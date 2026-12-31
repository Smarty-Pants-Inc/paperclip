import { and, eq, gt, inArray, isNull, ne, sql } from "drizzle-orm";
import { controllerInstances, environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { controllerInstanceEffectiveExpirySql } from "../controller-instance-lease.js";
import { currentControllerBootId } from "../controller-process-identity.js";

/** A server that takes longer than this to let a finished run go no longer holds the task's next start up. */
const SETTLING_BOUND = "3 minutes";

/**
 * Fork: a server does not start a task whose last run it is still putting away, and asks its own memory for that. Any other
 * server has to ask the database: the run is finished, its environment lease is still active, and the server that ran it lives.
 */
export async function predecessorSettlingElsewhere(db: Pick<Db, "select">, run: { id: string; companyId: string }, issueId: string) {
  const [predecessor] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(environmentLeases, and(eq(environmentLeases.heartbeatRunId, heartbeatRuns.id), eq(environmentLeases.status, "active")))
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(controllerInstances, eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId))
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"),
      ne(heartbeatRuns.id, run.id), inArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled", "timed_out", "interrupted"]),
      gt(heartbeatRuns.finishedAt, sql`now() - ${SETTLING_BOUND}::interval`),
      ne(controllerInstances.bootId, currentControllerBootId()), isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
      isNull(controllerInstances.fencedByEpoch), sql`${controllerInstanceEffectiveExpirySql()} > now()`)).limit(1);
  return predecessor ?? null;
}
