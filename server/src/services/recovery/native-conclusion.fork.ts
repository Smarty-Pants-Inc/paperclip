import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { controllerInstanceEffectiveExpirySql } from "../controller-instance-lease.js";
import { currentControllerBootId } from "../controller-process-identity.js";

/** The longest that a finished run's owner keeps its task: a server that lives on but has lost the release must not keep it for good. */
export const NATIVE_CONCLUSION_LIMIT_MS = 2 * 60_000;

/**
 * Ours: until when the server that ran a finished native run may still write its conclusion (the reply, the saved session, what its
 * messages are owed). It then gives the task free itself. A server that freed the task before that gave the person's messages back as
 * unanswered, and they were answered twice. Null once that server has stopped, was fenced or let its lease lapse, and
 * NATIVE_CONCLUSION_LIMIT_MS after the run's end at the latest.
 */
export async function nativeConclusionUntil(db: Pick<Db, "select">, input: {
  companyId: string; runId: string;
  /** Whether the caller has already looked at what this process itself executes: if so, no run of this process is still being concluded. */
  ownExecutionsKnown: boolean;
}): Promise<Date | null> {
  const until = sql`least(${controllerInstanceEffectiveExpirySql()}, ${heartbeatRuns.finishedAt} + ${`${NATIVE_CONCLUSION_LIMIT_MS} milliseconds`}::interval)`;
  const [row] = await db.select({ until: sql<number>`(extract(epoch from ${until}) * 1000)::float8` }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .innerJoin(controllerInstances, eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.runtimeMode, "native"),
      input.ownExecutionsKnown ? sql`${nativeRunFinalizations.controllerBootId} <> ${currentControllerBootId()}` : undefined,
      isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt), isNull(controllerInstances.fencedByEpoch),
      sql`${until} > now()`));
  return row ? new Date(row.until) : null;
}
