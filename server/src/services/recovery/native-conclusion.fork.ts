import { and, desc, eq, isNotNull, isNull, like, or, sql } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { controllerInstanceEffectiveExpirySql } from "../controller-instance-lease.js";
import { currentControllerBootId } from "../controller-process-identity.js";

/** The longest that a finished run's owner keeps its task: a server that lives on but has lost the release must not keep it for good. */
export const NATIVE_CONCLUSION_LIMIT_MS = 2 * 60_000;

/**
 * Ours: until when a finished native run's conclusion (reply, session, what its messages are owed) may still be written, by its executor
 * or by a server that took over only the finishing (finalizer lease, also once released). A task freed sooner had messages answered twice.
 * Null without a finish time, once both are stopped, fenced or lapsed, and NATIVE_CONCLUSION_LIMIT_MS after the run's end at the latest.
 */
export async function nativeConclusionUntil(db: Pick<Db, "select">, input: {
  companyId: string; runId: string;
  /** Whether the caller has already looked at what this process itself executes: then a run it both executed and finishes is not held. */
  ownExecutionsKnown: boolean;
}): Promise<Date | null> {
  const until = sql`least(${controllerInstanceEffectiveExpirySql()}, ${heartbeatRuns.finishedAt} + ${`${NATIVE_CONCLUSION_LIMIT_MS} milliseconds`}::interval)`;
  const [row] = await db.select({ until: sql<number>`(extract(epoch from ${until}) * 1000)::float8` }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .innerJoin(controllerInstances, or(eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId), and( // Not a cleanup's lease.
      like(sql`${nativeRunFinalizations.leaseHolder}->>'token'`, "native-finalizer:%"), eq(controllerInstances.bootId, sql`${nativeRunFinalizations.leaseHolder}->>'bootId'`))))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.runtimeMode, "native"),
      input.ownExecutionsKnown ? sql`(${controllerInstances.bootId}, ${nativeRunFinalizations.controllerBootId}) is distinct from (${currentControllerBootId()}, ${currentControllerBootId()})` : undefined,
      isNotNull(heartbeatRuns.finishedAt), isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt), isNull(controllerInstances.fencedByEpoch),
      sql`${until} > now()`)).orderBy(desc(until)).limit(1);
  return row ? new Date(row.until) : null;
}
