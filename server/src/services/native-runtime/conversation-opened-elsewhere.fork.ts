import { and, eq, exists, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
import { lastWorkedAt } from "./native-run-order.fork.js";

/**
 * Fork: whether a later run has opened this conversation in another sandbox. From then on the old sandbox has no part in it.
 * That one may still be there, because a provider need not confirm a stop, and its server may still owe the session's close.
 */
export async function conversationOpenedElsewhere(db: Pick<Db, "select">, held: {
  companyId: string; runId: string; normalizedSessionId: string; providerLeaseId: string;
}): Promise<boolean> {
  // A run's session is recorded as a uuid. No run has recorded any other name, and the database would refuse the question.
  if (!isUuidLike(held.normalizedSessionId)) return false;
  const leaseOf = (runId: typeof heartbeatRuns.id | string) => and(eq(environmentLeases.companyId, held.companyId),
    eq(environmentLeases.heartbeatRunId, runId));
  const [later] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, held.companyId), eq(heartbeatRuns.nativeSessionId, held.normalizedSessionId), ne(heartbeatRuns.id, held.runId),
    // Later is the run that worked later: one made earlier can have waited while this one worked.
    sql`${lastWorkedAt()} > coalesce((select ${lastWorkedAt(sql.raw("own"))} from ${heartbeatRuns} own
      where own.company_id = ${held.companyId}::uuid and own.id = ${held.runId}::uuid), '-infinity'::timestamptz)`,
    // A Runner outside a sandbox has no such lease.
    exists(db.select({ id: environmentLeases.id }).from(environmentLeases)
      .where(and(leaseOf(held.runId), eq(environmentLeases.providerLeaseId, held.providerLeaseId)))),
    exists(db.select({ id: environmentLeases.id }).from(environmentLeases)
      .where(and(leaseOf(heartbeatRuns.id), ne(environmentLeases.providerLeaseId, held.providerLeaseId)))),
    exists(db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, held.companyId),
      eq(heartbeatRunEvents.runId, heartbeatRuns.id), inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES])))),
  )).limit(1);
  return later !== undefined;
}
