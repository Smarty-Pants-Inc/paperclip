import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, readPredecessorRetirementFallback, readReplaceBeforeReuseMarker } from "./predecessor-retirement.js";

/**
 * The run failed because its predecessor's Runner on the reused sandbox could not be retired, so that Runner may
 * still be alive there. The run's own record says it, or the lease it ran on is marked replace-before-reuse for it.
 */
export async function failedOnUnprovenPredecessorRetirement(db: Pick<Db, "select">,
  run: { id: string; companyId: string; resultJson: unknown }): Promise<boolean> {
  const result = run.resultJson !== null && typeof run.resultJson === "object" ? run.resultJson as Record<string, unknown> : {};
  if (result.failureCause === NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE || readPredecessorRetirementFallback(result) !== null) return true;
  const leases = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
  return leases.some(lease => readReplaceBeforeReuseMarker(lease.metadata)?.runId === run.id);
}

/**
 * Durable evidence that every predecessor Runner this run could not retire has stopped: each named predecessor run has a
 * recorded Runner stop. A predecessor that is not named, or whose stop is not recorded, is not proven gone.
 */
export async function unprovenPredecessorRunnersStopped(db: Pick<Db, "select">,
  run: { id: string; companyId: string; resultJson: unknown }): Promise<boolean> {
  const result = run.resultJson !== null && typeof run.resultJson === "object" ? run.resultJson as Record<string, unknown> : {};
  const ids = new Set<string>();
  const fallback = readPredecessorRetirementFallback(result);
  if (fallback?.predecessorRunId) ids.add(fallback.predecessorRunId);
  const leases = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id)));
  for (const lease of leases) {
    const marker = readReplaceBeforeReuseMarker(lease.metadata);
    if (marker?.runId === run.id && marker.predecessorRunId) ids.add(marker.predecessorRunId);
  }
  if (ids.size === 0) return false;
  const stopped = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), inArray(nativeRunFinalizations.runId, [...ids]),
    sql`${nativeRunFinalizations.runnerRetirement}->'stoppedAt' is not null`));
  return stopped.length === ids.size;
}
