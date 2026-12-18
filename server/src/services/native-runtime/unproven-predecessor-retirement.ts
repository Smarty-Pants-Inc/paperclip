import { and, eq } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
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
