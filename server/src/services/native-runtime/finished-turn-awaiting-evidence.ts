import { and, eq, isNotNull, isNull, lt, or, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";

/** The task still needs evidence, but this turn finished and released its lease.
 * A leftover deadline with no holder can bind a read once it has passed. It cannot
 * authorize a write: publication still needs both lease fields cleared. */
export function selectFinishedTurnAwaitingEvidence(db: Pick<Db, "select">,
  binding: { companyId: string; issueId: string; runId: string }, resultId: string, purpose: "publish" | "read_sandbox") {
  return db.select({ id: heartbeatRuns.id, recoveryState: nativeRunFinalizations.recoveryState }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(nativeRunResults, eq(nativeRunResults.id, nativeRunFinalizations.resultId))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt),
      eq(nativeRunFinalizations.resultId, resultId), eq(nativeRunResults.schemaStatus, "accepted"),
      eq(nativeRunFinalizations.phase, "retryable_failure"), eq(nativeRunFinalizations.failureCode, "completion_evidence_incomplete"),
      isNull(nativeRunFinalizations.leaseOwner), or(isNull(nativeRunFinalizations.leaseExpiresAt),
        purpose === "read_sandbox" ? lt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`) : undefined)));
}
