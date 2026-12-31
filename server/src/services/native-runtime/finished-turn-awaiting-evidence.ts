import { and, eq, isNotNull, isNull } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";

/** The task still needs evidence, but this turn finished and released its lease.
 * The saving transaction locks the run; a server reading the sandbox needs only the proof. */
export function selectFinishedTurnAwaitingEvidence(db: Pick<Db, "select">,
  binding: { companyId: string; issueId: string; runId: string }, resultId: string) {
  return db.select({ id: heartbeatRuns.id, recoveryState: nativeRunFinalizations.recoveryState }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(nativeRunResults, eq(nativeRunResults.id, nativeRunFinalizations.resultId))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt),
      eq(nativeRunFinalizations.resultId, resultId), eq(nativeRunResults.schemaStatus, "accepted"),
      eq(nativeRunFinalizations.phase, "retryable_failure"), eq(nativeRunFinalizations.failureCode, "completion_evidence_incomplete"),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.leaseExpiresAt)));
}
