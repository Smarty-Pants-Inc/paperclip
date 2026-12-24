import { and, inArray, or, sql } from "drizzle-orm";
import { issueRecoveryActions } from "@paperclipai/db";

// Fork: no imports from other services. The execution blocker and the chat's report delivery both read this, and they import each other.
export const NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES = [
  "native_workspace_sync_out_unrecoverable",
  "native_workspace_sync_out_retry_exhausted",
] as const;

/** Written on a recovery action when another failure of the same task takes its place. */
export const SUPERSEDED_BY_NEW_FAILURE_NOTE = "A new failure with a different identity superseded this recovery action.";

/** The files are saved, and another failure took the place of the save hold. A failed try of the finalizer does that: it records
 * its own hold, which blocks nothing, and tries the same result again later. */
export function supersededAfterSavePredicate() {
  // Literals, not parameters: the blocker lookup is a prepared statement that is planned once.
  return sql`(${issueRecoveryActions.status} = 'cancelled' and ${issueRecoveryActions.resolutionNote} = ${sql.raw(`'${SUPERSEDED_BY_NEW_FAILURE_NOTE}'`)}
    and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete')`;
}

/** The save of a failed run's files, or the run's own saved result after it, is still under way. It ends by itself. */
export function savedWorkUnderWayPredicate() {
  const recovery = sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}'`;
  return and(
    inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES]),
    or(inArray(issueRecoveryActions.status, ["active", "escalated"]), supersededAfterSavePredicate()),
    sql`(${recovery} in ('scheduled', 'running', 'awaiting_evidence') or (${recovery} = 'complete'
      and exists (select 1 from native_run_finalizations finalizer where finalizer.company_id = ${issueRecoveryActions.companyId}
        and finalizer.issue_id = ${issueRecoveryActions.sourceIssueId} and finalizer.run_id::text = ${issueRecoveryActions.evidence}->>'runId'
        and finalizer.result_id is not null and finalizer.phase not in ('committed', 'applied', 'terminal_failure'))))`,
  )!;
}
