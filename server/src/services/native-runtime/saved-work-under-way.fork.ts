import { and, inArray, or, sql } from "drizzle-orm";
import { agentWakeupRequests, issueRecoveryActions } from "@paperclipai/db";
import { canonicalExecutionUuid } from "../execution-identity.js";

// Fork: keep the blocker and the refusal receipt on the same predicate without importing either service here.
export const NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES = [
  "native_workspace_sync_out_unrecoverable",
  "native_workspace_sync_out_retry_exhausted",
] as const;

/** The holds of a save, for a query. Literals, not parameters: some of these lookups are prepared statements that are planned once. */
export const saveHoldSql = sql`${issueRecoveryActions.cause} in (${sql.raw(NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.map(cause => `'${cause}'`).join(", "))})`;

/** Written on a recovery action when another failure of the same task takes its place. */
export const SUPERSEDED_BY_NEW_FAILURE_NOTE = "A new failure with a different identity superseded this recovery action.";

/** The files are saved, and another failure took the place of the save hold. A failed try of the finalizer does that: it records
 * its own hold, which blocks nothing, and tries the same result again later. */
export function supersededAfterSavePredicate() {
  // Literals, not parameters: the blocker lookup is a prepared statement that is planned once.
  return sql`(${issueRecoveryActions.status} = 'cancelled' and ${issueRecoveryActions.resolutionNote} = ${sql.raw(`'${SUPERSEDED_BY_NEW_FAILURE_NOTE}'`)}
    and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete')`;
}

/** A failed commit replaces the completed export hold rather than resolving it. Only the same
 * run's committed result settles this wait. A cancellation by itself grants nothing. */
export function committedSupersededSavePredicate() {
  return and(
    inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES]),
    supersededAfterSavePredicate(),
    sql`exists (select 1 from native_run_finalizations result where result.company_id = ${issueRecoveryActions.companyId}
      and result.issue_id = ${issueRecoveryActions.sourceIssueId}
      and result.run_id = ${canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)}
      and result.phase = 'committed')`,
  );
}

/** The save of a failed run's files, or the run's own saved result after it, is still under way. It ends by itself. */
export function savedWorkUnderWayPredicate() {
  const recovery = sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}'`;
  return and(
    inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES]),
    or(inArray(issueRecoveryActions.status, ["active", "escalated"]), supersededAfterSavePredicate()),
    sql`(${recovery} in ('scheduled', 'running', 'awaiting_evidence') or (${recovery} = 'complete'
      and exists (select 1 from native_run_finalizations finalizer where finalizer.company_id = ${issueRecoveryActions.companyId}
        and finalizer.issue_id = ${issueRecoveryActions.sourceIssueId} and finalizer.run_id = ${canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)}
        and finalizer.result_id is not null and finalizer.phase not in ('committed', 'applied', 'terminal_failure'))))`,
  )!;
}

/** A saved request on a done task waited for the save hold of a run, and that run's own result has been committed since. The result
 * was given without the request, so a done task doesn't mean that the request was answered. The queue's drain knows what to do: it
 * reopens the task for a person's message, or closes a message that a later turn has already read. Admission can do neither.
 * A Retry has a resumer of its own.
 * If somebody changed the task by hand after that, admission's rule stays: the task's version is no longer the one a run's decision left. */
export function waitedForCommittedResultPredicate() {
  // Literals, not parameters: the hint lookup is a prepared statement that is planned once.
  return sql`exists (select 1 from issue_recovery_actions awaited
    join native_run_finalizations result on result.company_id = awaited.company_id and result.issue_id = awaited.source_issue_id
      and result.run_id = ${canonicalExecutionUuid(sql`awaited.evidence->>'runId'`)} and result.phase = 'committed'
    join issues task on task.company_id = awaited.company_id and task.id = awaited.source_issue_id and task.status = 'done'
    join status_decisions decision on decision.company_id = task.company_id and decision.issue_id = task.id
      and decision.id = task.last_status_decision_id and decision.decision_json->>'projectedStatusVersion' = task.status_version::text
    where coalesce(${agentWakeupRequests.reason}, '') <> 'task_retry' and awaited.company_id = ${agentWakeupRequests.companyId}
      and awaited.id = ${canonicalExecutionUuid(sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}'`)}
      and awaited.source_issue_id = ${canonicalExecutionUuid(sql`${agentWakeupRequests.payload}->>'issueId'`)}
      and awaited.cause in (${sql.raw(NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.map(cause => `'${cause}'`).join(", "))}))`;
}
