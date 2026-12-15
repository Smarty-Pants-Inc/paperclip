import { sql, type SQL } from "drizzle-orm";

/**
 * Whether a stopped run is a GitHub review the system stopped as superseded (`stopSupersededGitHubReviewRun`) whose
 * replacement still exists: a saved wake, or a queued, running or scheduled-retry run, of the same agent for the same
 * task, requested after the stopped run. A replacement that was consumed, skipped or cancelled since the Stop does not
 * count, so the stopped run's work falls back to its ordinary recovery.
 *
 * `stopped` names the stopped run's columns in the calling query; `issueId` is the task's id.
 */
export function supersededReviewReplacedSql(stopped: { id: SQL; companyId: SQL; agentId: SQL; status: SQL; errorCode: SQL;
  createdAt: SQL }, issueId: SQL): SQL {
  return sql`(${stopped.status} = 'cancelled' and ${stopped.errorCode} = 'github_review_superseded'
    and (exists (select 1 from agent_wakeup_requests replacement
        where replacement.company_id = ${stopped.companyId} and replacement.agent_id = ${stopped.agentId}
          and replacement.status = 'deferred_issue_execution' and replacement.payload->>'issueId' = (${issueId})::text
          and replacement.requested_at > ${stopped.createdAt})
      or exists (select 1 from heartbeat_runs replacement_run
        where replacement_run.company_id = ${stopped.companyId} and replacement_run.agent_id = ${stopped.agentId}
          and replacement_run.id <> ${stopped.id} and replacement_run.status in ('queued', 'running', 'scheduled_retry')
          and (replacement_run.native_issue_id = (${issueId})::uuid
            or replacement_run.context_snapshot->>'issueId' = (${issueId})::text)
          and replacement_run.created_at > ${stopped.createdAt})))`;
}
