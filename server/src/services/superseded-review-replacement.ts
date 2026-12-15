import { sql, type SQL } from "drizzle-orm";

/** On the exact wake that replaces a GitHub review the system stops as superseded: the stopped run's id. Written by
 * the Stop (chat-github-reviews.ts) before the review is stopped. */
export const SUPERSEDED_REVIEW_REPLACEMENT_KEY = "replacesSupersededReviewRunId";

/**
 * Whether a stopped run is a GitHub review the system stopped as superseded (`stopSupersededGitHubReviewRun`) whose
 * replacement still exists: the exact wake the Stop bound to it (SUPERSEDED_REVIEW_REPLACEMENT_KEY), still saved, or a
 * queued, running or scheduled-retry run started from it. Any other later input does not count, and a replacement
 * consumed, skipped or cancelled since the Stop does not either: the stopped run's holds then keep holding.
 *
 * `stopped` names the stopped run's columns in the calling query; `issueId` is the task's id.
 */
export function supersededReviewReplacedSql(stopped: { id: SQL; companyId: SQL; agentId: SQL; status: SQL; errorCode: SQL;
  createdAt: SQL }, issueId: SQL): SQL {
  return sql`(${stopped.status} = 'cancelled' and ${stopped.errorCode} = 'github_review_superseded'
    and exists (select 1 from agent_wakeup_requests replacement
      where replacement.company_id = ${stopped.companyId} and replacement.agent_id = ${stopped.agentId}
        and replacement.payload->>${SUPERSEDED_REVIEW_REPLACEMENT_KEY} = (${stopped.id})::text
        and replacement.payload->>'issueId' = (${issueId})::text
        and (replacement.status = 'deferred_issue_execution' or exists (select 1 from heartbeat_runs replacement_run
          where replacement_run.company_id = replacement.company_id and replacement_run.id = replacement.run_id
            and replacement_run.status in ('queued', 'running', 'scheduled_retry')))))`;
}
