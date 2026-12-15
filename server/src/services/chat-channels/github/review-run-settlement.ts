import { and, eq, sql, type SQL } from "drizzle-orm";
import { chatGitHubReviews, type Db } from "@paperclipai/db";
import { insertIssueComment } from "../../issue-comment-writes.js";
import { systemNoticePresentation } from "../../recovery/notice-format.js";

const TERMINAL_RUN = sql.raw(`('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')`);

/** The review's own run: the run bound to the row (its claim, or a manual review's own run), else the run its own
 * delivery's wake receipt names (agent_wakeup_requests.run_id, coalesced runs included). Null while neither exists. */
export function ownRunId(): SQL {
  return sql`coalesce(${chatGitHubReviews.runId}, (
    select own_receipt.run_id from chat_actions own_inbound
    join agent_wakeup_requests own_receipt on own_receipt.id = own_inbound.id and own_receipt.company_id = own_inbound.company_id
    where own_inbound.company_id = ${chatGitHubReviews.companyId} and own_inbound.kind = 'inbound_wakeup'
      and own_inbound.delivery_id::text = ${chatGitHubReviews.deliveryId}
    limit 1))`;
}

/** The review's own run has ended: its run is terminal, or (unbound) its delivery's wake receipt ended without any run
 * (a declined or skipped wake). A row with neither a bound run nor a receipt never matches. */
function ownRunEnded(): SQL {
  return sql`(exists (select 1 from heartbeat_runs ended_run where ended_run.id = ${ownRunId()}
      and ended_run.status in ${TERMINAL_RUN})
    or (${chatGitHubReviews.runId} is null and exists (select 1 from chat_actions own_inbound
      join agent_wakeup_requests own_receipt on own_receipt.id = own_inbound.id and own_receipt.company_id = own_inbound.company_id
      where own_inbound.company_id = ${chatGitHubReviews.companyId} and own_inbound.kind = 'inbound_wakeup'
        and own_inbound.delivery_id::text = ${chatGitHubReviews.deliveryId}
        and own_receipt.run_id is null and own_receipt.status in ('skipped', 'cancelled', 'failed', 'completed'))))`;
}

/** The review's own check action (its delivery's), whatever its state. */
function ownCheck(live: boolean): SQL {
  return sql`exists (select 1 from chat_actions own_check
    where own_check.company_id = ${chatGitHubReviews.companyId}
      and own_check.endpoint_id = ${chatGitHubReviews.endpointId}
      and own_check.kind = 'github_review_check'
      and own_check.payload->'event'->>'deliveryId' = ${chatGitHubReviews.event}->>'deliveryId'
      ${live ? sql`and (own_check.status = 'received' or (own_check.status = 'failed' and own_check.result->>'retryable' = 'true'))` : sql``})`;
}

/**
 * A review row that nothing will write again: unassessed and queued or running, its own check action has ended
 * (exhausted, cancelled or processed) so no GitHub publication will settle it, its own run has ended (or its wake
 * ended with no run), and no run or pending wake of its task is live (a retry or a held wake may still claim it).
 */
export function endedGitHubReviewCondition(): SQL {
  return sql`(${endedGitHubReviewAwaitingTask()} and ${quietTask()})`;
}

/** The same row while live work on its task may still hold it: its check and own run have ended. The projection's
 * periodic sweep looks at such rows again, since a run's end and its wake's settlement are separate commits. */
export function endedGitHubReviewAwaitingTask(): SQL {
  // Webhook, retry and manual rows alike: each is matched by its own id, own check and own run.
  return sql`(${chatGitHubReviews.state} in ('queued', 'running') and ${chatGitHubReviews.assessment} is null
    and ${ownCheck(false)} and not ${ownCheck(true)} and ${ownRunEnded()})`;
}

/** No run, wake or inbound wake of the review's task is live: a retry or a held wake may still claim the row. */
function quietTask(): SQL {
  return sql`(not exists (select 1 from chat_actions own_wake
      where own_wake.company_id = ${chatGitHubReviews.companyId} and own_wake.kind = 'inbound_wakeup'
        and own_wake.payload->>'issueId' = ${chatGitHubReviews.issueId}::text
        and (own_wake.status in ('preparing', 'issued', 'processing') or exists (select 1 from agent_wakeup_requests own_receipt
          where own_receipt.id = own_wake.id and own_receipt.status in ('queued', 'claimed', 'deferred_issue_execution'))))
    and not exists (select 1 from heartbeat_runs live_run
      where live_run.company_id = ${chatGitHubReviews.companyId}
        and live_run.status in ('queued', 'running', 'scheduled_retry')
        and (live_run.native_issue_id = ${chatGitHubReviews.issueId} or live_run.issue_id = ${chatGitHubReviews.issueId}
          or live_run.context_snapshot->>'issueId' = ${chatGitHubReviews.issueId}::text
          or live_run.context_snapshot->>'taskId' = ${chatGitHubReviews.issueId}::text))
    and not exists (select 1 from agent_wakeup_requests pending_wake
      where pending_wake.company_id = ${chatGitHubReviews.companyId}
        and pending_wake.status in ('queued', 'claimed', 'deferred_issue_execution')
        and ${chatGitHubReviews.issueId}::text in (pending_wake.payload->>'issueId', pending_wake.payload->>'taskId',
          pending_wake.payload->'_paperclipWakeContext'->>'issueId', pending_wake.payload->'_paperclipWakeContext'->>'taskId')))`;
}

type Settled = { id: string; companyId: string; issueId: string; state: string; runStatus: string; exhausted: boolean };

function notice(row: Settled) {
  const restart = "Ask for a new review, or push to the pull request, to start one.";
  if (row.exhausted) return { title: "Review check not updated", body: "Paperclip could not update this pull request's review "
    + `check on GitHub after 8 attempts, and the review did not complete. ${restart}` };
  if (row.state === "incomplete") return { title: "Review incomplete", body: "The review run ended without a complete "
    + `assessment, and the review check could not be updated on GitHub. ${restart}` };
  if (row.runStatus === "no_run") return { title: "Review did not start", body: "The review's run never started, and "
    + `the review check could not be updated on GitHub. ${restart}` };
  return { title: "Review did not complete", body: `The review run ${row.runStatus === "failed" ? "failed" : "stopped"}, and `
    + `the review check could not be updated on GitHub. ${restart}` };
}

/**
 * Settles, locally, review rows that match endedGitHubReviewCondition: `incomplete` when the run succeeded without an
 * assessment, `superseded` when the run was cancelled as superseded, `error` otherwise. Each row is updated by its
 * own id with the whole condition re-checked in the same statement, so a late claim, assessment or retry wins. The
 * person is told on the review task. Nothing is written to GitHub and no check is re-armed.
 */
export async function settleEndedGitHubReviews(db: Db, scope: { id?: string; companyId?: string; endpointId?: string;
  deliveryId?: string } = {}): Promise<number> {
  const candidates = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
    scope.id ? eq(chatGitHubReviews.id, scope.id) : undefined,
    scope.companyId ? eq(chatGitHubReviews.companyId, scope.companyId) : undefined,
    scope.endpointId ? eq(chatGitHubReviews.endpointId, scope.endpointId) : undefined,
    scope.deliveryId ? sql`${chatGitHubReviews.event}->>'deliveryId' = ${scope.deliveryId}` : undefined,
    endedGitHubReviewCondition(),
  )).limit(200);
  let settled = 0;
  for (const { id } of candidates) {
    await db.transaction(async tx => {
      // Serialize with wake admission and run promotion on the task, then re-check everything in one statement.
      await tx.execute(sql`select i.id from issues i join ${chatGitHubReviews} r on r.issue_id = i.id
        where r.id = ${id}::uuid for update of i`);
      const rows = await tx.execute<{ id: string; company_id: string; issue_id: string; state: string; run_status: string;
        exhausted: boolean }>(sql`
        with own as (
          select r.id, coalesce(run.status, 'no_run') as run_status, run.error_code as run_error,
            exists (select 1 from chat_actions c where c.company_id = r.company_id and c.endpoint_id = r.endpoint_id
              and c.kind = 'github_review_check' and c.payload->'event'->>'deliveryId' = r.event->>'deliveryId'
              and c.status = 'failed' and c.result->>'code' = 'check_publication_failed') as exhausted
          from ${chatGitHubReviews} r
          left join heartbeat_runs run on run.id = (select ${ownRunId()} from ${chatGitHubReviews} where ${chatGitHubReviews.id} = r.id)
          where r.id = ${id}::uuid
        )
        update ${chatGitHubReviews} set state = case
            when own.run_status = 'succeeded' then 'incomplete'
            when own.run_status = 'cancelled' and own.run_error = 'github_review_superseded' then 'superseded'
            else 'error' end,
          updated_at = now()
        from own
        where ${chatGitHubReviews.id} = own.id and ${endedGitHubReviewCondition()}
        returning ${chatGitHubReviews.id} as id, ${chatGitHubReviews.companyId} as company_id,
          ${chatGitHubReviews.issueId} as issue_id, ${chatGitHubReviews.state} as state, own.run_status, own.exhausted`);
      const row = rows[0];
      if (!row) return;
      settled += 1;
      if (row.state === "superseded") return;
      const { title, body } = notice({ id: row.id, companyId: row.company_id, issueId: row.issue_id, state: row.state,
        runStatus: row.run_status, exhausted: row.exhausted });
      await insertIssueComment(tx, { companyId: row.company_id, issueId: row.issue_id, authorType: "system", body,
        presentation: systemNoticePresentation({ tone: "warning", title }) });
    });
  }
  return settled;
}
