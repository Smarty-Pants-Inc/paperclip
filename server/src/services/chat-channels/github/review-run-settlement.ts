import { sql, type SQL } from "drizzle-orm";
import { chatGitHubReviews as review, type Db } from "@paperclipai/db";
import { insertIssueComment } from "../../issue-comment-writes.js";
import { systemNoticePresentation } from "../../recovery/notice-format.js";

const terminalRun = sql`('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')`;
const delivery = sql`case when ${review.deliveryId} ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  then ${review.deliveryId}::uuid end`;

// The durable inbound request has the action's id. A task may have other requests, including later reviews.
// A coalesced rider's receipt names the wake it merged into (payload coalescedIntoWakeupRequestId, as
// inbound/wakeup-notices.ts resolves it); that owner wake carries the run and the outcome for both.
const ownOwnedReceipt = sql`from chat_actions inbound join agent_wakeup_requests receipt
    on receipt.company_id = inbound.company_id and receipt.id = inbound.id
  left join agent_wakeup_requests owner_wake on owner_wake.company_id = receipt.company_id
    and owner_wake.id::text = receipt.payload->>'coalescedIntoWakeupRequestId'
  where inbound.company_id = ${review.companyId} and inbound.endpoint_id = ${review.endpointId}
    and inbound.kind = 'inbound_wakeup' and inbound.delivery_id = ${delivery}
    and inbound.payload->>'issueId' = ${review.issueId}::text`;

/** The latest run in the retry chain from a run that still carries this delivery's input. A retry is a new run
 * (with its own wake) whose retry_of_run_id names the run it replaces. A bounded retry copies the input
 * (retries.ts), but a Task Retry may carry only a newer pending message (task-retry-input.ts), so each edge must
 * still carry the delivery's inbound comment. A review with no inbound comment (a manual run: review) never
 * follows the chain. */
function retryChainTip(start: SQL): SQL {
  return sql`(with recursive chain(id, depth) as (
      select (${start})::uuid, 0
      union all
      select next.id, chain.depth + 1 from heartbeat_runs next join chain on next.retry_of_run_id = chain.id
        where next.company_id = ${review.companyId} and chain.depth < 32
          and exists (select 1 from chat_message_links input where input.company_id = ${review.companyId}
            and input.endpoint_id = ${review.endpointId} and input.delivery_id = ${delivery}
            and input.direction = 'inbound' and input.comment_id is not null
            and (next.context_snapshot->>'wakeCommentId' = input.comment_id::text
              or next.context_snapshot->'wakeCommentIds' ? input.comment_id::text))
    ) select id from chain where id is not null order by depth desc limit 1)`;
}

/** A claim or an observed binding wins (including a manual run: row), then the delivery's receipt (or the wake
 * it coalesced into); either is followed through the retries that carry the same input. Older and coalesced
 * requests may be identifiable only through the inbound comment; the last comment isn't necessarily ours. */
function ownRunId(): SQL {
  return sql`coalesce(${retryChainTip(sql`select ${review.runId}`)},
    ${retryChainTip(sql`select coalesce(receipt.run_id, owner_wake.run_id) ${ownOwnedReceipt}
      and coalesce(receipt.run_id, owner_wake.run_id) is not null limit 1`)},
    (select r.id from chat_message_links link
      join chat_endpoints ep on ep.company_id = link.company_id and ep.id = link.endpoint_id
      join heartbeat_runs r on r.company_id = ep.company_id and r.agent_id = ep.assigned_agent_id
      where link.company_id = ${review.companyId} and link.endpoint_id = ${review.endpointId}
        and link.delivery_id = ${delivery} and link.direction = 'inbound' and link.comment_id is not null
        and (r.context_snapshot->>'wakeCommentId' = link.comment_id::text
          or r.context_snapshot->'wakeCommentIds' ? link.comment_id::text)
      order by r.created_at desc, r.id desc limit 1))`;
}

export function ownRunLive() {
  return sql`exists (select 1 from heartbeat_runs owner where owner.company_id = ${review.companyId}
    and owner.id = ${ownRunId()} and owner.status not in ${terminalRun})`;
}

// A run: key with a copied event but no corresponding claim is not a manual check obligation.
const ownCheck = sql`c.company_id = ${review.companyId} and c.endpoint_id = ${review.endpointId}
  and c.kind = 'github_review_check' and c.payload->'event'->>'deliveryId' = ${review.event}->>'deliveryId'
  and (${delivery} is not null or ${review.deliveryId} = 'run:' || ${review.runId}::text || ':' || ${review.headSha})`;

/** NULL for a missing, retrying or unknown check. Use the terminal write as a durable clock, not the time
 * of the latest inspection. A manual review's event identifies its check just like a webhook review's. */
export function checkEndedAt(): SQL<number | null> {
  return sql<number | null>`(select floor(extract(epoch from max(c.updated_at)) * 1000)::bigint
    from chat_actions c where ${ownCheck}
    having bool_and(c.status in ('processed', 'cancelled') or
      (c.status = 'failed' and c.result->>'retryable' is not distinct from 'false')))`.mapWith(Number);
}

export function unresolvedReview() {
  return sql`(${review.state} in ('queued', 'running') and ${review.assessment} is null)`;
}

/** No run, wake or inbound wake of the review's task is live: a retry or a held wake may still claim it. */
export function quietTask(): SQL {
  return sql`(not exists (select 1 from chat_actions own_wake
      where own_wake.company_id = ${review.companyId} and own_wake.kind = 'inbound_wakeup'
        and own_wake.payload->>'issueId' = ${review.issueId}::text
        and (own_wake.status in ('preparing', 'issued', 'processing') or exists (select 1 from agent_wakeup_requests own_receipt
          where own_receipt.id = own_wake.id and own_receipt.status in ('queued', 'claimed', 'deferred_issue_execution'))))
    and not exists (select 1 from heartbeat_runs live_run
      where live_run.company_id = ${review.companyId}
        and live_run.status in ('queued', 'running', 'scheduled_retry')
        and (live_run.native_issue_id = ${review.issueId} or live_run.issue_id = ${review.issueId}
          or live_run.context_snapshot->>'issueId' = ${review.issueId}::text
          or live_run.context_snapshot->>'taskId' = ${review.issueId}::text))
    and not exists (select 1 from agent_wakeup_requests pending_wake
      where pending_wake.company_id = ${review.companyId}
        and pending_wake.status in ('queued', 'claimed', 'deferred_issue_execution')
        and ${review.issueId}::text in (pending_wake.payload->>'issueId', pending_wake.payload->>'taskId',
          pending_wake.payload->'_paperclipWakeContext'->>'issueId', pending_wake.payload->'_paperclipWakeContext'->>'taskId')))`;
}

function notice(row: { state: string; run_status: string | null; exhausted: boolean }) {
  const restart = "Ask for a new review, or push to the pull request, to start one.";
  // A superseded review was replaced (a push or a newer request): it never asks for another review.
  if (row.state === "superseded") return { title: "Review superseded", body: "This review was superseded before it completed." };
  if (row.exhausted) return { title: "Review check not updated", body: "Paperclip could not update this pull request's review "
    + `check on GitHub after 8 attempts, and the review did not complete. ${restart}` };
  if (row.state === "incomplete") return { title: "Review incomplete", body: `The review run ended without a complete assessment. ${restart}` };
  const reason = !row.run_status ? "did not start" : row.run_status === "failed" ? "failed" : "stopped";
  return { title: "Review did not complete", body: `The review run ${reason}. ${restart}` };
}

/** Recheck after acquiring the task lock. Report a hold from the SAME snapshot as the guarded update:
 * a wake may finish in a separate commit immediately afterwards. Unknown ownership is not a refusal. */
export async function settleEndedGitHubReview(db: Db, id: string): Promise<number | null> {
  return db.transaction(async tx => {
    await tx.execute(sql`select i.id from issues i join ${review} r on r.issue_id = i.id and r.company_id = i.company_id
      where r.id = ${id}::uuid for update of i`);
    const [row] = await tx.execute<{ company_id: string; issue_id: string; state: string | null; run_status: string | null;
      exhausted: boolean; held: boolean; newer: boolean; ended_at: string | null }>(sql`
      with candidate as materialized (
        select id, company_id, issue_id, run_id, endpoint_id, repository_id, pull_number, head_sha, created_at,
          ${ownRunId()} as owner_id, ${checkEndedAt()} as ended_at,
          ${quietTask()} as quiet,
          exists (select 1 ${ownOwnedReceipt} and coalesce(receipt.run_id, owner_wake.run_id) is null
            and coalesce(owner_wake.status, receipt.status) in ('skipped', 'failed', 'cancelled', 'completed')) as ended_without_run,
          exists (select 1 from chat_actions c where ${ownCheck}
            and c.status = 'failed' and c.result->>'code' = 'check_publication_failed') as exhausted
        from ${review} where id = ${id}::uuid and ${unresolvedReview()}
      ), decision as (
        select candidate.*, run.status as run_status, run.error_code as run_error,
          -- A newer review of the same head (a later or steered delivery) supersedes this one, whatever ended it.
          exists (select 1 from ${review} newer where newer.company_id = candidate.company_id
            and newer.endpoint_id = candidate.endpoint_id and newer.repository_id = candidate.repository_id
            and newer.pull_number = candidate.pull_number and newer.head_sha = candidate.head_sha
            and (newer.created_at, newer.id) > (candidate.created_at, candidate.id)) as newer,
          not quiet or (run.id is not null and run.status not in ${terminalRun})
          -- After a legacy shutdown or lost process the ownership watch can close the wake
          -- before restart recovery transfers the task's execution claim or releases it.
          or exists (select 1 from issues task join heartbeat_runs previous
              on previous.company_id = task.company_id and previous.id = task.execution_run_id
            where task.company_id = candidate.company_id and task.id = candidate.issue_id
              and task.status in ('todo', 'in_progress', 'in_review') and task.assignee_agent_id = previous.agent_id
              and previous.runtime_mode = 'legacy' and ((previous.status = 'interrupted' and previous.error_code = 'server_shutdown_interrupted')
                or (previous.status = 'failed' and previous.error_code = 'process_lost'))) as held
        from candidate left join heartbeat_runs run on run.company_id = candidate.company_id and run.id = candidate.owner_id
        where ended_at is not null
      ), settled as (
        update ${review} set state = case
            when d.newer then 'superseded'
            when d.run_status = 'succeeded' then 'incomplete'
            when d.run_status = 'cancelled' and d.run_error = 'github_review_superseded' then 'superseded'
            else 'error' end, updated_at = now()
          from decision d where ${review.id} = d.id and ${unresolvedReview()}
            and ${review.runId} is not distinct from d.run_id and not d.held
            and (d.run_status in ${terminalRun} or (d.owner_id is null and d.ended_without_run))
          returning ${review.id}, ${review.state}
      ) select d.company_id, d.issue_id, d.ended_at, d.held, d.exhausted, d.run_status, d.newer, settled.state
        from decision d left join settled on settled.id = d.id`);
    if (!row?.state) return row?.held ? Number(row.ended_at) : null;
    // The newer review of the same head speaks for the pull request: no notice, and no request for another review.
    if (row.newer) return null;
    const { title, body } = notice({ ...row, state: row.state });
    await insertIssueComment(tx, { companyId: row.company_id, issueId: row.issue_id, authorType: "system", body,
      presentation: systemNoticePresentation({ tone: "warning", title }) });
    return null;
  });
}
