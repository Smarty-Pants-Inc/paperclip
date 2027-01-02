import { sql, type SQL } from "drizzle-orm";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { confirmedNativePersonStopSql } from "./stopped-accepted-confirmation.js";

/** The exact resolved response returned to a live assignee run by its tools. */
export const INTERACTION_RESPONSE_READ_EVENT = "interaction.response_read";

/** Ours: the digest a read receipt names an answer's stored revision by (its result, as Postgres writes the JSON). */
export function resultRevisionSql(result: SQL) {
  return sql<string>`encode(sha256(convert_to(coalesce(${result}, 'null'::jsonb)::text, 'UTF8')), 'hex')`;
}

/** Why a waiting yes was called off: the person set the task to Done, which can be a slip, or to Cancelled, or began a new conversation. */
export const CLOSED_BY_PERSON = "Task closed by the person";
export const CANCELLED_BY_PERSON = "Task cancelled by the person";
export const NEW_CONVERSATION = "The person began a new conversation";

// Only a person's wake-bearing confirmation delegates work. Tool reviews
// already executed; questions, declines and passive decisions keep their receipts.
export const wakeBearingConfirmation = sql`(issue_thread_interactions.status = 'accepted'
  AND issue_thread_interactions.kind IN ('request_confirmation', 'request_checkbox_confirmation')
  AND issue_thread_interactions.continuation_policy IN ('wake_assignee', 'wake_assignee_on_accept')
  AND issue_thread_interactions.resolved_by_user_id IS NOT NULL
  AND issue_thread_interactions.resolved_by_agent_id IS NULL
  AND issue_thread_interactions.resolved_by_run_id IS NULL
  AND issue_thread_interactions.payload->'toolAction' IS NULL)`;

// Table-qualified on purpose: Drizzle select-list columns would otherwise
// bind to the subquery's own row. Delivery does not require completing a task:
// a successful live run can consume the answer and leave more work to do.
// A silent/tool-only success is not acknowledgment: require a durable reply
// by that run on this task after the exact response read.
// A person's comment cannot stand in for the run's own reply.
export function consumedInteractionResponseExists(companyId: string, issueId: string, runId?: string, agentId?: string) {
  // Keep the assignee join outside the issue lookup. Otherwise PostgreSQL
  // can unpack every context in a busy agent's history to find this task.
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_run_events response_read
    JOIN (
      SELECT id, company_id, agent_id, started_at, finished_at, result_json, runtime_mode, status FROM heartbeat_runs
      WHERE company_id = ${companyId} AND context_snapshot->>'issueId' = ${issueId}
        AND status = 'succeeded' AND started_at IS NOT NULL
        ${runId ? sql`AND id = ${runId}` : sql``}
      OFFSET 0
    ) consuming_run ON consuming_run.id = response_read.run_id
      AND consuming_run.company_id = response_read.company_id AND consuming_run.agent_id = response_read.agent_id
    JOIN issues consumed_task ON consumed_task.id = ${issueId} AND consumed_task.company_id = response_read.company_id
    WHERE response_read.company_id = ${companyId}
      AND response_read.event_type = ${INTERACTION_RESPONSE_READ_EVENT}
      AND response_read.payload->>'issueId' = ${issueId}
      AND response_read.payload->>'interactionId' = issue_thread_interactions.id::text
      AND response_read.payload->>'status' = issue_thread_interactions.status
      AND (response_read.payload->>'resolvedAt')::timestamptz = issue_thread_interactions.resolved_at
      AND (response_read.payload->>'resultSha256' = ${resultRevisionSql(sql`issue_thread_interactions.result`)}
        OR response_read.payload->'result' = COALESCE(issue_thread_interactions.result, 'null'::jsonb))
      AND consuming_run.agent_id = consumed_task.assignee_agent_id
      -- A list includes every resolved card. A reply can settle another turn's confirmation only at Stop. Not when a turn just finishes
      -- the task: nothing shows whether it did that work too. The card's own turn reads first and says so.
      AND (NOT ${wakeBearingConfirmation} OR consuming_run.id = issue_thread_interactions.source_run_id
        OR ${confirmedNativePersonStopSql({ companyId: sql`consuming_run.company_id`, runId: sql`consuming_run.id`,
          status: sql`consuming_run.status`, runtimeMode: sql`consuming_run.runtime_mode`, resultJson: sql`consuming_run.result_json` })})
      AND response_read.created_at >= issue_thread_interactions.resolved_at
      AND response_read.created_at >= consuming_run.started_at
      AND consuming_run.finished_at >= date_trunc('milliseconds', response_read.created_at)
      AND EXISTS (SELECT 1 FROM issue_comments response_reply
        WHERE response_reply.company_id = response_read.company_id AND response_reply.issue_id = ${issueId}
          AND response_reply.created_by_run_id = consuming_run.id AND response_reply.author_agent_id = consuming_run.agent_id
          AND response_reply.author_user_id IS NULL
          AND response_reply.author_type IS DISTINCT FROM 'user'
          AND response_reply.deleted_at IS NULL AND length(btrim(response_reply.body)) > 0
          AND response_reply.created_at >= response_read.created_at
          -- Prose shown beside a card is display only: it is no reply to the answer.
          AND coalesce(response_reply.client_request_id, '') NOT LIKE ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
          -- A saved native final replies only if that final was written after the read.
          -- A final written before the read and saved after it does not answer.
          AND (coalesce(response_reply.client_request_id, '') NOT LIKE 'native-final:%' OR EXISTS (
            SELECT 1 FROM heartbeat_run_events reply_final
            WHERE reply_final.company_id = response_read.company_id AND reply_final.run_id = consuming_run.id
              AND reply_final.event_type = 'item.completed' AND reply_final.seq > response_read.seq
              AND response_reply.client_request_id = 'native-final:' || consuming_run.id::text || ':'
                || coalesce(reply_final.payload #>> '{prpEvent,itemId}', reply_final.payload #>> '{prpEvent,payload,itemId}'))))
      ${agentId ? sql`AND consuming_run.agent_id = ${agentId}` : sql``})`;
}
