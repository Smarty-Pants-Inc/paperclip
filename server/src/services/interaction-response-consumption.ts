import { sql } from "drizzle-orm";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";

/** The exact resolved response returned to a live assignee run by its tools. */
export const INTERACTION_RESPONSE_READ_EVENT = "interaction.response_read";

// Table-qualified on purpose: Drizzle select-list columns would otherwise
// bind to the subquery's own row. Delivery does not require completing a task:
// a successful live run can consume the answer and leave more work to do.
// A silent/tool-only success is not acknowledgment: require a durable reply
// by that run on this task after the exact response read.
// A person's comment cannot stand in for the run's own reply.
export function consumedInteractionResponseExists(companyId: string, issueId: string, runId?: string, agentId?: string) {
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_run_events response_read
    JOIN heartbeat_runs consuming_run ON consuming_run.id = response_read.run_id
      AND consuming_run.company_id = response_read.company_id AND consuming_run.agent_id = response_read.agent_id
    JOIN issues consumed_task ON consumed_task.id = ${issueId} AND consumed_task.company_id = response_read.company_id
    WHERE response_read.company_id = ${companyId}
      AND response_read.event_type = ${INTERACTION_RESPONSE_READ_EVENT}
      AND response_read.payload->>'issueId' = ${issueId}
      AND response_read.payload->>'interactionId' = issue_thread_interactions.id::text
      AND response_read.payload->>'status' = issue_thread_interactions.status
      AND (response_read.payload->>'resolvedAt')::timestamptz = issue_thread_interactions.resolved_at
      AND response_read.payload->'result' = COALESCE(issue_thread_interactions.result, 'null'::jsonb)
      AND consuming_run.context_snapshot->>'issueId' = ${issueId}
      AND consuming_run.status = 'succeeded' AND consuming_run.started_at IS NOT NULL
      AND consuming_run.agent_id = consumed_task.assignee_agent_id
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
          AND coalesce(response_reply.client_request_id, '') NOT LIKE ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'})
      ${runId ? sql`AND consuming_run.id = ${runId}` : sql``}
      ${agentId ? sql`AND consuming_run.agent_id = ${agentId}` : sql``})`;
}
