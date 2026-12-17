import { sql, type SQL } from "drizzle-orm";

export const NO_SUMMARY_PLACEHOLDER = "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).";

/**
 * Whether ONE reply the run saved answers a steered message that the provider acknowledged (the model had read it when it wrote the reply). One rule for the run's end and for the
 * chat's settlement. Every part is SQL over the run's own rows; the caller names the run, the company, the chat, the agent, the message (as text) and the time of its acknowledgement.
 *
 * A reply covers the message when it is a reply the run SAVED AFTER the acknowledgement, is not blank or the no-summary placeholder, is not a progress note (a comment written through the
 * report_progress receipt is a status line, never the answer), and is bound to the run's own events:
 *  - the run's presentation decision reused it as the answer (`existing_issue_comment`), or
 *  - the message entered the turn (an `item.started` user message named `<turn>:input:<message>`), and a FINAL assistant message completed AFTER that entry, and that final is the source of the
 *    reply (the decision names this comment and that source event; where no decision is written yet, a final after the entry stands as the source). A final written before the message
 *    entered the turn, or a final that was suppressed and left no reply, covers nothing.
 *  - where the run's events show no entry of the message at all, nothing covers it: a lost message is never acceptable, a second answer is a stated limit.
 *  - the server's own summary of a run (a failure or stop notice) is never an answer.
 */
export function steeredReplyCoversSql(input: { companyId: SQL; issueId: SQL; runId: SQL; agentId: SQL; commentId: SQL; ackAt: SQL }): SQL {
  const { companyId, issueId, runId, agentId, commentId, ackAt } = input;
  return sql`exists (select 1 from issue_comments rc join heartbeat_runs rr on rr.id = ${runId} and rr.company_id = ${companyId}
    where rc.company_id = ${companyId} and rc.issue_id = ${issueId} and rc.created_by_run_id = rr.id and rc.author_agent_id = ${agentId}
      and rc.deleted_at is null and btrim(rc.body) <> '' and rc.body <> ${NO_SUMMARY_PLACEHOLDER}
      and rc.created_at > ${ackAt}
      -- the server's own summary of a run (a failure notice, a stop notice) is not the model's answer
      and not coalesce(rr.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary' and rr.result_json#>>'{presentationDecision,commentId}' = rc.id::text, false)
      and not coalesce(rr.status <> 'succeeded' and btrim(rc.body) ~ '^The .+ run (failed|stopped) before it completed[.]$', false)
      and not exists (select 1 from jsonb_each(case when jsonb_typeof(rr.result_json->'semanticToolReceipts') = 'object'
          then rr.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
        where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = rc.id::text)
      and (
        (rr.result_json#>>'{presentationDecision,chosenSource}' = 'existing_issue_comment' and rr.result_json#>>'{presentationDecision,commentId}' = rc.id::text)
        or exists (select 1 from heartbeat_run_events fe where fe.company_id = ${companyId} and fe.run_id = rr.id and fe.event_type = 'item.completed'
          and fe.payload->'prpEvent'->'payload'->>'kind' = 'agentMessage' and fe.payload->'prpEvent'->'payload'->>'channel' = 'final'
          and fe.seq > (select min(en.seq) from heartbeat_run_events en where en.company_id = ${companyId} and en.run_id = rr.id and en.event_type = 'item.started'
            and en.payload->'prpEvent'->'payload'->>'kind' = 'userMessage' and en.payload->'prpEvent'->>'itemId' like '%:input:' || ${commentId})
          and (rr.result_json#>>'{presentationDecision,commentId}' is null
            or (rr.result_json#>>'{presentationDecision,commentId}' = rc.id::text and rr.result_json#>>'{presentationDecision,sourceEventId}' = fe.source_event_id)))
      ))`;
}
