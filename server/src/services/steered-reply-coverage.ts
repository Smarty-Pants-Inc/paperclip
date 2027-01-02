import { sql, type SQL } from "drizzle-orm";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";

/** Notes that a run saves itself. "Workspace ready" answers nobody. "Prepared <file> for this response" can be the whole answer: see fileTurnCompletedSql. */
export const isWorkspaceReadyNoteSql = (presentation: unknown) => sql`coalesce(${presentation}->>'kind' = 'system_notice' and ${presentation}->>'title' like 'Workspace ready · %', false)`;
export const isFileNoteSql = (metadata: unknown) => sql`coalesce(${metadata} ? 'attachmentPreparation', false)`;

/**
 * A prepared file is the whole answer only once the provider turn that prepared it has completed. The run's first turn event after the note tells: a turn
 * that broke off, or was lost so that another one began, left its answer open. With `before`, the completion must come before that time.
 */
export const fileTurnCompletedSql = (input: { companyId: unknown; runId: unknown; preparedAt: unknown; before?: unknown }) => sql`coalesce((
  select turn_event.event_type = 'turn.completed'${input.before ? sql` and turn_event.created_at <= ${input.before}` : sql``} from heartbeat_run_events turn_event
  where turn_event.company_id = ${input.companyId} and turn_event.run_id = ${input.runId} and turn_event.created_at >= ${input.preparedAt}
    and turn_event.event_type in ('turn.submitted', 'turn.accepted', 'turn.started', 'turn.completed', 'turn.failed', 'turn.cancelled', 'turn.interrupted')
  order by turn_event.seq limit 1), false)`;

/** A run that goes on after its server was lost has a second turn. */
export const resumedRunSql = (run: { companyId: unknown; runId: unknown }) => sql`(select count(distinct started.payload#>>'{prpEvent,turnId}') from heartbeat_run_events started
  where started.company_id = ${run.companyId} and started.run_id = ${run.runId} and started.event_type = 'turn.started') > 1`;

export const NO_SUMMARY_PLACEHOLDER = "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).";

/**
 * Whether ONE reply the run saved answers a steered message that the provider acknowledged (the model had read it when it wrote the reply). One rule for the run's end and for the
 * chat's settlement. Every part is SQL over the run's own rows; the caller names the run, the company, the chat, the agent, the message (as text) and the time of its acknowledgement.
 *
 * A reply covers the message when it is a reply the run SAVED AFTER the acknowledgement, is not blank or the no-summary placeholder, is not a progress note (a comment written through the
 * report_progress receipt is a status line, never the answer), and is bound to the run's own events:
 *  - the message entered the turn (an `item.started` user message named `<turn>:input:<message>`), and the reply is attributed to that entry: the run's presentation decision names this
 *    comment and the exact source event of a FINAL assistant message of the SAME turn written after the entry, and that final's `answers` list names this message.
 *    A missing, malformed or empty list answers no steered message. An agent-saved comment the decision reused (`existing_issue_comment`) covers nothing: no final names the message. A final written before the entry, a final of another turn, a suppressed final that left no reply, and a pure Stop marker ('Stopped.') cover nothing.
 *    A reply with no recorded attribution (no decision yet) covers nothing.
 *  - where the run's events show no entry of the message at all, nothing covers it: a lost message is never acceptable, a second answer is a stated limit.
 *  - the server's own summary of a run (a failure or stop notice) is never an answer.
 */
export function steeredReplyCoversSql(input: { companyId: SQL; issueId: SQL; runId: SQL; agentId: SQL; commentId: SQL; ackAt: SQL;
  /** The input being checked, when checking the opening as well as the steer. */
  answerId?: SQL;
}): SQL {
  const { companyId, issueId, runId, agentId, commentId, ackAt } = input;
  // Pi lists the steers in its single final, not the opening. Only the messages that opened
  // this very turn can share that reply. Continuous receipts are checked separately.
  const combined = input.answerId ? sql`or (
    rr.status = 'succeeded' and ${input.answerId} <> ${commentId}
    and rr.result_json->'queuedSteeringAcknowledgements'->(${commentId})->>'combinedOpeningId' = rr.context_snapshot->>'wakeCommentId'
    and (rr.context_snapshot->>'wakeCommentId' = ${input.answerId}
      or coalesce(rr.context_snapshot->'wakeCommentIds', '[]'::jsonb) ? ${input.answerId}
      or coalesce(rr.context_snapshot#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb) ? ${input.answerId})
    and en.payload#>>'{prpEvent,turnId}' = (select first_turn.payload#>>'{prpEvent,turnId}' from heartbeat_run_events first_turn
      where first_turn.company_id = rr.company_id and first_turn.run_id = rr.id and first_turn.event_type = 'turn.started'
      order by first_turn.seq limit 1)
    and coalesce(rr.context_snapshot->'carriedQuestionCommentIds', '[]'::jsonb) <@ (jsonb_build_array(rr.context_snapshot->>'wakeCommentId')
      || coalesce(rr.context_snapshot->'wakeCommentIds', '[]'::jsonb) || coalesce(rr.context_snapshot#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb))
    and fe.payload->'prpEvent'->'payload'->'answers' ? ${commentId}
    and en.payload#>>'{prpEvent,turnId}' = rr.result_json->'queuedSteeringAcknowledgements'->(${commentId})->>'turnId'
    and en.payload#>>'{prpEvent,itemId}' = (en.payload#>>'{prpEvent,turnId}') || ':input:' || ${commentId}
    and exists (select 1 from heartbeat_run_events opening
      where opening.company_id = rr.company_id and opening.run_id = rr.id and opening.seq < en.seq
        and opening.event_type = 'item.started' and opening.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
        and opening.payload#>>'{prpEvent,turnId}' = en.payload#>>'{prpEvent,turnId}'
        and opening.payload#>>'{prpEvent,itemId}' = (en.payload#>>'{prpEvent,turnId}') || ':input:opening')
    and not exists (select 1 from heartbeat_run_events other
      where other.company_id = rr.company_id and other.run_id = rr.id and other.seq <> fe.seq
        and other.event_type = 'item.completed' and other.payload#>>'{prpEvent,payload,kind}' = 'agentMessage'
        and other.payload#>>'{prpEvent,payload,channel}' = 'final')
  )` : sql``;
  return sql`exists (select 1 from issue_comments rc join heartbeat_runs rr on rr.id = ${runId} and rr.company_id = ${companyId}
    where rc.company_id = ${companyId} and rc.issue_id = ${issueId} and rc.created_by_run_id = rr.id and rc.author_agent_id = ${agentId}
      and rc.deleted_at is null and btrim(rc.body) <> '' and rc.body <> ${NO_SUMMARY_PLACEHOLDER}
      and rc.created_at > ${ackAt}
      and coalesce(rc.client_request_id, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
      -- the server's own summary of a run (a failure notice, a stop notice) is not the model's answer
      and not coalesce(rr.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary' and rr.result_json#>>'{presentationDecision,commentId}' = rc.id::text, false)
      and not coalesce(rr.status <> 'succeeded' and btrim(rc.body) ~ '^The .+ run (failed|stopped) before it completed[.]$', false)
      and not exists (select 1 from jsonb_each(case when jsonb_typeof(rr.result_json->'semanticToolReceipts') = 'object'
          then rr.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
        where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = rc.id::text)
      -- a person's Stop writes a pure 'Stopped.' final as its marker: never an answer
      and btrim(rc.body) <> 'Stopped.'
      -- and a final a person's Stop cut short (partial prose, then the marker) is not an answer either
      and not (btrim(rc.body) ~ 'Stopped[.]$' and rr.result_json ? 'personStop')
      and exists (
        select 1 from heartbeat_run_events en
        where en.company_id = ${companyId} and en.run_id = rr.id and en.event_type = 'item.started'
          and en.payload->'prpEvent'->'payload'->>'kind' = 'userMessage' and en.payload->'prpEvent'->>'itemId' like '%:input:' || ${commentId}
          -- the reply is attributed to THIS message by its final: a final of the SAME turn that the message entered, written after it entered, which is the exact source of this reply. An agent-saved
          -- comment the decision reused (existing_issue_comment) has no final to name the message, so it covers nothing; the driver's own answer list on the final (payload.answers) must name the message.
          and exists (select 1 from heartbeat_run_events fe
            where fe.company_id = ${companyId} and fe.run_id = rr.id and fe.event_type = 'item.completed' and fe.seq > en.seq
              and fe.payload->'prpEvent'->>'turnId' = en.payload->'prpEvent'->>'turnId'
              and fe.payload->'prpEvent'->'payload'->>'kind' = 'agentMessage' and fe.payload->'prpEvent'->'payload'->>'channel' = 'final'
              and coalesce(fe.payload->'prpEvent'->>'itemId', '') not like '%:stopped'
              and rr.result_json#>>'{presentationDecision,chosenSource}' = 'final_agent_message'
              and rr.result_json#>>'{presentationDecision,commentId}' = rc.id::text
              and rr.result_json#>>'{presentationDecision,sourceEventId}' = fe.source_event_id
              and jsonb_typeof(fe.payload->'prpEvent'->'payload'->'answers') = 'array'
              and (fe.payload->'prpEvent'->'payload'->'answers' ? ${input.answerId ?? commentId} ${combined}))
      ))`;
}
