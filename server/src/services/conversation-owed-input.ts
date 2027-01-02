import { beganWithMoreSql } from "./pending-steered-wake-release.js";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { textAsUuid } from "../database-id-filter.js";
import { nativeTurnWorkSql } from "./pre-dispatch-execution-evidence.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { authoredReportReplySql, firstTurnJoinAnsweredSql, reportRunNamesSql } from "./queued-comment-delivery.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";

/** A resource-recovery receipt is not a delivery receipt. Only committed work
 * can promise another turn. Correlated with the current issue/assignee; no
 * historical completed wake, coalesced action or future recovery check owns it.
 * Qualify outer columns explicitly: Drizzle unqualifies selected SQL columns. */
function committedDeliveryOwner() {
  return sql<boolean>`(
    exists (select 1 from agent_wakeup_requests w
      where w.company_id = issues.company_id and w.agent_id = issues.assignee_agent_id
        and w.payload->>'issueId' = issues.id::text
        and w.status in ('queued', 'deferred_issue_execution')
        -- A start left from before the chat began anew owes nothing to this conversation.
        and (issues.conversation_agent_id is null or w.payload#>>'{_paperclipWakeContext,conversationSessionGeneration}' is null
          or w.payload#>>'{_paperclipWakeContext,conversationSessionGeneration}' = issues.conversation_session_generation::text)
        and coalesce(w.payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb
        -- The report wake itself owns no person input. Any joined message keeps its own wake.
        and not (w.requested_by_actor_type = 'system' and coalesce(w.payload ? 'chatCompletionDeliveryIds', false)))
    or exists (select 1 from heartbeat_runs r
      where r.company_id = issues.company_id and r.agent_id = issues.assignee_agent_id
        and coalesce(r.native_issue_id::text, r.issue_id::text, r.context_snapshot->>'issueId') = issues.id::text
        and r.status in ('queued', 'running', 'scheduled_retry')
        and (issues.conversation_agent_id is null or r.context_snapshot->>'conversationSessionGeneration' is null
          or r.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text))
    or exists (select 1 from issue_recovery_actions a join heartbeat_runs source
      on source.company_id = a.company_id and source.id::text = a.evidence->>'runId'
      where a.company_id = issues.company_id and a.source_issue_id = issues.id
        and a.return_owner_agent_id = issues.assignee_agent_id and a.status = 'resolved'
        and a.evidence->>'continuationDelivery' = 'pending'
        and a.evidence#>>'{executionReconciliation,runId}' = source.id::text
        and source.agent_id = issues.assignee_agent_id
        and coalesce(source.native_issue_id::text, source.issue_id::text, source.context_snapshot->>'issueId') = issues.id::text
        and (issues.conversation_agent_id is null
          or source.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text))
  )`;
}

export async function hasCommittedIssueDeliveryOwner(db: Pick<Db, "select">, companyId: string, issueId: string) {
  const [row] = await db.select({ owned: committedDeliveryOwner() }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  return row?.owned === true;
}

/** Whether answer_run's own receipts name the comment `id` as input it received: its wake or carried messages, a
 * first-turn claim, an acknowledged steer or input continued from its session. With null, whether they name any
 * input. A reply answers a person's input only from a run that received it: an earlier turn still answering its own
 * question does not answer a message queued behind it. A run that records no input answers only a message it could
 * have read: one saved before a person asked for that run (personRequestedAfter). */
function runReceived(id: ReturnType<typeof sql> | null) {
  const names = (value: ReturnType<typeof sql>) => id
    ? sql`(case when jsonb_typeof(${value}) = 'array' then ${value} ? ${id} else false end)`
    : sql`(case when jsonb_typeof(${value}) = 'array' then jsonb_array_length(${value}) > 0 else false end)`;
  const context = sql`answer_run.context_snapshot`, result = sql`answer_run.result_json`;
  const steered = id
    ? sql`(coalesce(${result}#>'{queuedSteeringAcknowledgements}'->(${id})->>'status' = 'acknowledged', false)
        /* A message the run's end released back to its wake was not answered by this run: it is still owed. */
        and not coalesce(${result}->'steeredWakeReleases' ? (${id}), false))`
    : sql`coalesce(jsonb_typeof(${result}->'queuedSteeringAcknowledgements') = 'object'
        and ${result}->'queuedSteeringAcknowledgements' <> '{}'::jsonb, false)`;
  return sql`(${id ? sql`coalesce(${context}->>'wakeCommentId' = ${id}, false)` : sql`${context}->>'wakeCommentId' is not null`}
    or ${names(sql`${context}->'wakeCommentIds'`)} or ${names(sql`${context}->'carriedQuestionCommentIds'`)}
    or (coalesce(${context}#>>'{firstTurnQueuedInput,runId}' = answer_run.id::text, false)
      and ${names(sql`${context}#>'{firstTurnQueuedInput,commentIds}'`)})
    or ${steered}
    or (coalesce(${result}#>>'{continuedSessionInput,runId}' = answer_run.id::text
      and ${result}#>>'{continuedSessionInput,sessionId}' = answer_run.native_session_id::text, false)
      and ${names(sql`${result}#>'{continuedSessionInput,commentIds}'`)}))`;
}

/** answer_run was started by a person's own wake (not a system or automatic one, such as a completion report) that
 * was requested once the person's input was saved. */
function personRequestedAfter() {
  return sql`exists (select 1 from agent_wakeup_requests asked
    where asked.company_id = answer_run.company_id and asked.id = answer_run.wakeup_request_id
      and asked.requested_by_actor_type = 'user' and asked.created_at >= person.created_at)`;
}

/** Read saved person input, not attempted delivery. New-session boundaries,
 * published answers and explicitly returned Stop inputs retire the obligation.
 * Ordinary person comments have a null generation; generated session context
 * has a generation and must not be mistaken for new input. Select the newest
 * eligible person comment and only its explicitly linked opening before checking
 * receipts: settling the steer must not revive unrelated older comments. With `answeredBy`, only that run's replies count.
 * `joinedAtDailyCap`: only a reply of this agent's own run that received the message answers it. */
export async function conversationOwedInputs(db: Pick<Db, "select">, companyId: string, issueIds: string[], through?: Date,
  only?: string | { commentId: string; retryUserId: string }, answeredBy?: string, joinedAtDailyCap = false) {
  // A waiting Retry names an exact input, including on an ordinary task that
  // just closed. A later card answer was requested by a person too, but that
  // alone doesn't mean the answering run ever saw this question.
  const retry = typeof only === "object" ? only : null;
  if (!issueIds.length) return new Map<string, { commentId: string; createdAt: Date; deliveryOwner: boolean }>();
  // Every message that opened the run, not only the last of them: one that joined later can be all that its reply answers.
  const openedTurn = sql`(answer_run.context_snapshot->>'wakeCommentId' = person.id::text
    or coalesce(jsonb_typeof(answer_run.context_snapshot->'wakeCommentIds') = 'array' and answer_run.context_snapshot->'wakeCommentIds' ? person.id::text, false))`;
  const openedRun = sql`(${openedTurn}
    or coalesce(jsonb_typeof(answer_run.context_snapshot->'carriedQuestionCommentIds') = 'array'
      and answer_run.context_snapshot->'carriedQuestionCommentIds' ? person.id::text, false))`;
  const rows = await db.select({ issueId: issues.id, deliveryOwner: committedDeliveryOwner(),
    input: sql<{ id: string; createdAt: string; awaitingFirstWake: boolean } | null>`(select jsonb_build_object(
      'id', person.id, 'createdAt', person.created_at,
      'awaitingFirstWake', person.client_request_id is not null and not exists (select 1 from agent_wakeup_requests w
        where w.company_id = person.company_id and w.idempotency_key = 'conversation-comment:' || person.id::text))
      from (with eligible as not materialized (select person.* from issue_comments person
      where person.company_id = issues.company_id and person.issue_id = issues.id
        and person.author_user_id = ${retry ? sql`${retry.retryUserId}` : sql`issues.conversation_user_id`} and person.author_agent_id is null
        ${retry ? sql`and person.created_by_run_id is null and person.derived_author_agent_id is null` : sql``}
        and coalesce(person.author_type, 'user') = 'user' and person.origin = 'comment'
        and person.deleted_at is null and person.conversation_session_generation is null
        and btrim(person.body) <> '/new' ${only ? sql`and person.id::text = ${retry?.commentId ?? only}` : sql``}
        ${through ? sql`and person.created_at <= ${through.toISOString()}::timestamptz` : sql``}
        and (issues.conversation_boundary_comment_id is null or (person.created_at, person.id) >
          (select boundary.created_at, boundary.id from issue_comments boundary
            where boundary.company_id = issues.company_id and boundary.id = issues.conversation_boundary_comment_id))
      ), newest as (select * from eligible order by created_at desc, id desc limit 1)
      select * from newest
      ${only ? sql`` : sql`union all
      select opening.* from newest
      join heartbeat_runs joined on joined.company_id = newest.company_id and joined.agent_id = issues.conversation_agent_id
        and coalesce(joined.native_issue_id::text, joined.issue_id::text, joined.context_snapshot->>'issueId') = newest.issue_id::text
        and joined.result_json->'queuedSteeringAcknowledgements'->(newest.id::text)->>'status' = 'acknowledged'
        and (joined.context_snapshot->>'conversationSessionGeneration' is null
          or joined.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text)
      join eligible opening on opening.id::text = joined.context_snapshot->>'wakeCommentId' and opening.id <> newest.id`}) person
      where not exists (select 1 from issue_comments reply left join heartbeat_runs answer_run
          on answer_run.company_id = reply.company_id and answer_run.id = coalesce(reply.created_by_run_id, reply.derived_created_by_run_id)
          where reply.company_id = person.company_id and reply.issue_id = person.issue_id
            and reply.author_type = 'agent' and reply.deleted_at is null and btrim(reply.body) <> ''
            ${answeredBy ? sql`and answer_run.id = ${answeredBy}::uuid` : sql``}
            ${joinedAtDailyCap ? sql`and answer_run.agent_id = issues.conversation_agent_id and reply.author_agent_id = answer_run.agent_id` : sql``}
            and reply.body <> 'Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).'
            and reply.created_at > person.created_at
            ${retry ? sql`and answer_run.agent_id = issues.assignee_agent_id and reply.author_agent_id = answer_run.agent_id` : sql``}
            and coalesce(reply.client_request_id, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
            -- A report can also post progress and prepare files. Only the comment acknowledged
            -- by its completion delivery can answer the person who joined the opening.
            -- A message that joined the report's turn needs no such receipt: the checks below ask whether the reply names it.
            and (answer_run.context_snapshot->>'wakeReason' is distinct from 'chat_task_completed'
              or answer_run.result_json->'queuedSteeringAcknowledgements'->(person.id::text)->>'status' = 'acknowledged'
              or ${reportRunNamesSql({ id: sql`answer_run.id`, companyId: sql`answer_run.company_id`, agentId: sql`answer_run.agent_id`,
                status: sql`answer_run.status`, resultJson: sql`answer_run.result_json`, issueId: sql`person.issue_id` }, sql`person.id`)}
              or exists (
              select 1 from chat_completion_deliveries answered
              where answered.company_id = person.company_id and answered.target_run_id = answer_run.id
                and answered.status = 'delivered' and answered.response_comment_id = reply.id
                and ${authoredReportReplySql({ id: sql`answer_run.id`, companyId: sql`answer_run.company_id`,
                  agentId: sql`answer_run.agent_id`, status: sql`answer_run.status`, resultJson: sql`answer_run.result_json` },
                  { id: sql`reply.id`, body: sql`reply.body` })}))
            and (answer_run.id is null or answer_run.context_snapshot->>'conversationSessionGeneration' is null
              or answer_run.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text)
            and coalesce(answer_run.native_issue_id::text, answer_run.issue_id::text, answer_run.context_snapshot->>'issueId',
              answer_run.context_snapshot->>'taskId') = reply.issue_id::text
            and (case
              -- The run's later presentation or receipts can be for the steer alone. Keep the opening's
              -- own reply from before the first ACK, unless that reply has its own exact attribution.
              when ${openedRun}
                and answer_run.agent_id = issues.conversation_agent_id and reply.author_agent_id = answer_run.agent_id
                -- What an answer carried into the run is credited only with the reply it presents, not with a note it posted on the way.
                and ((${openedTurn}
                    and reply.created_at < (select min(coalesce((ack.value->>'acknowledgedAt')::timestamptz, '-infinity'::timestamptz))
                  from jsonb_each(case when jsonb_typeof(answer_run.result_json->'queuedSteeringAcknowledgements') = 'object'
                    then answer_run.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) ack
                  where ack.value->>'status' = 'acknowledged'))
                  -- A presented final is saved when the run ends, after any ACK. By the run's own events, the final
                  -- it presents was written before any steered message entered the turn: the opening's own reply.
                  or (answer_run.result_json#>>'{presentationDecision,chosenSource}' = 'final_agent_message'
                    and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
                    and exists (select 1 from heartbeat_run_events final_event
                      where final_event.company_id = answer_run.company_id and final_event.run_id = answer_run.id
                        and final_event.source_event_id = answer_run.result_json#>>'{presentationDecision,sourceEventId}'
                        and final_event.event_type = 'item.completed'
                        and final_event.payload#>>'{prpEvent,payload,kind}' = 'agentMessage'
                        and final_event.payload#>>'{prpEvent,payload,channel}' = 'final'
                        and not exists (select 1 from heartbeat_run_events entered
                          cross join lateral jsonb_each(case when jsonb_typeof(answer_run.result_json->'queuedSteeringAcknowledgements') = 'object'
                            then answer_run.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) steered
                          where entered.company_id = answer_run.company_id and entered.run_id = answer_run.id
                            and entered.seq < final_event.seq and entered.event_type = 'item.started'
                            and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
                            and steered.value->>'status' = 'acknowledged'
                            and entered.payload#>>'{prpEvent,itemId}' like '%:input:' || steered.key)))
                  -- Without a final, a turn that ended well presents its result's summary. If nothing that joined ever
                  -- went into the turn, that, too, is the opening's own reply.
                  or (answer_run.status = 'succeeded'
                    and answer_run.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary'
                    and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
                    and not exists (select 1 from heartbeat_run_events entered
                      cross join lateral jsonb_each(case when jsonb_typeof(answer_run.result_json->'queuedSteeringAcknowledgements') = 'object'
                        then answer_run.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) steered
                      where entered.company_id = answer_run.company_id and entered.run_id = answer_run.id and entered.event_type = 'item.started'
                        and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage' and steered.value->>'status' = 'acknowledged'
                        and entered.payload#>>'{prpEvent,itemId}' like '%:input:' || steered.key)))
                and not exists (select 1 from jsonb_each(case when jsonb_typeof(answer_run.result_json->'continuousReplies') = 'object'
                    then answer_run.result_json->'continuousReplies' else '{}'::jsonb end) receipt
                  where receipt.value->>'commentId' = reply.id::text) then true
              when jsonb_typeof(answer_run.result_json->'continuousReplies') = 'object'
                and answer_run.result_json->'continuousReplies' <> '{}'::jsonb then
              exists (select 1 from jsonb_each(answer_run.result_json->'continuousReplies') receipt
                where receipt.value->>'commentId' = reply.id::text and receipt.value->'questionCommentIds' ? person.id::text)
              else ((not coalesce(answer_run.result_json ? 'presentationDecision', false)
                or answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text)
                -- A reply after a steer cannot be credited to every message that run received. A message that opened the
                -- run keeps an earlier reply's credit, or one joint answer's, whatever another steer still owes.
                and coalesce((select bool_or(${steeredReplyCoversSql({ companyId: sql`answer_run.company_id`, issueId: sql`person.issue_id`,
                    runId: sql`answer_run.id`, agentId: sql`issues.conversation_agent_id`, commentId: sql`ack.key`,
                    answerId: sql`person.id::text`, ackAt: sql`(ack.value->>'acknowledgedAt')::timestamptz` })})
                  from jsonb_each(case when jsonb_typeof(answer_run.result_json->'queuedSteeringAcknowledgements') = 'object'
                    then answer_run.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) ack
                  where ack.value->>'status' = 'acknowledged' and (ack.key = person.id::text
                    or (${openedRun} and coalesce(reply.created_at > (ack.value->>'acknowledgedAt')::timestamptz, true)))), true)
                and (answer_run.id is null or ${runReceived(sql`person.id::text`)}
                  ${joinedAtDailyCap ? sql`` : retry ? sql`or (answer_run.context_snapshot->>'interactionId' is not null
                    and answer_run.context_snapshot->>'sourceCommentId' = person.id::text)`
                    : sql`or (not ${runReceived(null)} and ${personRequestedAfter()})`})) end)
            ${only ? sql`and not coalesce(answer_run.status = 'failed'
              and answer_run.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary'
              and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
              and btrim(reply.body) ~ '^The .+ run (failed|stopped) before it completed[.]$', false)` : sql``}
            and not exists (select 1 from jsonb_each(case when jsonb_typeof(answer_run.result_json->'semanticToolReceipts') = 'object'
              then answer_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
              where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = reply.id::text))
        and not exists (select 1 from heartbeat_runs stopped
          where stopped.company_id = person.company_id and stopped.agent_id = issues.assignee_agent_id
            and coalesce(stopped.native_issue_id::text, stopped.issue_id::text, stopped.context_snapshot->>'issueId') = person.issue_id::text
            and coalesce(stopped.context_snapshot->>'conversationSessionGeneration', issues.conversation_session_generation::text) = issues.conversation_session_generation::text
            and coalesce(stopped.result_json#>'{personStop,returned}', '[]'::jsonb) ? person.id::text)
      order by person.created_at desc, person.id desc limit 1)` }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, issueIds),
    retry ? sql`(${issues.conversationAgentId} is null or ${issues.conversationUserId} = ${retry.retryUserId})
      and ${issues.status} <> 'cancelled'` : sql`${issues.conversationAgentId} is not null and ${issues.status} not in ('done', 'cancelled')`,
  ));
  return new Map(rows.flatMap(row => row.input ? [[row.issueId, { commentId: row.input.id,
    createdAt: new Date(row.input.createdAt), deliveryOwner: row.deliveryOwner || row.input.awaitingFirstWake }]] : []));
}

/** No person closed this card: the agent took it back or put a newer one in its place, or the system closed it. */
const closedByNoPerson = (card: ReturnType<typeof sql>) => sql`(${card}.status <> 'pending' and ${card}.dismissed_at is null and ${card}.resolved_by_user_id is null)`;

/** What a person did in the card's chat since then: wrote, changed or sent on what waits, or pressed something on a card. */
const personActedSince = (at: ReturnType<typeof sql>) => sql`(exists (select 1 from issue_comments said
    where said.company_id = card.company_id and said.issue_id = card.issue_id and said.author_user_id is not null and said.author_agent_id is null
      and said.created_by_run_id is null and said.origin = 'comment' and said.created_at > ${at})
  or exists (select 1 from activity_log changed where changed.company_id = card.company_id and changed.entity_type = 'issue'
    and changed.entity_id = card.issue_id::text and changed.actor_type = 'user' and changed.action like 'issue.queued_comment%' and changed.created_at > ${at})
  or exists (select 1 from issue_thread_interactions pressed where pressed.company_id = card.company_id and pressed.issue_id = card.issue_id
    and ((pressed.resolved_by_user_id is not null and pressed.resolved_at > ${at}) or pressed.dismissed_at > ${at})))`;

/** The brake: messages came back because their card was closed, the turn they came back to put up another one, and that was closed, too, both by no
 * person. If no person did anything since that return, they don't come back again, or the two could go on for ever. It follows the request that opened
 * this turn, not the newest card in the chat. A message that joined the turn, or went with the returned ones, still has its own first return. */
export const closedAgainSql = sql<boolean>`(${closedByNoPerson(sql`card`)} and exists (
    select 1 from heartbeat_runs current_turn
    join agent_wakeup_requests wake on wake.id = current_turn.wakeup_request_id
      and wake.company_id = current_turn.company_id and wake.agent_id = current_turn.agent_id
    join issue_thread_interactions prior on prior.id = ${textAsUuid(sql`wake.payload->>'restoredFromCard'`)}
      and prior.company_id = wake.company_id and prior.issue_id = card.issue_id
      and prior.source_run_id::text = wake.payload->>'steeredWakeReleasedFromRun' and ${closedByNoPerson(sql`prior`)}
    join heartbeat_runs source on source.id = prior.source_run_id and source.company_id = wake.company_id
      and source.agent_id = wake.agent_id
    cross join lateral (select max((given.value->>'at')::timestamptz) as at from jsonb_each(case when jsonb_typeof(source.result_json->'steeredWakeReleases') = 'object'
      then source.result_json->'steeredWakeReleases' else '{}'::jsonb end) given
      where given.value->>'wakeId' = wake.id::text) last_return
    where current_turn.company_id = card.company_id and current_turn.id = card.source_run_id
      and not coalesce(jsonb_path_exists(current_turn.result_json, '$.queuedSteeringAcknowledgements.* ? (@.status == "acknowledged")'), false)
      and not exists (select 1 from jsonb_array_elements_text(
        coalesce(current_turn.context_snapshot->'wakeCommentIds', '[]'::jsonb)
        || coalesce(current_turn.context_snapshot->'carriedQuestionCommentIds', '[]'::jsonb)
        || coalesce(current_turn.context_snapshot#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb)) opening(id)
        where opening.id is not null and source.result_json->'steeredWakeReleases'->opening.id->>'wakeId' is distinct from wake.id::text)
      and not ${personActedSince(sql`last_return.at`)}))`;

/** A card of this turn that is closed, whatever closed it. Only one that still waits holds anything. A close by a person counts first. */
const closedOpeningCard = sql<string | null>`(select card.id from issue_thread_interactions card
  where card.company_id = ${heartbeatRuns.companyId} and card.source_run_id = ${heartbeatRuns.id}
    and card.issue_id::text = coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')
    and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation')
    and (card.status <> 'pending' or card.dismissed_at is not null)
    and not ${closedAgainSql}
  order by ${closedByNoPerson(sql`card`)}, card.created_at desc, card.id limit 1)`;

/** Check again after waiting for the card lock: the close may just have committed. */
export async function ownClosedCardId(db: Pick<Db, "execute">, companyId: string, runId: string) {
  const [card] = await db.execute<{ id: string | null }>(sql`select ${closedOpeningCard} as id from ${heartbeatRuns}
    where ${heartbeatRuns.companyId} = ${companyId}::uuid and ${heartbeatRuns.id} = ${runId}::uuid`);
  return card?.id ?? null;
}

/** A first-turn steer may leave its own opening unanswered. Use the same per-message
 * evidence as Retry, and never revive a different session, a Stop, or an ordinary task. */
export async function unansweredSteeredOpening(db: Pick<Db, "select">, companyId: string, runId: string) {
  const [row] = await db.select({ issueId: issues.id, userId: issues.conversationUserId,
    commentId: sql<string>`${heartbeatRuns.contextSnapshot}->>'wakeCommentId'`,
    broke: sql<boolean>`${heartbeatRuns.status} in ('failed', 'timed_out', 'interrupted')`,
    opened: sql<unknown>`${heartbeatRuns.contextSnapshot}->'wakeCommentIds'`,
    inbound: sql<boolean>`exists (select 1 from agent_wakeup_requests w where w.id = ${heartbeatRuns.wakeupRequestId}
      and w.company_id = ${heartbeatRuns.companyId} and w.idempotency_key like 'chat-inbound:%')`,
    carried: sql<unknown>`${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds'`,
    byAnswer: sql<boolean>`${heartbeatRuns.contextSnapshot}->>'interactionId' is not null`,
    closedCardId: closedOpeningCard,
    joined: sql<boolean>`coalesce(jsonb_path_exists(${heartbeatRuns.resultJson}, '$.queuedSteeringAcknowledgements.* ? (@.status == "acknowledged")'), false)` })
    .from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId),
      eq(issues.conversationAgentId, heartbeatRuns.agentId),
      sql`${issues.id}::text = coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' = ${issues.conversationSessionGeneration}::text`,
      sql`${heartbeatRuns.resultJson}->'personStop'->>'requestedAt' is null`,
      // A turn that ended reads nothing more: a steer it acknowledged but never took in leaves the opening unanswered too.
      // But the planned retry of such a turn, as after a full provider, begins with that opening again.
      sql`((${heartbeatRuns.finishedAt} is not null and (jsonb_path_exists(${heartbeatRuns.resultJson},
          '$.queuedSteeringAcknowledgements.* ? (@.status == "acknowledged")') or ${beganWithMoreSql}) and not exists (select 1 from heartbeat_runs planned
            where planned.company_id = ${heartbeatRuns.companyId} and planned.retry_of_run_id = ${heartbeatRuns.id}
              and planned.scheduled_retry_at is not null and planned.status in ('scheduled_retry', 'queued', 'running')))
        or exists (select 1 from heartbeat_run_events en
        where en.company_id = ${heartbeatRuns.companyId} and en.run_id = ${heartbeatRuns.id} and en.event_type = 'item.started'
          and en.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
          and ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(split_part(en.payload#>>'{prpEvent,itemId}', ':input:', 2))->>'status' = 'acknowledged'))`));
  if (!row?.userId) return null;
  // A second turn may itself have opened with several messages. Keep them together for
  // the debt check even when that turn ended silently or the person interrupted it.
  const all = row.broke || (Array.isArray(row.opened) && row.opened.length > 1);
  const candidates = [row.commentId, all ? row.opened : null, row.carried].flat()
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const commentIds = await unansweredHandedInputs(db, companyId, row.issueId, candidates);
  const commentId = candidates.find(id => commentIds.includes(id));
  // All of them, also what a card's answer carried into this turn beside its own message: nothing else owns those.
  // Nothing joined the turn: what a card's answer had carried into it still comes back, once, as the next turn carries nothing. A turn that broke has its
  // own retry. A card holds the whole opening while it waits. Once it's closed, whatever closed it, the opening comes back (closedAgainSql is the brake).
  const comesBack = row.joined || (!row.broke && (row.closedCardId !== null || (row.byAnswer && Array.isArray(row.carried) && row.carried.length > 0)));
  return commentId ? { issueId: row.issueId, userId: row.userId, inbound: row.inbound, commentId, commentIds, comesBack, closedCardId: row.closedCardId, broke: row.broke } : null;
}

/** A continuation can lose its input IDs during setup. Inherit only from
 * the nearest named input on its own retry path, never from a sibling run
 * in the chat. UNION on IDs also stops a malformed cycle. */
function dailyCapInput(id: ReturnType<typeof sql>) {
  const parent = sql`coalesce(answer_run.retry_of_run_id,
    ${textAsUuid(sql`answer_run.context_snapshot#>>'{nativeStatusRetry,sourceRunId}'`)})`;
  const continues = sql`(${parent} is not null and not ${runReceived(null)}
    and answer_run.context_snapshot->>'interactionId' is null
    and answer_run.context_snapshot->>'wakeReason' is distinct from 'chat_task_completed')`;
  const sameChat = sql`answer_run.company_id = turn.company_id and answer_run.agent_id = turn.agent_id
    and coalesce(answer_run.context_snapshot->>'issueId', answer_run.context_snapshot->>'taskId') = turn.context_snapshot->>'issueId'`;
  // Taking a queued message into a task report does not deliver it if
  // the report failed or posted no answer. The drain gives it another run.
  const received = sql`(${runReceived(id)} and ${firstTurnJoinAnsweredSql({
    id: sql`answer_run.id`, companyId: sql`answer_run.company_id`, agentId: sql`answer_run.agent_id`,
    contextSnapshot: sql`answer_run.context_snapshot`, finishedAt: sql`answer_run.finished_at`,
    resultJson: sql`answer_run.result_json`, status: sql`answer_run.status`, nativeIssueId: sql`answer_run.native_issue_id`,
  }, textAsUuid(id))})`;
  return sql`(${received} or (${continues} and exists (
    with recursive previous(id) as (
      select ${parent}
      union
      select ${parent} from previous join heartbeat_runs answer_run on answer_run.id = previous.id
        where ${sameChat} and ${continues}
    )
    select 1 from previous join heartbeat_runs answer_run on answer_run.id = previous.id
      where ${sameChat} and ${received})))`;
}

/** What the daily limit gives back when it cancels this run: the messages it carried that had joined an earlier turn,
 * which ended without answering them, and that no later turn worked on. A message that opened that turn stays with it: no
 * record says whether a later turn did its work, and doing it twice is worse. `held` is on another live run, whatever its
 * part in that turn. */
export async function handedInputsAtDailyCap(db: Pick<Db, "select" | "execute">, companyId: string, agentId: string,
  issueId: string, runId: string) {
  const received = dailyCapInput(sql`given.key`);
  const handedBack = await db.execute<{ id: string; joined: boolean; held: boolean; sent: boolean }>(sql`
    select distinct given.key as id,
      coalesce(turn.result_json->'queuedSteeringAcknowledgements'->given.key->>'status' = 'acknowledged', false) as joined,
      exists (select 1 from heartbeat_runs answer_run
        where answer_run.company_id = turn.company_id and answer_run.agent_id = turn.agent_id
          and coalesce(answer_run.context_snapshot->>'issueId', answer_run.context_snapshot->>'taskId') = ${issueId}
          and answer_run.status in ('queued', 'running', 'scheduled_retry') and ${received}) as held,
      exists (select 1 from heartbeat_runs answer_run
        where answer_run.company_id = turn.company_id and answer_run.agent_id = turn.agent_id
          and coalesce(answer_run.context_snapshot->>'issueId', answer_run.context_snapshot->>'taskId') = ${issueId}
          and answer_run.id <> turn.id and answer_run.created_at >= turn.created_at
          and ${received}
          and (answer_run.status = 'succeeded' or ${nativeTurnWorkSql("answer_run")}
            -- A legacy adapter (notably HTTP) need not emit an invocation event.
            -- Once started, require positive evidence it failed before doing work.
            or (answer_run.runtime_mode = 'legacy' and answer_run.started_at is not null
              and answer_run.result_json->>'timeoutSource' is distinct from 'heartbeat_daily_cap_gate'
              and answer_run.result_json#>'{executionRecovery,providerWorkStarted}' is distinct from 'false'::jsonb))) as sent
    from heartbeat_runs turn
    cross join lateral jsonb_each(case when jsonb_typeof(turn.result_json->'steeredWakeReleases') = 'object'
      then turn.result_json->'steeredWakeReleases' else '{}'::jsonb end) given
    where turn.company_id = ${companyId} and turn.agent_id = ${agentId} and turn.context_snapshot->>'issueId' = ${issueId}
      and turn.result_json ? 'steeredWakeReleases'
      and given.value->'personStop' is null and given.value->'card' is null
      and exists (select 1 from agent_wakeup_requests receipt where receipt.company_id = turn.company_id
        and receipt.agent_id = turn.agent_id and receipt.idempotency_key = 'conversation-comment:' || given.key)
      and exists (select 1 from heartbeat_runs answer_run where answer_run.id = ${runId}
        and answer_run.company_id = turn.company_id and answer_run.agent_id = turn.agent_id and ${received})`);
  const valid = handedBack.filter(row => isUuidLike(row.id));
  const owed: string[] = [];
  for (const row of valid) {
    if (!row.joined || row.held || row.sent) continue;
    if ((await conversationOwedInputs(db, companyId, [issueId], undefined, row.id, undefined, true)).has(issueId)) owed.push(row.id);
  }
  return { held: valid.filter(row => row.held).map(row => row.id), owed: await inSavedOrder(db, companyId, issueId, owed) };
}

/** A chat message's own request that the drain can start. Parked input is not one: only a later run's opening takes it. */
export const runnableChatWake = sql`${agentWakeupRequests.idempotencyKey} like 'conversation-comment:%'
  and ${agentWakeupRequests.payload}->>'preDispatchInputOnly' is distinct from 'true'`;

export async function unansweredHandedInputs(db: Pick<Db, "select">, companyId: string, issueId: string, commentIds: string[],
  answeredBy?: string, retryUserId?: string) {
  const owed: string[] = [];
  for (const id of new Set(commentIds)) {
    const only = retryUserId ? { commentId: id, retryUserId } : id;
    if ((await conversationOwedInputs(db, companyId, [issueId], undefined, only, answeredBy)).has(issueId)) owed.push(id);
  }
  return inSavedOrder(db, companyId, issueId, owed);
}

export async function inSavedOrder(db: Pick<Db, "select">, companyId: string, issueId: string, commentIds: string[]) {
  const ids = [...new Set(commentIds)];
  const known = ids.filter(isUuidLike);
  if (known.length < 2) return ids;
  const saved = (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, known))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  return [...saved, ...ids.filter(id => !saved.includes(id))];
}
