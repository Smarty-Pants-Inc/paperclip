import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike, PERSON_MESSAGE_ALARM_ORIGIN_KIND } from "@paperclipai/shared";
import { textAsUuid } from "../database-id-filter.js";
import { nativeTurnWorkSql } from "./pre-dispatch-execution-evidence.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { authoredReportReplySql, firstTurnJoinAnsweredSql, reportRunNamesSql } from "./queued-comment-delivery.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
import { turnStoppedAtSql } from "./person-stop-clock.js";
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

const namesInput = (id: ReturnType<typeof sql> | null) => (value: ReturnType<typeof sql>) => id
  ? sql`(case when jsonb_typeof(${value}) = 'array' then ${value} ? ${id} else false end)`
  : sql`(case when jsonb_typeof(${value}) = 'array' then jsonb_array_length(${value}) > 0 else false end)`;

/** Whether the comment `id` opened `run`: its wake or carried messages, or a first-turn claim. With null, whether anything did. */
export function runOpenedWith(id: ReturnType<typeof sql> | null, run = sql`answer_run`) {
  const names = namesInput(id), context = sql`${run}.context_snapshot`;
  return sql`(${id ? sql`coalesce(${context}->>'wakeCommentId' = ${id}, false)` : sql`${context}->>'wakeCommentId' is not null`}
    or ${names(sql`${context}->'wakeCommentIds'`)} or ${names(sql`${context}->'carriedQuestionCommentIds'`)}
    or (coalesce(${context}#>>'{firstTurnQueuedInput,runId}' = ${run}.id::text, false)
      and ${names(sql`${context}#>'{firstTurnQueuedInput,commentIds}'`)}))`;
}

/** Whether answer_run's own receipts name the comment `id` as input it received: its wake or carried messages, a
 * first-turn claim, an acknowledged steer or input continued from its session. With null, whether they name any
 * input. A reply answers a person's input only from a run that received it: an earlier turn still answering its own
 * question does not answer a message queued behind it. A run that records no input answers only a message it could
 * have read: one saved before a person asked for that run (personRequestedAfter). */
function runReceived(id: ReturnType<typeof sql> | null) {
  const names = namesInput(id), result = sql`answer_run.result_json`;
  const steered = id
    ? sql`(coalesce(${result}#>'{queuedSteeringAcknowledgements}'->(${id})->>'status' = 'acknowledged', false)
        /* A message the run's end released back to its wake was not answered by this run: it is still owed. */
        and not coalesce(${result}->'steeredWakeReleases' ? (${id}), false))`
    : sql`coalesce(jsonb_typeof(${result}->'queuedSteeringAcknowledgements') = 'object'
        and ${result}->'queuedSteeringAcknowledgements' <> '{}'::jsonb, false)`;
  return sql`(${runOpenedWith(id)} or ${steered}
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

/** Fork: whether `answer_run`, a run of the alarm's task, knew of the telling `told` by then: it began after it, or took its line in. */
export function knewOfAlarmSql(by: ReturnType<typeof sql>) {
  return sql`(greatest(answer_run.started_at, answer_run.created_at) >= told.created_at
    or (answer_run.result_json#>>array['queuedSteeringAcknowledgements', told.details->>'toldCommentId', 'acknowledgedAt'])::timestamptz <= ${by})`;
}

/** Fork: the agent whom HQ's own alarm told of this very message answers in the chat from the alarm's task, not from a turn of the chat
 * (person-message-alarm.ts). It counts only from that task and only from a run that knew of it: one that began after the telling, or
 * that took the telling in before it wrote. `person` is the message, by its company, chat and id. */
export function answeredFromAlarmSql(person: { companyId: ReturnType<typeof sql>; issueId: ReturnType<typeof sql>; id: ReturnType<typeof sql> }) {
  return sql`exists (select 1 from activity_log told
    join issues alarm on alarm.company_id = told.company_id and alarm.id::text = told.details->>'toldIssueId' and alarm.origin_kind = ${PERSON_MESSAGE_ALARM_ORIGIN_KIND}
    join issue_comments reply on reply.company_id = told.company_id and reply.issue_id = ${person.issueId} and reply.created_at > told.created_at
      and reply.author_type = 'agent' and reply.author_agent_id::text = told.details->>'toldAgentId' and reply.deleted_at is null and btrim(reply.body) <> ''
    join heartbeat_runs answer_run on answer_run.company_id = reply.company_id and answer_run.id = coalesce(reply.created_by_run_id, reply.derived_created_by_run_id)
      and answer_run.agent_id = reply.author_agent_id
    where told.company_id = ${person.companyId} and told.entity_type = 'issue' and told.entity_id = ${person.issueId}::text
      and told.action = 'issue.person_message_waiting' and told.details->>'messageId' = ${person.id}::text
      and coalesce(answer_run.native_issue_id::text, answer_run.issue_id::text, answer_run.context_snapshot->>'issueId') = alarm.id::text
      and ${knewOfAlarmSql(sql`reply.created_at`)})`;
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
  const onlyCarried = sql`(${runOpenedWith(sql`person.id::text`)}
    and answer_run.context_snapshot->>'wakeCommentId' is distinct from person.id::text
    and not coalesce(answer_run.context_snapshot->'wakeCommentIds' ? person.id::text, false)
    and coalesce(answer_run.context_snapshot->'carriedQuestionCommentIds' ? person.id::text, false))`;
  const reportNames = reportRunNamesSql({ id: sql`answer_run.id`, companyId: sql`answer_run.company_id`, agentId: sql`answer_run.agent_id`,
    status: sql`answer_run.status`, resultJson: sql`answer_run.result_json`, issueId: sql`person.issue_id` }, sql`person.id`);
  const openedRun = runOpenedWith(sql`person.id::text`);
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
              or ${reportNames}
              or exists (
              select 1 from chat_completion_deliveries answered
              where answered.company_id = person.company_id and answered.target_run_id = answer_run.id
                and answered.status in ('delivered', 'superseded') and answered.response_comment_id = reply.id
                and ${authoredReportReplySql({ id: sql`answer_run.id`, companyId: sql`answer_run.company_id`,
                  agentId: sql`answer_run.agent_id`, status: sql`answer_run.status`, resultJson: sql`answer_run.result_json` },
                  { id: sql`reply.id`, body: sql`reply.body` })}))
            and (answer_run.id is null or answer_run.context_snapshot->>'conversationSessionGeneration' is null
              or answer_run.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text)
            and coalesce(answer_run.native_issue_id::text, answer_run.issue_id::text, answer_run.context_snapshot->>'issueId',
              answer_run.context_snapshot->>'taskId') = reply.issue_id::text
            and (case
              -- A report run has no message of its own that opened it. The person's message which its first turn took is answered by
              -- the one reply that a message joining later asked for, too.
              when answer_run.context_snapshot->>'wakeReason' = 'chat_task_completed' and reply.author_agent_id = answer_run.agent_id
                and ${reportNames} then true
              -- The run's later presentation or receipts can be for the steer alone. Keep the opening's
              -- own reply from before the first ACK, unless that reply has its own exact attribution.
              -- Not for a message that only came along with a card's answer: a note about a prepared file is no reply to it.
              when ${openedRun} and not ${onlyCarried}
                and answer_run.agent_id = issues.conversation_agent_id and reply.author_agent_id = answer_run.agent_id
                and (reply.created_at < (select min(coalesce((ack.value->>'acknowledgedAt')::timestamptz, '-infinity'::timestamptz))
                  from jsonb_each(case when jsonb_typeof(answer_run.result_json->'queuedSteeringAcknowledgements') = 'object'
                    then answer_run.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) ack
                  where ack.value->>'status' = 'acknowledged')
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
                            and entered.payload#>>'{prpEvent,itemId}' like '%:input:' || steered.key))))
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
        and not ${answeredFromAlarmSql({ companyId: sql`person.company_id`, issueId: sql`person.issue_id`, id: sql`person.id` })}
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

/** A first-turn steer may leave its own opening unanswered. Name every opening message still owed, by the same per-message
 * evidence as Retry, and never revive a different session, a Stop, or an ordinary task. */
export async function unansweredSteeredOpening(db: Pick<Db, "select">, companyId: string, runId: string) {
  const [row] = await db.select({ issueId: issues.id, userId: issues.conversationUserId,
    commentId: sql<string>`${heartbeatRuns.contextSnapshot}->>'wakeCommentId'`,
    inbound: sql<boolean>`exists (select 1 from agent_wakeup_requests w where w.id = ${heartbeatRuns.wakeupRequestId}
      and w.company_id = ${heartbeatRuns.companyId} and w.idempotency_key like 'chat-inbound:%')`,
    // Only what is read below: a run's whole context can be a megabyte.
    context: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["wakeCommentIds", "carriedQuestionCommentIds", "firstTurnQueuedInput"]) })
    .from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId),
      eq(issues.conversationAgentId, heartbeatRuns.agentId),
      sql`${issues.id}::text = coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' = ${issues.conversationSessionGeneration}::text`,
      sql`${turnStoppedAtSql} is null`,
      // A turn that failed reads nothing more: a steer it acknowledged but never took in leaves the opening unanswered too.
      // But the planned retry of such a turn, as after a full provider, begins with that opening again.
      sql`(((${heartbeatRuns.status} in ('failed', 'timed_out', 'interrupted')
          or ${heartbeatRuns.contextSnapshot}->'wakeCommentIds'->1 is not null) and jsonb_path_exists(${heartbeatRuns.resultJson},
          '$.queuedSteeringAcknowledgements.* ? (@.status == "acknowledged")') and not exists (select 1 from heartbeat_runs planned
            where planned.company_id = ${heartbeatRuns.companyId} and planned.retry_of_run_id = ${heartbeatRuns.id}
              and planned.scheduled_retry_at is not null and planned.status in ('scheduled_retry', 'queued', 'running')))
        or exists (select 1 from heartbeat_run_events en
        where en.company_id = ${heartbeatRuns.companyId} and en.run_id = ${heartbeatRuns.id} and en.event_type = 'item.started'
          and en.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
          and ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(split_part(en.payload#>>'{prpEvent,itemId}', ':input:', 2))->>'status' = 'acknowledged'))`));
  if (!row?.userId) return null;
  const context = row.context ?? {};
  const candidates = [row.commentId, context.wakeCommentIds, context.carriedQuestionCommentIds,
    readFirstTurnQueuedInputReceipt({ id: runId, contextSnapshot: context })?.commentIds]
    .flat().filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const commentIds = await unansweredHandedInputs(db, companyId, row.issueId, candidates);
  const commentId = candidates.find(id => commentIds.includes(id));
  return commentId ? { issueId: row.issueId, userId: row.userId, inbound: row.inbound, commentId, commentIds } : null;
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
