import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext } from "../../../lib/queued-comment-context.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "../../../services/chat-prose-beside-card.js";
import { unansweredHandedInputs } from "../../../services/conversation-owed-input.js";
import { steeredReplyCoversSql } from "../../../services/steered-reply-coverage.js";
import type { DeferredWakeCandidate } from "../application/ports.js";

/** The messages this chat turn gave back although it answered them: its answer was saved later. The run's note "given back" makes every general
 * read count them as open, so this asks for the turn's own receipt or its answer that names them. An edit since then is new input. */
async function answeredByTheirOwnTurn(tx: Db, companyId: string, issueId: string, runId: string, ids: string[]) {
  const ack = sql`turn.result_json->'queuedSteeringAcknowledgements'->(person.id::text)`;
  return tx.execute(sql`select person.id from issue_comments person
    join heartbeat_runs turn on turn.id = ${runId}::uuid and turn.company_id = person.company_id and turn.status = 'succeeded'
    join issues chat on chat.id = person.issue_id and chat.company_id = person.company_id and chat.conversation_agent_id = turn.agent_id
    where person.company_id = ${companyId}::uuid and person.issue_id = ${issueId}::uuid
      and person.id in (${sql.join(ids.map(id => sql`${id}::uuid`), sql`, `)}) and ${ack}->>'status' = 'acknowledged'
      and not exists (select 1 from activity_log edited where edited.company_id = person.company_id and edited.entity_type = 'issue'
        and edited.entity_id = ${issueId}::text and edited.action = 'issue.queued_comment_edited'
        and edited.details->>'commentId' = person.id::text and edited.created_at > (${ack}->>'acknowledgedAt')::timestamptz)
      and (exists (select 1 from jsonb_each(case when jsonb_typeof(turn.result_json->'continuousReplies') = 'object'
          then turn.result_json->'continuousReplies' else '{}'::jsonb end) receipt
          join issue_comments reply on reply.id::text = receipt.value->>'commentId' and reply.deleted_at is null
          where receipt.value->'questionCommentIds' ? person.id::text)
        or ${steeredReplyCoversSql({ companyId: sql`turn.company_id`, issueId: sql`person.issue_id`, runId: sql`turn.id`, agentId: sql`turn.agent_id`,
          commentId: sql`person.id::text`, ackAt: sql`(${ack}->>'acknowledgedAt')::timestamptz` })})`);
}

/** What opened that turn has no receipt of its own. The general read knows its answer: its own, or the joint one that a message which joined asked for.
 * Only this turn's replies count, and an edit since the turn began is new input. */
async function openingAnsweredByItsTurn(tx: Db, companyId: string, issueId: string, runId: string, ids: string[]) {
  const opened = [...await tx.execute(sql`select person.id from issue_comments person
    join heartbeat_runs turn on turn.id = ${runId}::uuid and turn.company_id = person.company_id and turn.status = 'succeeded' and turn.started_at is not null
    join issues chat on chat.id = person.issue_id and chat.company_id = person.company_id and chat.conversation_agent_id = turn.agent_id
      and chat.status not in ('done', 'cancelled') and turn.context_snapshot->>'conversationSessionGeneration' = chat.conversation_session_generation::text
    where person.company_id = ${companyId}::uuid and person.issue_id = ${issueId}::uuid and person.deleted_at is null
      and person.id in (${sql.join(ids.map(id => sql`${id}::uuid`), sql`, `)}) and (turn.context_snapshot->>'wakeCommentId' = person.id::text
        or turn.context_snapshot->'wakeCommentIds' ? person.id::text or turn.context_snapshot->'carriedQuestionCommentIds' ? person.id::text)
      and not exists (select 1 from activity_log edited where edited.company_id = person.company_id and edited.entity_type = 'issue'
        and edited.entity_id = ${issueId}::text and edited.action = 'issue.queued_comment_edited'
        and edited.details->>'commentId' = person.id::text and edited.created_at > turn.started_at)`)];
  if (!opened.length) return opened;
  const owed = await unansweredHandedInputs(tx, companyId, issueId, opened.map(row => String(row.id)), runId);
  return opened.filter(row => !owed.includes(String(row.id)));
}

/** Under the task lock, before promoting a chat turn's returned input. An answer can have been
 * published since the wake was saved. The general 'person requested after' fallback cannot prove
 * which message was answered: a question-only run received no fresh comments. */
export async function remainingChatInput(tx: Db, issueId: string, wake: DeferredWakeCandidate) {
  const { companyId, agentId, payload, deferredContextSeed: context } = wake;
  const carried = queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds });
  const returned = payload.steeredWakeReleasedFromRun;
  const origin = returned ?? (carried.length ? payload.sourceRunId : null);
  if (typeof origin !== "string" || !isUuidLike(origin)) return null;
  const ids = [...new Set([...(returned ? wake.queuedCommentIds : []), ...carried])].filter(isUuidLike);
  if (!ids.length) return null;
  const close = payload.interactionStatus === "cancelled" && payload.interactionId === payload.restoredFromCard;
  // A question-only answer refers to the opening the original run read, not to a later edit.
  // Only a fresh copy in the answer's input moves that boundary. A close still needs an explicit receipt.
  const readAt = close ? sql`answered.started_at` : sql`case
    when jsonb_typeof(answered.context_snapshot->'wakeCommentIds') = 'array'
      and answered.context_snapshot->'wakeCommentIds' ? person.id::text then answered.started_at
    else origin.started_at end`;
  // A Pi final's answers list names steers. An empty list on a question's answer run covers
  // only that question's source. A cancelled card grants no such credit, even for its source.
  const paid = await tx.execute(sql`
    select distinct person.id from issues chat
    join heartbeat_runs origin on origin.id = ${origin} and origin.company_id = chat.company_id
      and origin.native_issue_id = chat.id and origin.agent_id = chat.conversation_agent_id
    join issue_comments person on person.issue_id = chat.id and person.company_id = chat.company_id
      and person.author_user_id = chat.conversation_user_id and person.author_agent_id is null
    join issue_comments reply on reply.issue_id = chat.id and reply.company_id = chat.company_id
      and reply.author_agent_id = chat.conversation_agent_id and reply.author_type = 'agent'
      and reply.created_at > person.created_at and reply.deleted_at is null and btrim(reply.body) not in ('', 'Stopped.')
      and coalesce(reply.client_request_id, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
    join heartbeat_runs answered on answered.id = reply.created_by_run_id and answered.company_id = chat.company_id
      and answered.native_issue_id = chat.id and answered.agent_id = chat.conversation_agent_id and answered.status = 'succeeded'
      -- Match arrivedAfterSql in queued-comment-delivery: a later edit needs a new turn.
      -- An interrupt can touch updated_at alone; saving unchanged text logs an edit alone.
      and answered.started_at is not null and ${readAt} is not null
      and not (person.updated_at > ${readAt} and exists (
        select 1 from activity_log edited where edited.company_id = chat.company_id
          and edited.entity_type = 'issue' and edited.entity_id = chat.id::text and edited.action = 'issue.queued_comment_edited'
          and edited.details->>'commentId' = person.id::text and edited.created_at > ${readAt}))
      and answered.context_snapshot->>'conversationSessionGeneration' = chat.conversation_session_generation::text
      and answered.result_json#>>'{presentationDecision,chosenSource}' = 'final_agent_message'
      and answered.result_json#>>'{presentationDecision,commentId}' = reply.id::text
    join heartbeat_run_events final on final.company_id = chat.company_id and final.run_id = answered.id
      and final.source_event_id = answered.result_json#>>'{presentationDecision,sourceEventId}' and final.event_type = 'item.completed'
      and final.payload#>>'{prpEvent,payload,kind}' = 'agentMessage' and final.payload#>>'{prpEvent,payload,channel}' = 'final'
      and coalesce(final.payload#>>'{prpEvent,itemId}', '') not like '%:stopped'
    where chat.id = ${issueId} and chat.company_id = ${companyId} and chat.conversation_agent_id = ${agentId}
      and origin.context_snapshot->>'conversationSessionGeneration' = chat.conversation_session_generation::text
      ${context.conversationSessionGeneration == null ? sql`` : sql`and chat.conversation_session_generation::text = ${String(context.conversationSessionGeneration)}`}
      and person.id in (${sql.join(ids.map(id => sql`${id}::uuid`), sql`, `)})
      and (origin.result_json->'steeredWakeReleases'->(person.id::text)->>'wakeId' = ${wake.id}
        or origin.result_json->'cardHolds'->(person.id::text)->>'cardId' = ${payload.interactionId ?? null}::text)
      and jsonb_typeof(final.payload#>'{prpEvent,payload,answers}') = 'array'
      and (final.payload#>'{prpEvent,payload,answers}' ? person.id::text
        ${close ? sql`` : sql`or final.payload#>'{prpEvent,payload,answers}' = '[]'::jsonb`})
      ${close ? sql`` : sql`and exists (select 1 from issue_thread_interactions q
        where q.company_id = chat.company_id and q.issue_id = chat.id and q.created_by_agent_id = chat.conversation_agent_id
          and q.id::text = answered.context_snapshot->>'interactionId' and q.kind = 'ask_user_questions' and q.status = 'answered'
          and q.source_run_id = origin.id and q.source_comment_id = person.id)`}`);
  if (returned) paid.push(...await answeredByTheirOwnTurn(tx, companyId, issueId, origin, ids), ...await openingAnsweredByItsTurn(tx, companyId, issueId, origin, ids));
  if (!paid.length) return null;
  const covered = new Set(paid.map(row => row.id));
  const keep = (id: string) => !covered.has(id);
  const remaining = carried.filter(keep);
  return { ids: wake.queuedCommentIds.filter(keep), carried: remaining, payload: carried.length === remaining.length ? payload : {
    ...payload, carriedQuestionCommentIds: remaining, [DEFERRED_WAKE_CONTEXT_KEY]: { ...context, carriedQuestionCommentIds: remaining },
  } };
}
