import { and, asc, desc, eq, inArray, lt, sql } from "drizzle-orm";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";

/** Freeze Pi card causality at creation, not at answer delivery. Cursor order is
 * authoritative even when ACKs and the card share a millisecond timestamp. */
export async function nativeQuestionSourceCommentId(db: Db, scope: {
  companyId: string; issueId: string; runId: string; agentId: string;
}, event?: { sourceEventId: string; turnId?: string }): Promise<string | null> {
  const [row] = await db.select({ run: heartbeatRuns, config: agents.adapterConfig }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, scope.companyId)))
    .where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId),
      eq(heartbeatRuns.agentId, scope.agentId), eq(heartbeatRuns.nativeIssueId, scope.issueId)));
  if (!row || row.run.runtimeMode !== "native" || row.config.provider !== "pi_rpc") return null;
  const eventScope = and(eq(heartbeatRunEvents.companyId, scope.companyId), eq(heartbeatRunEvents.runId, scope.runId));
  const [askingEvent] = event ? await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents)
    .where(and(eventScope, sql`${heartbeatRunEvents.payload}->'prpEvent'->>'sourceEventId' = ${event.sourceEventId}`)).limit(1) : [];
  const cursor = askingEvent?.seq ?? row.run.nextEventSeq;
  const [latest] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eventScope, lt(heartbeatRunEvents.seq, cursor), eq(heartbeatRunEvents.eventType, "turn.started"),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' is not null`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const turnId = event?.turnId ?? parseObject(parseObject(latest?.payload).prpEvent).turnId;
  if (typeof turnId !== "string") return null;
  const context = parseObject(row.run.contextSnapshot);
  const initial = [...new Set([
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []),
    ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : []),
    ...(readFirstTurnQueuedInputReceipt(row.run)?.commentIds ?? []),
  ].filter((id): id is string => typeof id === "string"))];
  const acks = Object.entries(parseObject(parseObject(row.run.resultJson).queuedSteeringAcknowledgements))
    .filter(([, value]) => { const receipt = parseObject(value); return receipt.status === "acknowledged"
      && receipt.turnId === turnId && typeof receipt.afterEventSeq === "number" && receipt.afterEventSeq < cursor; })
    .sort((a, b) => Number(parseObject(a[1]).afterEventSeq) - Number(parseObject(b[1]).afterEventSeq)
      || a[0].localeCompare(b[0]));
  const ids = [...new Set([...initial, ...acks.map(([id]) => id)])];
  if (!ids.length) return null;
  const comments = await db.select({ id: issueComments.id, userId: issueComments.authorUserId,
    authorType: issueComments.authorType, agentId: issueComments.authorAgentId, runId: issueComments.createdByRunId }).from(issueComments)
    .where(and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), inArray(issueComments.id, ids)));
  // Older board comments predate authorType; an agent/run-authored row is
  // never a person input, even if it carries an on-behalf-of user identity.
  const isPerson = (comment: typeof comments[number]) => (comment.authorType === "user" || comment.authorType === null)
    && Boolean(comment.userId) && !comment.agentId && !comment.runId;
  const person = initial.map(id => comments.find(comment => comment.id === id))
    .find(comment => comment && isPerson(comment))?.userId ?? row.run.responsibleUserId;
  const samePerson = (id: string) => comments.some(comment => comment.id === id && isPerson(comment)
    && comment.userId === person && person);
  const acknowledged = acks.map(([id]) => id).filter(samePerson).at(-1);
  if (acknowledged) return acknowledged;
  const [firstTurn] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eventScope, eq(heartbeatRunEvents.eventType, "turn.started")))
    .orderBy(asc(heartbeatRunEvents.seq)).limit(1);
  const firstTurnId = parseObject(parseObject(firstTurn?.payload).prpEvent).turnId;
  return (!firstTurnId || firstTurnId === turnId) ? initial.filter(samePerson).at(-1) ?? null : null;
}

const ANSWERED_CARD = sql`(card.kind = 'ask_user_questions' and card.status = 'answered')`;

/**
 * Whether this card, the run's own, took up this steered message: the model read the message in its turn, then asked.
 * Only the run's own typed records count:
 * - the card is this run's, made by this agent through `request_human_input`, in the run's own chat, and its receipt
 *   names the tool call (`callId`) whose `dynamicToolCall` `item.started` the run has;
 * - the card is bound to the message (`source_comment_id`), and the run acknowledged the message as a steer
 *   (`queuedSteeringAcknowledgements`, `acknowledged`);
 * - the message's `userMessage` `item.started` for that turn has a lower seq than the tool call.
 * Only a card that still waits or an answered question counts: a confirmation's accept or reject answers none of the
 * messages its turn read, and a dismissed card took nothing up.
 * The answer then stays bound to the message (its `sourceCommentId`), but the message is not fresh input to the answer's
 * run: the run it was steered into already read it. The steer arm of fix-line's ownCardTookUpSteer (paperclip#2875).
 */
export async function ownCardTookUpSteer(db: Pick<Db, "execute">, input: {
  companyId: string; runId: string; cardId: string; commentId: string;
}): Promise<boolean> {
  const receipt = sql`own.result_json->'semanticToolReceipts'->(card.idempotency_key)`;
  const ack = sql`own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId}::text)`;
  const rows = await db.execute(sql`select 1 as taken from issue_thread_interactions card
    join heartbeat_runs own on own.company_id = card.company_id and own.id = card.source_run_id
      and own.agent_id = card.created_by_agent_id
    join heartbeat_run_events asked on asked.company_id = own.company_id and asked.run_id = own.id
      and asked.event_type = 'item.started' and asked.payload#>>'{prpEvent,payload,kind}' = 'dynamicToolCall'
      and asked.payload#>>'{prpEvent,itemId}' = ${receipt}->>'callId'
    join heartbeat_run_events entered on entered.company_id = own.company_id and entered.run_id = own.id
      and entered.event_type = 'item.started' and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
      and entered.payload#>>'{prpEvent,itemId}' = (${ack}->>'turnId') || ':input:' || ${input.commentId}::text
      and entered.seq < asked.seq
    where card.company_id = ${input.companyId}::uuid and card.id = ${input.cardId}::uuid and own.id = ${input.runId}::uuid
      and card.dismissed_at is null and (card.status = 'pending' or ${ANSWERED_CARD})
      and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation')
      and card.source_comment_id::text = ${input.commentId}::text
      and ${receipt}->>'operationId' = 'request_human_input' and ${receipt}#>>'{result,interaction,id}' = card.id::text
      and card.issue_id::text = coalesce(own.native_issue_id::text, own.issue_id::text, own.context_snapshot->>'issueId')
      and ${ack}->>'status' = 'acknowledged'
    limit 1`);
  return rows.length > 0;
}
