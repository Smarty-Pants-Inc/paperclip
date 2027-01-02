import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { queuedCommentIdsFromWakePayload, returnedWakeCardClose, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { currentControllerBootId } from "./controller-process-identity.js";
import { beganWithMore, beganWithMoreSql } from "./pending-steered-wake-release.js";
import { closedAgainSql, inSavedOrder, ownClosedCardId, runOpenedWith, unansweredHandedInputs, unansweredSteeredOpening } from "./conversation-owed-input.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { notifyQueuedRunDispatch } from "./run-dispatch-notifications.js";
import { answerStartsNoRun } from "./question-interaction-answers.js";
import { hasGovernedPayload } from "./issue-question-context.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";
import { foreignNativeFinalizationControllerHeld, nativeFinalizationControllerColumns } from "./native-runtime/live-native-finalization.js";

const record = (value: unknown): Record<string, unknown> => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {});

/** A database or an open transaction. */
type Tx = Pick<Db, "select" | "insert" | "update" | "execute">;

// Only an answered question answers what its turn asked. A confirmation's accept or reject is the person's decision, not an answer to
// the messages its turn read: it retires none of them.
const ANSWERED_CARD = sql`(card.kind = 'ask_user_questions' and card.status = 'answered')`;
// The person's answer is saved, but its delivery (question-response-delivery.ts) hasn't made a request for it yet. Until then the question goes on holding
// what it held: the answer's run carries it, and the end of every delivery settles it (settleHeldOnAnswer). Released now, it would start before the answer.
// A request that was refused or has failed is none: the delivery makes another. One that a person's Stop keeps is one (question-response-delivery.ts, heldByStop).
const standingRequest = (request: SQL) => sql`(${request}.status not in ('skipped', 'failed', 'cancelled') or (${request}.status = 'cancelled' and ${request}.payload ? 'heldByPersonStop'))`;
const ANSWER_ON_ITS_WAY = sql`(${ANSWERED_CARD} and exists (select 1 from issue_question_response_deliveries delivery where delivery.company_id = card.company_id
    and delivery.interaction_id = card.id and delivery.status in ('pending', 'delivering'))
  and not exists (select 1 from agent_wakeup_requests answer where answer.company_id = card.company_id and answer.idempotency_key = 'question-response:' || card.id::text
    and ${standingRequest(sql`answer`)}))`;

/**
 * `from ... where ...` for the run's own cards that took a person's input up. A card takes the input up only by the run's
 * own typed records:
 * - the card is this run's, made by this agent, and the run has the `item.started` event of the tool call that made it. For a
 *   card of `request_human_input` its receipt names that call (`callId`). A card that a script or a command of the run made
 *   through the API has no receipt: its call is one that had begun and hadn't ended when the card was saved, and the earliest of
 *   those counts. No message that came in after the card was saved had been read then;
 * - the card is in the run's own chat;
 * - the input is the run's wake message, or, while the card waits, any message that opened the run; or it is a steered message whose entry into the turn (its `userMessage`
 *   `item.started`, keyed to its acknowledgement) has a lower seq than that tool call: the model read it before it asked.
 *   An answered card takes up only the message it is bound to (`source_comment_id`); a card that still waits holds every
 *   such message, so no run starts for one before the card is answered or closed.
 * A dismissed card takes nothing up. `state` picks cards that still wait (`pending`), answered ones, or both. With `untilSent`, a card waits until its
 * answer is on its way to a run. With `askedAbout`, an answered card still names every message that the model had read before it asked.
 */
export function ownCardTakingUpSql(input: { companyId: SQL; runId: SQL; commentId: SQL; state: "pending" | "answered" | "either"; untilSent?: boolean; askedAbout?: boolean }): SQL {
  const waits = input.askedAbout ? sql`(card.status = 'pending' or ${ANSWERED_CARD})` : input.untilSent ? sql`(card.status = 'pending' or ${ANSWER_ON_ITS_WAY})` : sql`card.status = 'pending'`;
  const state = input.state === "pending" ? waits : input.state === "answered" ? ANSWERED_CARD : sql`(card.status = 'pending' or ${ANSWERED_CARD})`;
  const receipt = sql`own.result_json->'semanticToolReceipts'->(card.idempotency_key)`;
  return sql`from issue_thread_interactions card
    join heartbeat_runs own on own.company_id = card.company_id and own.id = card.source_run_id and own.agent_id = card.created_by_agent_id
    join lateral (select min(call.seq) as seq from heartbeat_run_events call
      where call.company_id = own.company_id and call.run_id = own.id and call.event_type = 'item.started'
        and case when ${receipt} is not null then ${receipt}->>'operationId' = 'request_human_input' and ${receipt}#>>'{result,interaction,id}' = card.id::text
            and call.payload#>>'{prpEvent,payload,kind}' = 'dynamicToolCall' and call.payload#>>'{prpEvent,itemId}' = ${receipt}->>'callId'
          else call.payload#>>'{prpEvent,payload,kind}' in ('dynamicToolCall', 'builtinToolCall', 'commandExecution', 'mcpToolCall')
            and not exists (select 1 from heartbeat_run_events ended where ended.company_id = own.company_id and ended.run_id = own.id
              and ended.event_type = 'item.completed' and ended.payload#>>'{prpEvent,itemId}' = call.payload#>>'{prpEvent,itemId}'
              and ended.created_at < card.created_at)
            -- It had begun by then. Its row can be saved a moment after the card's.
            and call.created_at <= card.created_at + interval '2 seconds' end) asked on asked.seq is not null
    where card.company_id = ${input.companyId} and own.id = ${input.runId} and card.dismissed_at is null
      and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation') and ${state}
      -- Only a card in the run's own chat.
      and card.issue_id::text = coalesce(own.native_issue_id::text, own.issue_id::text, own.context_snapshot->>'issueId')
      and (${input.commentId} = own.context_snapshot->>'wakeCommentId'
        or (${waits} and ${runOpenedWith(input.commentId, sql`own`)})
        or ((${waits} or card.source_comment_id::text = ${input.commentId}) and exists (select 1 from heartbeat_run_events entered
          where entered.company_id = own.company_id and entered.run_id = own.id and entered.event_type = 'item.started'
            and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
            and own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId})->>'status' = 'acknowledged'
            and entered.payload#>>'{prpEvent,itemId}' = (own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId})->>'turnId')
              || ':input:' || ${input.commentId}
            and entered.seq < asked.seq and (${receipt} is not null or entered.created_at <= card.created_at))))`;
}

/**
 * The run's own card that took the input up, an answered one first; null when none did. `covers`: the card is bound to the
 * input (its source message), so its answer retires it; any other input it holds goes to the answer's run, or comes back. The card's row is locked: every
 * close of a card writes that row, so a close and the run's end that would hold input on the card are ordered. A close
 * that commits first leaves the card closed here (the input is released as before); a hold that commits first is seen by
 * the close, which gives the input back (restoreHeldOnClosedCards).
 */
async function ownCardTakingUp(tx: Tx, companyId: string, runId: string, commentId: string, state: "pending" | "either" = "either") {
  const read = () => tx.execute(sql`select card.id::text as id, (card.status = 'pending' or ${ANSWER_ON_ITS_WAY}) as pending, card.status = 'answered' as answered,
      coalesce(card.source_comment_id::text = ${commentId}::text, false) as covers,
      card.payload, card.idempotency_key as "idempotencyKey", card.continuation_policy as "continuationPolicy"
    ${ownCardTakingUpSql({ companyId: sql`${companyId}::uuid`, runId: sql`${runId}::uuid`, commentId: sql`${commentId}::text`, state, untilSent: true })}
    order by pending, card.created_at, card.id for update of card`);
  // Once more if there is none: a query that waited for a card while its answer was being saved doesn't see that answer's delivery yet.
  let rows = await read();
  if (!rows.length) rows = await read();
  // Ours: an answered card whose answer starts no run brings nobody back to the input, so it takes nothing up.
  const row = (rows as unknown as Array<{ id: string; pending: boolean; answered: boolean; covers: boolean } & Parameters<typeof answerStartsNoRun>[0]>)
    .find(card => card.pending || !answerStartsNoRun(card));
  return row ? { id: row.id, pending: row.pending === true, covers: row.covers === true, settles: row.answered === true && row.covers === true } : null;
}

/** The run's own answered question about this input whose delivery was given up. */
async function ownCardGivenUp(tx: Tx, companyId: string, runId: string, commentId: string) {
  const card = await ownCardTakingUp(tx, companyId, runId, commentId);
  return card?.settles && (await tx.execute(sql`select 1 from issue_question_response_deliveries delivery where delivery.company_id = ${companyId}::uuid
    and delivery.interaction_id = ${card.id}::uuid and delivery.status = 'failed'`)).length ? card : null;
}

/** Whether the agent had read this message before it asked this question, which is answered by now. */
async function readBeforeQuestion(tx: Tx, companyId: string, runId: string, commentId: string, cardId: string) {
  return (await tx.execute(sql`select 1 ${ownCardTakingUpSql({ companyId: sql`${companyId}::uuid`, runId: sql`${runId}::uuid`, commentId: sql`${commentId}::text`,
    state: "answered", askedAbout: true })} and card.id = ${cardId}::uuid limit 1`)).length > 0;
}

/** The request that the person's answer to this question made, by whichever route, while it waits for its turn. */
async function waitingAnswer(tx: Tx, companyId: string, cardId: string) {
  const [waits] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'interactionId' = ${cardId}`,
    sql`${agentWakeupRequests.payload}->>'interactionStatus' = 'answered'`)).limit(1);
  return waits?.id ?? null;
}

/**
 * Whether this card, the run's own, took up this steered message (ownCardTakingUpSql, the steer arm). The card's answer then
 * carries the turn on: it stays bound to the message (`sourceCommentId`), but the message is not fresh input again, as the
 * model already read it and asked about it.
 */
export async function ownCardTookUpSteer(db: Pick<Db, "execute">, input: { companyId: string; runId: string; cardId: string; commentId: string }) {
  const rows = await db.execute(sql`select 1 as taken ${ownCardTakingUpSql({ companyId: sql`${input.companyId}::uuid`, runId: sql`${input.runId}::uuid`,
    commentId: sql`${input.commentId}::text`, state: "either" })}
    and card.id = ${input.cardId}::uuid and card.source_comment_id::text = ${input.commentId}::text
    and own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId}::text)->>'status' = 'acknowledged' limit 1`);
  return rows.length > 0;
}

/** Whether input a chat turn held on this card was given back for the card's close as it stands: not by a dismissal while it still waited. */
export async function heldInputRestoredForCard(db: Pick<Db, "execute">, scope: { companyId: string; cardId: string }) {
  const rows = await db.execute(sql`select 1 as restored from issue_thread_interactions card
    join heartbeat_runs own on own.company_id = card.company_id and own.id = card.source_run_id
    cross join lateral jsonb_each(case when jsonb_typeof(own.result_json->'cardHolds') = 'object' then own.result_json->'cardHolds' else '{}'::jsonb end) hold
    where card.company_id = ${scope.companyId}::uuid and card.id = ${scope.cardId}::uuid
      and hold.value->>'cardId' = card.id::text and own.result_json#>>array['cardHoldSettlements', hold.key, 'restored'] is not null
      and coalesce(own.result_json#>>array['cardHoldSettlements', hold.key, 'cardStatus'], card.status) = card.status limit 1`);
  return rows.length > 0;
}

/** Whether a card of the run's own that still waits holds this input (the chat waits on that card). */
export async function ownPendingCardHolds(db: Pick<Db, "execute">, companyId: string, runId: string, commentId: string) {
  const rows = await db.execute(sql`select 1 as held ${ownCardTakingUpSql({ companyId: sql`${companyId}::uuid`, runId: sql`${runId}::uuid`,
    commentId: sql`${commentId}::text`, state: "pending" })} limit 1`);
  return rows.length > 0;
}

/** Give the run's opening back as one normal deferred request (the run consumed its own wake). */
async function releaseOpening(tx: Tx, input: { companyId: string; agentId: string; runId: string; issueId: string; commentIds: string[]; userId: string;
  now: Date; extra?: Record<string, unknown> }) {
  const { issueId, commentIds } = input, commentId = commentIds.at(-1)!;
  const [wake] = await tx.insert(agentWakeupRequests).values({
    companyId: input.companyId, agentId: input.agentId, source: "on_demand", triggerDetail: "manual",
    reason: "issue_commented", status: "deferred_issue_execution", requestedAt: input.now,
    requestedByActorType: "user", requestedByActorId: input.userId, idempotencyKey: `conversation-comment:${commentId}`,
    payload: { issueId, commentId, steeredWakeReleasedFromRun: input.runId, ...input.extra, _paperclipWakeContext: {
      issueId, taskId: issueId, taskKey: issueId, source: "issue.comment", wakeReason: "issue_commented",
      commentId, wakeCommentId: commentId, wakeCommentIds: commentIds,
    } },
  }).returning({ id: agentWakeupRequests.id });
  await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake!.id });
  return wake!.id;
}

/** The one rule of place: a request with messages that came back stands where the person wrote the oldest of them, whatever closed their card. A text
 * that waited since must not pass them. It never moves back. An answer or a decision has a request of its own, which keeps its place: with `behind`, such a
 * request that still waits, they stand right behind it. */
async function standAtOldest(tx: Tx, companyId: string, wakeId: string, commentIds: string[], behind?: string | null) {
  if (behind) return void await tx.execute(sql`update agent_wakeup_requests wake set requested_at = answer.requested_at + interval '1 microsecond'
    from agent_wakeup_requests answer where answer.company_id = ${companyId}::uuid and answer.id = ${behind}::uuid
      and wake.company_id = ${companyId}::uuid and wake.id = ${wakeId}::uuid and wake.status = 'deferred_issue_execution'`);
  await tx.execute(sql`update agent_wakeup_requests wake set requested_at = first.at
    from (select min(message.created_at) as at from issue_comments message where message.company_id = ${companyId}::uuid
      and message.deleted_at is null and message.id::text = any(${sql.param(commentIds)}::text[])) first
    where wake.company_id = ${companyId}::uuid and wake.id = ${wakeId}::uuid and wake.status = 'deferred_issue_execution' and wake.requested_at > first.at`);
}

/** Give a steered message back to its own (ACK-cancelled) wake; null when that wake or the message is gone. */
export async function releaseSteer(tx: Tx, input: { companyId: string; runId: string; queueId: string; commentId: string; now: Date; extra?: Record<string, unknown> }) {
  const [wake] = await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.companyId))).for("update");
  if (!wake || (wake.status !== "cancelled" && wake.status !== "deferred_issue_execution")) return null;
  // The wake takes the message back, in order. A wake that still waits (a merged wake that kept an older message when this one was steered out of it) keeps its pending messages; a cancelled
  // wake's saved ids are stale (a Discard of the last one left empties it and keeps them), so it takes only the message this release owes. Either way the ids are rebuilt from the messages
  // that still exist: a deleted message is never put back, and the rest are in creation order.
  const wanted = [...new Set([...(wake.status === "deferred_issue_execution" ? queuedCommentIdsFromWakePayload(wake.payload) : []), input.commentId])];
  const live = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    inArray(issueComments.id, wanted), isNull(issueComments.deletedAt))).orderBy(issueComments.createdAt, issueComments.id);
  if (!live.some(row => row.id === input.commentId)) return null;
  // The steer that took the message in is over. Its reservation would refuse the person's edit or discard.
  const { [input.commentId]: _spent, ...queuedSteeringReservations } = record(record(wake.payload).queuedSteeringReservations);
  const payload = withQueuedCommentIdsInWakePayload({ ...record(wake.payload), queuedSteeringReservations, steeredWakeReleasedFromRun: input.runId, ...input.extra }, live.map(row => row.id));
  await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: input.now, payload,
  }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, input.companyId)));
  await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake.id });
  return wake.id;
}

/** Put these messages on a request that still waits, beside the ones it has, in the order the person sent them. Null when it waits no longer. */
async function addToWaitingWake(tx: Tx, input: { companyId: string; issueId: string; wakeId: string; commentIds: string[]; now: Date }) {
  const [into] = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.id, input.wakeId), eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))).for("update");
  if (!into) return null;
  const ids = await inSavedOrder(tx, input.companyId, input.issueId, [...queuedCommentIdsFromWakePayload(into.payload), ...input.commentIds]);
  await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(record(into.payload), ids), updatedAt: input.now })
    .where(and(eq(agentWakeupRequests.id, into.id), eq(agentWakeupRequests.companyId, input.companyId)));
  return into.id;
}

/**
 * These messages come back from this run, which had them from an earlier turn whose card held them. That turn's run still reads as the one that
 * received them, and a message that a run received is left out of every later one: it gave them back, too.
 */
async function markGivenBack(tx: Tx, companyId: string, run: { contextSnapshot: unknown; resultJson?: unknown }, given: Record<string, unknown>, now: Date) {
  const heldBy = (row: { contextSnapshot: unknown; resultJson?: unknown }) => [record(row.contextSnapshot).sourceRunId,
    ...Object.values(record(record(row.resultJson).cardHolds)).flatMap(hold => record(hold).fromRunIds ?? [])].filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const seen = new Set<string>(), next = heldBy(run);
  for (let id = next.pop(); id && Object.keys(given).length; id = next.pop()) {
    if (seen.has(id)) continue;
    seen.add(id);
    const [source] = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, companyId))).for("no key update");
    if (!source) continue;
    const result = record(source.resultJson), released = record(result.steeredWakeReleases), holds = record(result.cardHolds);
    const mine = Object.entries(given).filter(([commentId]) => holds[commentId] && !released[commentId]);
    if (mine.length) await tx.update(heartbeatRuns).set({ resultJson: { ...result, steeredWakeReleases: { ...released, ...Object.fromEntries(mine) } }, updatedAt: now })
      .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, companyId)));
    next.push(...heldBy(source));
  }
}

const HOLDING_KINDS = new Set(["ask_user_questions", "request_confirmation", "request_checkbox_confirmation"]);
const ANSWERED_STATUSES: Record<string, string[]> = { ask_user_questions: ["answered"], request_confirmation: ["accepted", "rejected"],
  request_checkbox_confirmation: ["accepted", "rejected"] };

/** Whether a card in this state gives back input a chat turn held on it: a run's own question closed with no answer, or a run's own
 * confirmation closed any way (accepted and rejected too: a decision is no answer to the messages its turn read). */
export function cardReturnsHeldInput(card: { kind: string; status: string; sourceRunId?: string | null; dismissedAt?: Date | string | null }) {
  if (!HOLDING_KINDS.has(card.kind) || !card.sourceRunId || (card.kind === "ask_user_questions" && card.status === "answered")) return false;
  return card.status !== "pending" || Boolean(card.dismissedAt);
}

/** Whether a card in this state can give back input a chat turn held on it: a run's own question or confirmation, closed with no answer.
 * Such a close has no outcome of its own for the agent, so the input given back is the agent's one wake for it. */
export function cardMayReturnHeldInput(card: { kind: string; status: string; sourceRunId?: string | null; dismissedAt?: Date | string | null }) {
  if (!HOLDING_KINDS.has(card.kind) || !card.sourceRunId || ANSWERED_STATUSES[card.kind]!.includes(card.status)) return false;
  return card.status !== "pending" || Boolean(card.dismissedAt);
}

/**
 * Whether the person's decision on a card goes with the messages that the card held: their request then carries the decision, and none is made for the
 * decision alone. That is a plain yes or no on a card that wants the agent woken for it. A card with an action or a document of its own keeps the
 * request that names them.
 */
export function decisionGoesWithHeldInput(card: { kind: string; status: string; continuationPolicy?: string | null; payload?: unknown }) {
  const payload = record(card.payload);
  return ["request_confirmation", "request_checkbox_confirmation"].includes(card.kind) && ["accepted", "rejected"].includes(card.status)
    && (card.continuationPolicy === "wake_assignee" || (card.continuationPolicy === "wake_assignee_on_accept" && card.status === "accepted"))
    && payload.target == null && !hasGovernedPayload(payload);
}

/**
 * Input that a turn's own card held (`cardHolds` on the run) comes back ONCE when that card has closed unanswered:
 * dismissed, cancelled, skipped, withdrawn or expired. Call it in the transaction that closes the card, and at every run end
 * of the chat. An answered card covers what it held: the answer's own wake carries it. A held input is not given back in a
 * chat that is gone or archived, in a new session (/new), or when the message is no longer owed (deleted, answered by a later
 * reply, or returned by a person's Stop). The source run's row lock, read again once taken, makes the restore once.
 * `mergeIntoWakeId` names a wake the same close already made for this chat: the held messages ride on it, not on a second wake.
 * Without one, everything a card held comes back on one wake (the first one given back), in order: one successor for one close.
 * A card that the agent itself closed gives nothing back while that run still works: its end does (`endingRun`), because the agent may ask
 * anew (holdOnQuestionAskedAnew). After a person's Stop of that run they come back at the end of the next one: nothing starts by itself.
 * Returns the comment ids given back. `wakes` takes the wakes that a close by the agent made, by the person they are for.
 */
export async function restoreHeldOnClosedCards(tx: Tx, scope: { companyId: string; issueId?: string; cardId?: string; now?: Date;
  mergeIntoWakeId?: string | null; answeredWithoutSuccessor?: boolean; behind?: string | null; endingRun?: { id: string; stopped: boolean }; wakes?: Map<string, string> }): Promise<string[]> {
  if (!scope.issueId && !scope.cardId) return [];
  const now = scope.now ?? new Date();
  const closed = await tx.execute(sql`select card.id::text as card_id, card.source_run_id::text as run_id, card.kind, card.status,
      ${closedAgainSql} as repeated,
      card.result->>'outcome' as outcome, card.resolved_by_user_id is not null as by_user, card.source_comment_id::text as source_comment_id,
      card.continuation_policy as "continuationPolicy", card.payload
    from issue_thread_interactions card
    where card.company_id = ${scope.companyId}::uuid
      and ${scope.cardId ? sql`card.id = ${scope.cardId}::uuid` : sql`card.issue_id = ${scope.issueId!}::uuid`}
      and card.source_run_id is not null
      and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation')
      and ${scope.answeredWithoutSuccessor ? sql`${ANSWERED_CARD}` : sql`not ${ANSWERED_CARD} and (card.status <> 'pending' or card.dismissed_at is not null)`}
      and not exists (select 1 from heartbeat_runs closer where closer.company_id = card.company_id and closer.id = card.resolved_by_run_id
        and closer.agent_id = card.created_by_agent_id and ${scope.endingRun ? sql`case when closer.id = ${scope.endingRun.id}::uuid then ${scope.endingRun.stopped}::boolean else closer.status = 'running' end`
          : sql`closer.status = 'running'`}
        and coalesce(closer.native_issue_id::text, closer.issue_id::text, closer.context_snapshot->>'issueId') = card.issue_id::text)
      -- A hold is written with the card's row locked (ownCardTakingUp), and every close writes that row first: a hold the
      -- close cannot see yet is never written (the run's end then finds the card closed and releases the input).
      and exists (select 1 from heartbeat_runs own cross join lateral jsonb_each(case when jsonb_typeof(own.result_json->'cardHolds') = 'object'
          then own.result_json->'cardHolds' else '{}'::jsonb end) hold
        where own.company_id = card.company_id and own.id = card.source_run_id
          and hold.value->>'cardId' = card.id::text and hold.value->'settled' is null
          and not coalesce(own.result_json->'cardHoldSettlements' ? hold.key, false))`) as unknown as Array<{ card_id: string; run_id: string;
    kind: string; status: string; repeated: boolean; outcome: string | null; by_user: boolean; source_comment_id: string | null; continuationPolicy: string | null; payload: unknown }>;
  const restored: string[] = [];
  const cardWake = new Map<string, { id: string; commentIds: string[] }>();
  for (const runId of [...new Set(closed.map(row => row.run_id))]) {
    const cardIds = new Set(closed.filter(row => row.run_id === runId).map(row => row.card_id));
    const [run] = await tx.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, resultJson: heartbeatRuns.resultJson,
      contextSnapshot: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, scope.companyId))).for("no key update");
    if (!run) continue;
    const result = record(run.resultJson);
    const holds = record(result.cardHolds);
    // The run's result as it ended is its record: a settlement is added in its own record, and no entry the run ended with changes.
    const settlements = { ...record(result.cardHoldSettlements) };
    const released = { ...record(result.steeredWakeReleases) };
    let changed = false;
    for (const [commentId, value] of Object.entries(holds)) {
      const hold = record(value);
      if (hold.settled || settlements[commentId] || typeof hold.cardId !== "string" || !cardIds.has(hold.cardId)) continue;
      const settle = (settled: Record<string, unknown>) => { settlements[commentId] = { ...settled, cardId: hold.cardId, at: now.toISOString() }; changed = true; };
      const card = closed.find(row => row.card_id === hold.cardId)!;
      if (card.repeated && hold.opening) { settle({ skipped: "already_returned" }); continue; }
      const issueId = typeof hold.issueId === "string" ? hold.issueId : null;
      const [chat] = issueId ? await tx.select({ hiddenAt: issues.hiddenAt, generation: issues.conversationSessionGeneration, agentId: issues.conversationAgentId })
        .from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, scope.companyId))) : [];
      if (!chat || chat.agentId !== run.agentId || chat.hiddenAt) { settle({ skipped: "chat_closed" }); continue; }
      if (hold.generation != null && String(hold.generation) !== String(chat.generation)) { settle({ skipped: "new_session" }); continue; }
      // A reply since then answered it, a person's Stop returned it, or it was deleted: it is not sent again.
      if ((await unansweredHandedInputs(tx, scope.companyId, issueId!, [commentId])).length === 0) { settle({ skipped: "not_owed" }); continue; }
      const extra = { restoredFromCard: hold.cardId };
      let wakeId: string | null = null;
      const mergeInto = scope.mergeIntoWakeId ?? cardWake.get(hold.cardId)?.id ?? null;
      if (mergeInto) {
        const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
          eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt)));
        // In the order the person sent them: the run's record of held input is a JSON object, whose keys are not in that order.
        if (message) wakeId = await addToWaitingWake(tx, { companyId: scope.companyId, issueId: issueId!, wakeId: mergeInto, commentIds: [commentId], now });
      }
      if (!wakeId && record(hold.opening).userId) {
        const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
          eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt)));
        if (message) wakeId = await releaseOpening(tx, { companyId: scope.companyId, agentId: run.agentId, runId: run.id, issueId: issueId!,
          commentIds: [commentId], userId: String(record(hold.opening).userId), now, extra });
      } else if (!wakeId && typeof hold.queueId === "string") {
        wakeId = await releaseSteer(tx, { companyId: scope.companyId, runId: run.id, queueId: hold.queueId, commentId, now, extra });
      }
      if (!wakeId) { settle({ skipped: "input_gone" }); continue; }
      const group = cardWake.get(hold.cardId) ?? { id: wakeId, commentIds: [] };
      group.commentIds.push(commentId);
      cardWake.set(hold.cardId, group);
      // The card's state the input came back for: a dismissal's (the card still pending) is not a later close's.
      settle({ restored: wakeId, cardStatus: card.status });
      if (!released[commentId]) released[commentId] = { wakeId, at: now.toISOString(), card: hold.cardId };
      restored.push(commentId);
    }
    if (changed) {
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, cardHoldSettlements: settlements, steeredWakeReleases: released }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, scope.companyId)));
      await markGivenBack(tx, scope.companyId, run, Object.fromEntries(restored.filter(id => holds[id]).map(id => [id, released[id]])), now);
    }
  }
  // A person's cancel or withdrawal woke the agent with the card's own close, which the native run presents as the typed close (its id, kind and
  // status, bound to its message). The held messages' wake is the agent's one wake for that close, so it carries the same close, marked as that
  // wake was (`mutation: "interaction"`, and in the context for a question card, as run preparation marks it): a wake not so marked loses the
  // close when it becomes a run (wake-queue/domain/context.ts).
  for (const [cardId, { id: wakeId, commentIds }] of cardWake) {
    const card = closed.find(row => row.card_id === cardId);
    // Once all are on it: the run's record of held input is a JSON object, whose keys are in no order of theirs. A decision that goes with them keeps its own place.
    if (card?.by_user && decisionGoesWithHeldInput(card)) await tx.execute(sql`update agent_wakeup_requests wake set requested_at = decided.resolved_at
      from issue_thread_interactions decided where decided.company_id = ${scope.companyId}::uuid and decided.id = ${cardId}::uuid and decided.resolved_at is not null
        and wake.company_id = ${scope.companyId}::uuid and wake.id = ${wakeId}::uuid and wake.status = 'deferred_issue_execution'`);
    else await standAtOldest(tx, scope.companyId, wakeId, commentIds, scope.behind);
    if (scope.wakes && card && !card.by_user) {
      const [wake] = await tx.select({ userId: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, scope.companyId)));
      if (wake?.userId && !scope.wakes.has(wake.userId)) scope.wakes.set(wake.userId, wakeId);
    }
    if (!card || !card.by_user || (!decisionGoesWithHeldInput(card) && (card.status !== "cancelled" || card.outcome === "skipped"))) continue;
    const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, scope.companyId))).for("update");
    if (!wake) continue;
    const close = { interactionId: cardId, interactionKind: card.kind, interactionStatus: card.status, sourceCommentId: card.source_comment_id,
      sourceRunId: card.run_id };
    const payload = record(wake.payload);
    await tx.update(agentWakeupRequests).set({ updatedAt: now, payload: { ...payload, ...close, mutation: "interaction",
      _paperclipWakeContext: { ...record(payload._paperclipWakeContext), ...close,
        ...(card.kind === "ask_user_questions" ? { mutation: "interaction" } : {}) } } })
      .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, scope.companyId)));
  }
  return restored;
}

/**
 * This run withdrew a card that held input of an earlier turn, and put up another one that still waits: the agent had read that input, and asks
 * anew. The new card holds it from now on, so no turn starts for it before the person answers.
 */
async function holdOnQuestionAskedAnew(tx: Tx, run: { id: string; companyId: string; agentId: string }, issueId: string, now: Date) {
  const cards = and(eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.createdByAgentId, run.agentId),
    inArray(issueThreadInteractions.kind, [...HOLDING_KINDS]));
  const withdrawn = await tx.select({ id: issueThreadInteractions.id, runId: issueThreadInteractions.sourceRunId }).from(issueThreadInteractions)
    .where(and(cards, eq(issueThreadInteractions.status, "cancelled"), eq(issueThreadInteractions.resolvedByRunId, run.id)));
  if (!withdrawn.some(card => card.runId && card.runId !== run.id)) return;
  const [asked] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(cards, eq(issueThreadInteractions.sourceRunId, run.id),
    eq(issueThreadInteractions.status, "pending"), isNull(issueThreadInteractions.dismissedAt))).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(1).for("update");
  if (!asked) return;
  const moved: Record<string, unknown> = {};
  for (const runId of new Set(withdrawn.map(card => card.runId))) {
    if (!runId || runId === run.id) continue;
    const [source] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, run.companyId))).for("no key update");
    const result = record(source?.resultJson), settlements = { ...record(result.cardHoldSettlements) };
    const holds = Object.entries(record(result.cardHolds)).filter(([commentId, value]) => !record(value).settled && !settlements[commentId]
      && withdrawn.some(card => card.runId === runId && card.id === record(value).cardId));
    if (!holds.length) continue;
    for (const [commentId, value] of holds) {
      const { fromRunIds } = record(value);
      moved[commentId] = { ...record(value), cardId: asked.id, covers: false, at: now.toISOString(), fromRunIds: [...(Array.isArray(fromRunIds) ? fromRunIds : []), runId] };
      settlements[commentId] = { movedTo: asked.id, cardId: record(value).cardId, at: now.toISOString() };
    }
    await tx.update(heartbeatRuns).set({ resultJson: { ...result, cardHoldSettlements: settlements }, updatedAt: now })
      .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, run.companyId)));
  }
  if (!Object.keys(moved).length) return;
  const [own] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
  const result = record(own?.resultJson);
  await tx.update(heartbeatRuns).set({ resultJson: { ...result, cardHolds: { ...moved, ...record(result.cardHolds) } }, updatedAt: now })
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
}

/**
 * The answer to a question of this run that came while its turn went on, and still waits for a turn. The turn fell before its reply: only a reply answers
 * what the person wrote, so their messages go with that answer.
 */
async function answerWaitingAfterFall(tx: Tx, run: { id: string; companyId: string; agentId: string; status: string }) {
  if (!["failed", "timed_out", "interrupted"].includes(run.status)) return null;
  const [wake] = await tx.select({ id: agentWakeupRequests.id, userId: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests)
    .innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.companyId, agentWakeupRequests.companyId), eq(issueThreadInteractions.sourceRunId, run.id),
      eq(issueThreadInteractions.createdByAgentId, run.agentId), eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"),
      sql`${agentWakeupRequests.idempotencyKey} = 'question-response:' || ${issueThreadInteractions.id}::text`))
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      eq(agentWakeupRequests.requestedByActorType, "user"))).orderBy(issueThreadInteractions.createdAt, issueThreadInteractions.id).limit(1);
  return wake?.userId ? { id: wake.id, userId: wake.userId } : null;
}

/**
 * When the messages leave the wake that gave them back after their card was cancelled or withdrawn by another way than a run (a Send now
 * moves them to a new run; a person's Stop gives them back to the person), the card's close that wake carried gets its own wake: shaped and
 * keyed as the serving release's close wake (`interaction:<card>:cancelled`), so it is saved once, requested now by the wake's person, and
 * deferred behind whatever run holds the chat. Call it in the transaction that moves the messages, before they leave.
 */
export async function saveReturnedCardClose(tx: Db, wake: { companyId: string; agentId: string; requestedByActorId: string | null; payload: unknown },
  source: string) {
  const payload = record(wake.payload);
  const close = returnedWakeCardClose(payload);
  const issueId = typeof payload.issueId === "string" ? payload.issueId : null;
  if (!close || !issueId || !wake.requestedByActorId) return false;
  const key = `interaction:${String(close.interactionId)}:cancelled`;
  const [saved] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
    eq(agentWakeupRequests.idempotencyKey, key))).limit(1);
  if (saved) return true;
  await tx.insert(agentWakeupRequests).values({ companyId: wake.companyId, agentId: wake.agentId, source: "automation", triggerDetail: "system",
    reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: wake.requestedByActorId,
    idempotencyKey: key,
    payload: { issueId, interactionId: close.interactionId, interactionKind: close.interactionKind, interactionStatus: close.interactionStatus,
      sourceCommentId: close.sourceCommentId, sourceRunId: close.sourceRunId, mutation: "interaction",
      _paperclipWakeContext: { ...close, issueId, taskId: issueId, wakeReason: "issue_commented", source } } });
  return true;
}

/**
 * The input a question's own turn held on it that the question was not bound to (`covers: false`), still owed: when the person
 * answers, the answer's run carries it (`carriedQuestionCommentIds`). The model read it in the same session, so it is input that run
 * received, not new input presented again.
 */
export async function heldInputCarriedByAnswer(db: Pick<Db, "select">, input: { companyId: string; cardId: string; runId: string }) {
  const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
  const settlements = record(record(run?.resultJson).cardHoldSettlements);
  const held = Object.entries(record(record(run?.resultJson).cardHolds)).map(([commentId, value]) => ({ commentId, hold: record(value) }))
    .filter(({ commentId, hold }) => hold.cardId === input.cardId && !hold.settled && !settlements[commentId] && hold.covers === false
      && typeof hold.issueId === "string");
  if (held.length === 0) return [];
  return unansweredHandedInputs(db, input.companyId, String(held[0]!.hold.issueId), held.map(row => row.commentId));
}

/** Whether the card's own turn still holds input on it (no settlement yet). */
export async function cardHoldsUnsettledInput(db: Pick<Db, "select">, input: { companyId: string; cardId: string; runId: string }) {
  const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
  const settlements = record(record(run?.resultJson).cardHoldSettlements);
  return Object.entries(record(record(run?.resultJson).cardHolds))
    .some(([commentId, value]) => record(value).cardId === input.cardId && !record(value).settled && !settlements[commentId]);
}

/**
 * Settles what a turn held on its own question once the answer is delivered, in the delivery's transaction. With the answer's wake
 * (`wakeKey`), the input the card is bound to is covered by it and the rest is carried on it (heldInputCarriedByAnswer). With no such
 * wake (the answer went to a live run, or could not be delivered), what it held comes back once, but not what the question was about, unless something joined the turn. So does what was held too late for the answer's wake
 * to carry it, as the turn ended just while that was made: right behind the answer. Returns the comment ids given back.
 */
export async function settleHeldOnAnswer(tx: Tx, input: { companyId: string; cardId: string; runId: string; wakeKey: string | null; now?: Date }) {
  const now = input.now ?? new Date();
  const giveBack = (behind?: string | null) => restoreHeldOnClosedCards(tx, { companyId: input.companyId, cardId: input.cardId, now, answeredWithoutSuccessor: true, behind });
  // The run's row first: its end may be writing the hold at this moment.
  const [run] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("no key update");
  const result = record(run?.resultJson);
  const settlements = { ...record(result.cardHoldSettlements) };
  const saveSettlements = () => tx.update(heartbeatRuns).set({ resultJson: { ...result, cardHoldSettlements: settlements }, updatedAt: now })
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
  if (!input.wakeKey) {
    // The saved answer settles what the question was about, as at the turn's end (releaseUncoveredSteeredWakes): a hanging worker may still send it.
    const joined = Object.values(record(result.queuedSteeringAcknowledgements)).some(ack => record(ack).status === "acknowledged");
    const settled = joined ? [] : Object.entries(record(result.cardHolds)).filter(([commentId, value]) => {
      const hold = record(value);
      return hold.cardId === input.cardId && hold.covers === true && !hold.settled && !settlements[commentId];
    });
    for (const [commentId] of settled) settlements[commentId] = { covered: "saved_answer", cardId: input.cardId, at: now.toISOString() };
    if (settled.length) await saveSettlements();
    return giveBack();
  }
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.idempotencyKey, input.wakeKey), standingRequest(sql`${agentWakeupRequests}`)))
    .orderBy(desc(agentWakeupRequests.createdAt)).limit(1);
  const named = record(wake?.payload).carriedQuestionCommentIds;
  const carried = Array.isArray(named) ? named.filter((id): id is string => typeof id === "string") : [];
  let changed = false, tooLate = false;
  for (const [commentId, value] of Object.entries(record(result.cardHolds))) {
    const hold = record(value);
    if (hold.cardId !== input.cardId || hold.settled || settlements[commentId]) continue;
    if (hold.covers === false && !carried.includes(commentId)
      && (await unansweredHandedInputs(tx, input.companyId, String(hold.issueId), [commentId])).length) { tooLate = true; continue; }
    const settled = hold.covers === false ? (carried.includes(commentId) ? { carried: input.wakeKey } : { skipped: "not_owed" }) : { covered: input.wakeKey };
    settlements[commentId] = { ...settled, cardId: input.cardId, at: now.toISOString() };
    changed = true;
  }
  if (changed) await saveSettlements();
  return tooLate ? giveBack(await waitingAnswer(tx, input.companyId, input.cardId)) : [];
}

/** A server that ended a chat's turn has this long to write the reply down. After it another one settles the turn without it. */
const CHAT_REPLY_DUE_MS = 60_000;

/**
 * Until when the reply of an ended chat turn is still due, or null. The run reads as ended before its reply stands in the chat, and only the reply says
 * which messages it answers: whoever released them in between would give them all to the agent again.
 */
export async function chatReplyDueUntil(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<number | null> {
  const [row] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.conversationAgentId, heartbeatRuns.agentId),
      sql`${issues.id}::text = ${heartbeatRuns.contextSnapshot}->>'issueId'`))
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.status, "succeeded"), sql`${heartbeatRuns.resultJson}->'presentationDecision' is null`,
      // Only messages that went into the turn can be given back.
      sql`coalesce(${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements', '{}'::jsonb) <> '{}'::jsonb`));
  const until = row?.finishedAt ? row.finishedAt.getTime() + CHAT_REPLY_DUE_MS : 0;
  return until > Date.now() ? until : null;
}

/**
 * Whether a chat turn with joined messages has ended well while its own server is still saving the answer: no decision about the answer is recorded
 * yet, and that server lives. "Not saved yet" is not "not answered": until then nobody else judges the joined messages. A server that is gone saves
 * nothing any more. The ten minutes only keep a server that lives on, but lost this turn's end, from holding the chat for good.
 */
export async function answerStillBeingSaved(db: Db, input: { companyId: string; runId: string }) {
  const [turn] = await db.select(nativeFinalizationControllerColumns).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      // A turn that failed or was cancelled can still save a usable answer in the seconds after its end. A person's Stop owes none.
      sql`(${heartbeatRuns.status} = 'succeeded' or (${heartbeatRuns.status} in ('failed', 'cancelled')
        and ${heartbeatRuns.finishedAt} > now() - interval '10 seconds' and ${heartbeatRuns.resultJson}->'personStop' is null))`,
      // A cancelled turn whose first start arrived after its owner released the chat
      // had no reply in flight at settlement. Do not wait for that owner to save one.
      sql`(${heartbeatRuns.status} <> 'cancelled' or ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds'->0 is null
        or ${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements'
        or exists (select 1 from issues owner where owner.company_id = ${heartbeatRuns.companyId}
          and owner.id = ${heartbeatRuns.nativeIssueId} and owner.execution_run_id = ${heartbeatRuns.id})
        or exists (select 1 from heartbeat_run_events earlier where earlier.company_id = ${heartbeatRuns.companyId}
          and earlier.run_id = ${heartbeatRuns.id} and (earlier.event_type = 'item.completed'
            or (earlier.event_type in ('turn.accepted', 'turn.started') and earlier.created_at <= ${heartbeatRuns.finishedAt}))))`,
      sql`${heartbeatRuns.finishedAt} > now() - interval '10 minutes'`, sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' is not null`,
      sql`(${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements' or ${beganWithMoreSql})`,
      sql`${heartbeatRuns.resultJson}->'presentationDecision' is null`));
  return Boolean(turn) && (turn!.controllerBootId === currentControllerBootId() || await foreignNativeFinalizationControllerHeld(turn!));
}

/**
 * A person's message steered into a running chat turn is acknowledged by the provider, and the ACK cancels the message's own wake (queued-comment-board-postgres.ts: nothing else
 * owns it any more, the live turn does). The turn owns it only until the run ends: when the run ends without a reply that COVERS the message, the message would be left with no reply
 * and no wake.
 *
 * An exact reply receipt or a presented final must name the message. A progress note is never an answer.
 *
 * For each acknowledged message that is not covered, its cancelled wake is released ONCE: the wake goes back to `deferred_issue_execution` and the release drain that follows the run's end
 * promotes it as any deferred wake, in the kept conversation (the next run reads the session, including the cut turn's tool results). The run records the release
 * (`steeredWakeReleases`), so a second end of the same run releases nothing. Everything of one person that a run gives back stands on ONE wake, the message that opened the run
 * with it, in the order it was sent: the agent had it all in one turn, and answers it in one again.
 *
 * Input that the turn's own card took up is not released: an answered card covers it, and a card that still waits holds it
 * (`cardHolds`) until it is answered or closes unanswered (restoreHeldOnClosedCards). Returns the comment ids released or restored.
 */
export async function releaseUncoveredSteeredWakes(db: Db, input: { companyId: string; runId: string; now?: Date }): Promise<string[]> {
  const now = input.now ?? new Date();
  return db.transaction(async tx => {
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
      noted: sql<boolean>`${heartbeatRuns.resultJson} ? 'steeredWakeReleasePending'`,
      contextSnapshot: heartbeatRuns.contextSnapshot, personStop: sql<unknown>`${heartbeatRuns.resultJson}#>'{personStop,requestedAt}'` })
      // NO KEY UPDATE, the lock an update of this row takes: it orders this run's ends and closes, and lets a card's answer, which holds the card,
      // still insert rows that point at this run (their key check takes KEY SHARE). FOR UPDATE would wait on that answer while it waits on us.
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("no key update");
    if (!run) return [];
    if (run.noted) {
      // A blocked wake must not occupy the recovery worker indefinitely. Keep a shorter site timeout.
      await tx.execute(sql`select set_config('lock_timeout', '500ms', true)
        where current_setting('lock_timeout')::interval not between interval '1 ms' and interval '500 ms'`);
      // Invisible until this entire transaction commits, including the no-op paths (Stop, already
      // answered, deleted). A failed attempt rolls back the removal along with all its wake writes.
      await notifyQueuedRunDispatch(tx, { companyId: run.companyId, agentId: run.agentId });
      await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'steeredWakeReleasePending'` })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    const context = record(run.contextSnapshot);
    const chatId = typeof context.issueId === "string" ? context.issueId : null;
    // Input an earlier turn of this chat held on its own card comes back once if that card has since closed unanswered.
    const wakes = new Map<string, string>();
    if (chatId) await holdOnQuestionAskedAnew(tx, run, chatId, now);
    const restored = chatId ? await restoreHeldOnClosedCards(tx, { companyId: input.companyId, issueId: chatId, now,
      endingRun: { id: run.id, stopped: typeof run.personStop === "string" }, wakes }) : [];
    const [current] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    const result = record(current?.resultJson);
    if (typeof record(result.personStop).requestedAt === "string") return restored;
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        turnId: typeof ack.turnId === "string" && ack.turnId.length > 0 ? ack.turnId : null,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    if (acknowledgements.length === 0 && !beganWithMore(context)) return restored;
    const released = record(result.steeredWakeReleases);
    const holds = record(result.cardHolds);
    const generation = context.conversationSessionGeneration ?? null;
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    let held = false;
    const answer = await answerWaitingAfterFall(tx, run);
    if (answer) wakes.set(answer.userId, answer.id);
    // The opening wake was consumed by this run, not cancelled by the steer. Retain its history and
    // create one normal deferred request for the still-owed openings under the same run lock.
    // While the turn's own card still waits (ownCardTakingUpSql), they wait on it instead: no run starts before the person
    // answers, the answer's wake carries the turn on, and they come back once if that card closes unanswered (restoreHeldOnClosedCards).
    const opening = await unansweredSteeredOpening(tx, input.companyId, run.id);
    const returned: string[] = [], answered: string[] = [];
    let behindAnswer: string | null = null, answeredCard: string | null = null;
    for (const commentId of opening?.commentIds ?? []) {
      if (released[commentId] || holds[commentId]) continue;
      const card = await ownCardTakingUp(tx, input.companyId, run.id, commentId, "pending");
      // What the question was about is settled by its saved answer, even if that is sent late or given up: a hanging worker may still send it. If something
      // joined the turn, an opening comes back all the same.
      if (!acknowledgements.length && (card ?? await ownCardGivenUp(tx, input.companyId, run.id, commentId))?.settles) continue;
      // The card may have closed while we waited for its row: read it again, also for what comes back anyway. Without its name the brake would miss this return.
      if (!card) opening!.closedCardId ??= await ownClosedCardId(tx, input.companyId, run.id);
      if (card) {
        holds[commentId] = { cardId: card.id, covers: card.covers, issueId: opening!.issueId, generation, at: now.toISOString(),
          opening: { userId: opening!.userId } };
        held = true;
      } else if (!opening!.comesBack && (opening!.broke || !opening!.closedCardId)) continue;
      else {
        // Its card is answered, and the answer still waits for its turn: it goes first. What that reply leaves open comes right behind it.
        const own = answer ? null : await ownCardTakingUp(tx, input.companyId, run.id, commentId), waits = own && await waitingAnswer(tx, input.companyId, own.id);
        if (waits) { behindAnswer = waits; answeredCard = own!.id; answered.push(commentId); } else returned.push(commentId);
      }
    }
    // What it began with stays together, behind that answer. So does what joined it before the
    // question and the answer doesn't settle (below). What the agent read only after it had asked keeps its own place.
    if (answered.length) answered.splice(0, answered.length, ...await inSavedOrder(tx, input.companyId, chatId ?? "", [...returned.splice(0), ...answered]));
    const extra = returned.length && opening!.closedCardId ? { restoredFromCard: opening!.closedCardId } : undefined, onWake = new Map<string, string[]>();
    const steers: Array<{ commentId: string; issueId: string; queueId: string; userId: string }> = [];
    for (const ack of acknowledgements) {
      if (released[ack.commentId] || holds[ack.commentId] || !ack.queueId || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      if (replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId))) continue;
      const [message] = await tx.select({ id: issueComments.id, issueId: issueComments.issueId, userId: issueComments.authorUserId }).from(issueComments)
        .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId), eq(issues.conversationAgentId, run.agentId)))
        .where(and(
        eq(issueComments.id, ack.commentId), eq(issueComments.companyId, input.companyId), isNull(issueComments.deletedAt),
        sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId)));
      if (!message) continue;
      const covered = await tx.execute(sql`select ${steeredReplyCoversSql({ companyId: sql`${input.companyId}::uuid`, issueId: sql`${message.issueId}::uuid`, runId: sql`${run.id}::uuid`,
        agentId: sql`${run.agentId}::uuid`, commentId: sql`${ack.commentId}::text`, ackAt: sql`${ack.acknowledgedAt.toISOString()}::timestamptz` })} as covered`);
      if (covered[0]?.covered === true) continue;
      // A later answer or Stop retires the original debt too. Check even if a competing pass
      // already cleared the note while we waited for the run lock.
      if (generation != null && chatId && !(await unansweredHandedInputs(tx, input.companyId, chatId, [ack.commentId])).length) continue;
      // The run's own card was asked after the model read this message (ownCardTakingUpSql). An answered card took the
      // message up, and its answer is the reply (as for a first-turn join, queued-comment-delivery.ts firstTurnJoinAnsweredSql):
      // sent again, it would be done twice. A card that still waits holds the message: no run starts for it before the
      // person answers, and it comes back once if the card closes unanswered. A card with no recorded tool call (made before
      // calls were recorded) takes up nothing: the message gets its wake back, as before.
      const card = ack.turnId ? await ownCardTakingUp(tx, input.companyId, run.id, ack.commentId) : null;
      if (card && (!card.pending || card.settles) && !answer) continue;
      if (card?.pending) {
        holds[ack.commentId] = { cardId: card.id, covers: card.covers, issueId: message.issueId, generation, queueId: ack.queueId, at: now.toISOString() };
        held = true;
        continue;
      }
      steers.push({ commentId: ack.commentId, issueId: message.issueId, queueId: ack.queueId, userId: message.userId! });
    }
    // The first steered message's own wake has its place in the queue. It carries the others of this person, and their opening. What the agent let go
    // of with a card that it withdrew goes ahead of them, and they go with it.
    const order = await inSavedOrder(tx, input.companyId, chatId ?? "", steers.map(steer => steer.commentId));
    steers.sort((a, b) => order.indexOf(a.commentId) - order.indexOf(b.commentId));
    let behindWake: string | null = null;
    if (answered.length) {
      const wakeId = behindWake = await releaseOpening(tx, { companyId: input.companyId, agentId: run.agentId, runId: run.id, issueId: opening!.issueId, commentIds: answered, userId: opening!.userId, now });
      await standAtOldest(tx, input.companyId, wakeId, answered, behindAnswer);
      for (const commentId of answered) released[commentId] = { wakeId, at: now.toISOString() };
      done.push(...answered);
    }
    for (const { commentId, issueId, queueId, userId } of steers) {
      const [own] = await tx.select({ key: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, queueId), eq(agentWakeupRequests.companyId, input.companyId)));
      // A channel's receipt is admitted again by the channel itself, with only its own message (findExistingDeferredWake).
      const alone = own?.key?.startsWith("chat-inbound:") === true, 
        behind = !alone && behindWake && userId === opening?.userId && await readBeforeQuestion(tx, input.companyId, run.id, commentId, answeredCard!) ? behindWake : null,
        together = alone ? undefined : behind ?? wakes.get(userId);
      const wakeId = together ? await addToWaitingWake(tx, { companyId: input.companyId, issueId, wakeId: together, commentIds: [commentId], now })
        : await releaseSteer(tx, { companyId: input.companyId, runId: run.id, queueId, commentId, now, ...(!alone && userId === opening?.userId && { extra }) });
      if (!wakeId) continue;
      if (!alone && !behind) { wakes.set(userId, wakeId); onWake.set(wakeId, [...(onWake.get(wakeId) ?? []), commentId]); }
      released[commentId] = { wakeId, at: now.toISOString() };
      done.push(commentId);
    }
    if (opening && returned.length) {
      const { issueId, userId } = opening!, together = wakes.get(userId);
      const wakeId = together ? await addToWaitingWake(tx, { companyId: input.companyId, issueId, wakeId: together, commentIds: returned, now })
        : await releaseOpening(tx, { companyId: input.companyId, agentId: run.agentId, runId: run.id, issueId, commentIds: returned, userId, now, extra });
      if (wakeId) onWake.set(wakeId, [...(onWake.get(wakeId) ?? []), ...returned]);
      for (const commentId of returned) released[commentId] = { wakeId, at: now.toISOString() };
      done.push(...returned);
    }
    for (const [wakeId, ids] of onWake) if (wakeId !== answer?.id) await standAtOldest(tx, input.companyId, wakeId, ids);
    await markGivenBack(tx, input.companyId, run, Object.fromEntries(done.map(id => [id, released[id]])), now);
    if (done.length > 0 || held) {
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, steeredWakeReleases: released, ...(held ? { cardHolds: holds } : {}) }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    return [...restored, ...await inSavedOrder(tx, input.companyId, chatId ?? "", done)];
  });
}
