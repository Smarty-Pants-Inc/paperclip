import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { HANDED_ON_FOR, KEPT_FOR_NEXT_HOLDER, queuedCommentIdsFromWakePayload, returnedWakeCardClose, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "./controller-process-identity.js";
import { closedAgainSql, inSavedOrder, ownClosedCardId, unansweredHandedInputs, unansweredSteeredOpening, runnableChatWake } from "./conversation-owed-input.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { beganWithMoreSql, noteSteeredWakeRelease } from "./pending-steered-wake-release.js";
import { notifyQueuedRunDispatch } from "./run-dispatch-notifications.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
import { isRunCutByPause } from "./governance-pause-stop.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { answerStartsNoRun } from "./question-interaction-answers.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";
import { foreignNativeFinalizationControllerHeld, nativeFinalizationControllerColumns } from "./native-runtime/live-native-finalization.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { isCanonicalUuid } from "../database-id-filter.js";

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
 * - the card is this run's, made by this agent through `request_human_input`, and its receipt names the tool call
 *   (`callId`); the run has that call's `dynamicToolCall` `item.started` event;
 * - the card is in the run's own chat;
 * - the input is the run's opening; or it is a steered message whose entry into the turn (its `userMessage`
 *   `item.started`, keyed to its acknowledgement) has a lower seq than that tool call: the model read it before it asked.
 *   An answered card takes up only the message it is bound to (`source_comment_id`); a card that still waits holds every
 *   such message, so no run starts for one before the card is answered or closed.
 * A dismissed card takes nothing up. `state` picks cards that still wait (`pending`), answered ones, or both. With `untilSent`, a card waits until its
 * answer is on its way to a run.
 */
export function ownCardTakingUpSql(input: { companyId: SQL; runId: SQL; commentId: SQL; state: "pending" | "answered" | "either"; untilSent?: boolean }): SQL {
  const waits = input.untilSent ? sql`(card.status = 'pending' or ${ANSWER_ON_ITS_WAY})` : sql`card.status = 'pending'`;
  const state = input.state === "pending" ? waits : input.state === "answered" ? ANSWERED_CARD : sql`(card.status = 'pending' or ${ANSWERED_CARD})`;
  const receipt = sql`own.result_json->'semanticToolReceipts'->(card.idempotency_key)`;
  return sql`from issue_thread_interactions card
    join heartbeat_runs own on own.company_id = card.company_id and own.id = card.source_run_id and own.agent_id = card.created_by_agent_id
    join heartbeat_run_events asked on asked.company_id = own.company_id and asked.run_id = own.id and asked.event_type = 'item.started'
      and asked.payload#>>'{prpEvent,payload,kind}' = 'dynamicToolCall' and asked.payload#>>'{prpEvent,itemId}' = ${receipt}->>'callId'
    where card.company_id = ${input.companyId} and own.id = ${input.runId} and card.dismissed_at is null
      and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation') and ${state}
      and ${receipt}->>'operationId' = 'request_human_input' and ${receipt}#>>'{result,interaction,id}' = card.id::text
      -- Only a card in the run's own chat.
      and card.issue_id::text = coalesce(own.native_issue_id::text, own.issue_id::text, own.context_snapshot->>'issueId')
      and (${input.commentId} = own.context_snapshot->>'wakeCommentId'
        or (${waits} and (own.context_snapshot->'wakeCommentIds' ? (${input.commentId})::text
          or own.context_snapshot->'carriedQuestionCommentIds' ? (${input.commentId})::text))
        or ((${waits} or card.source_comment_id::text = ${input.commentId}) and exists (select 1 from heartbeat_run_events entered
          where entered.company_id = own.company_id and entered.run_id = own.id and entered.event_type = 'item.started'
            and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
            and own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId})->>'status' = 'acknowledged'
            and entered.payload#>>'{prpEvent,itemId}' = (own.result_json->'queuedSteeringAcknowledgements'->(${input.commentId})->>'turnId')
              || ':input:' || ${input.commentId}
            and entered.seq < asked.seq)))`;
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
async function releaseOpening(tx: Tx, input: { companyId: string; agentId: string; runId: string; issueId: string; commentId: string; userId: string;
  now: Date; extra?: Record<string, unknown> }) {
  const { issueId, commentId } = input;
  const [wake] = await tx.insert(agentWakeupRequests).values({
    companyId: input.companyId, agentId: input.agentId, source: "on_demand", triggerDetail: "manual",
    reason: "issue_commented", status: "deferred_issue_execution", requestedAt: input.now,
    requestedByActorType: "user", requestedByActorId: input.userId, idempotencyKey: `conversation-comment:${commentId}`,
    payload: { issueId, commentId, steeredWakeReleasedFromRun: input.runId, ...input.extra, _paperclipWakeContext: {
      issueId, taskId: issueId, taskKey: issueId, source: "issue.comment", wakeReason: "issue_commented",
      commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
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
export async function releaseSteer(tx: Tx, input: { companyId: string; runId: string; queueId: string; commentId: string; now: Date; extra?: Record<string, unknown>;
  /** Why the message waits, on a wake that a hold's release admits. A chat receipt gets none: its own owner admits it again. */
  executionWait?: Record<string, unknown>;
  into?: string | null }): Promise<string | null> {
  const [wake] = await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload,
    error: agentWakeupRequests.error, idempotencyKey: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.id, input.queueId), eq(agentWakeupRequests.companyId, input.companyId))).for("update");
  if (!wake || (wake.status !== "cancelled" && wake.status !== "deferred_issue_execution")) return null;
  // A failed turn gets one next turn: a plain chat message that may be given back joins `into`, the turn's first runnable wake.
  if (input.into && wake.idempotencyKey?.startsWith("conversation-comment:")) return releaseSteer(tx, { ...input, queueId: input.into, into: null });
  // A hand-over parks the wake as cancelled between returns, but its earlier messages still wait.
  // Other cancellations (including Discard) can leave stale ids: only restore what this release owes.
  const waiting = wake.status === "deferred_issue_execution" || wake.error === KEPT_FOR_NEXT_HOLDER;
  const wanted = [...new Set([...(waiting ? queuedCommentIdsFromWakePayload(wake.payload) : []), input.commentId])];
  const live = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    inArray(issueComments.id, wanted), isNull(issueComments.deletedAt))).orderBy(issueComments.createdAt, issueComments.id);
  if (!live.some(row => row.id === input.commentId)) return null;
  // The steer that took the message in is over. Its reservation would refuse the person's edit or discard.
  const { [input.commentId]: _spent, ...queuedSteeringReservations } = record(record(wake.payload).queuedSteeringReservations);
  const payload = withQueuedCommentIdsInWakePayload({ ...record(wake.payload), queuedSteeringReservations, steeredWakeReleasedFromRun: input.runId, ...input.extra,
    ...(input.executionWait && !wake.idempotencyKey?.startsWith("chat-inbound:") ? { executionWait: input.executionWait } : {}) }, live.map(row => row.id));
  await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: input.now, payload,
  }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, input.companyId)));
  await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake.id });
  return wake.id;
}

/**
 * These messages come back from a card's answer, whose run had them from the earlier turn that held them on its card. That turn's run still reads
 * as the one that received them, and a received message is left out of every later request: it gave them back, too.
 */
async function markGivenBack(tx: Tx, companyId: string, context: Record<string, unknown>, given: Record<string, unknown>, now: Date) {
  const seen = new Set<string>();
  for (let id = context.sourceRunId; typeof id === "string" && isCanonicalUuid(id) && !seen.has(id);) {
    seen.add(id);
    const [source] = await tx.select({ contextSnapshot: heartbeatRuns.contextSnapshot, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, companyId))).for("no key update");
    const result = record(source?.resultJson), released = record(result.steeredWakeReleases), holds = record(result.cardHolds);
    const mine = Object.entries(given).filter(([commentId]) => holds[commentId] && !released[commentId]);
    if (mine.length) await tx.update(heartbeatRuns).set({ resultJson: { ...result, steeredWakeReleases: { ...released, ...Object.fromEntries(mine) } }, updatedAt: now })
      .where(and(eq(heartbeatRuns.id, id), eq(heartbeatRuns.companyId, companyId)));
    id = record(source?.contextSnapshot).sourceRunId;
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
 * Input that a turn's own card held (`cardHolds` on the run) comes back ONCE when that card has closed unanswered:
 * dismissed, cancelled, skipped, withdrawn or expired. Call it in the transaction that closes the card, and at every run end
 * of the chat. An answered card covers what it held: the answer's own wake carries it. A held input is not given back in a
 * chat that is gone or archived, in a new session (/new), or when the message is no longer owed (deleted, answered by a later
 * reply, or returned by a person's Stop). The source run's row lock, read again once taken, makes the restore once.
 * `mergeIntoWakeId` names a wake the same close already made for this chat: the held messages ride on it, not on a second wake.
 * Without one, everything a card held comes back on one wake (the first one given back), in order: one successor for one close.
 * Returns the comment ids given back.
 */
export async function restoreHeldOnClosedCards(tx: Tx, scope: { companyId: string; issueId?: string; cardId?: string; now?: Date;
  mergeIntoWakeId?: string | null; answeredWithoutSuccessor?: boolean; behind?: string | null }): Promise<string[]> {
  if (!scope.issueId && !scope.cardId) return [];
  const now = scope.now ?? new Date();
  const closed = await tx.execute(sql`select card.id::text as card_id, card.source_run_id::text as run_id, card.kind, card.status,
      ${closedAgainSql} as repeated,
      card.result->>'outcome' as outcome, card.resolved_by_user_id is not null as by_user, card.source_comment_id::text as source_comment_id
    from issue_thread_interactions card
    where card.company_id = ${scope.companyId}::uuid
      and ${scope.cardId ? sql`card.id = ${scope.cardId}::uuid` : sql`card.issue_id = ${scope.issueId!}::uuid`}
      and card.source_run_id is not null
      and card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation')
      and ${scope.answeredWithoutSuccessor ? sql`${ANSWERED_CARD}` : sql`not ${ANSWERED_CARD} and (card.status <> 'pending' or card.dismissed_at is not null)`}
      -- A hold is written with the card's row locked (ownCardTakingUp), and every close writes that row first: a hold the
      -- close cannot see yet is never written (the run's end then finds the card closed and releases the input).
      and exists (select 1 from heartbeat_runs own cross join lateral jsonb_each(case when jsonb_typeof(own.result_json->'cardHolds') = 'object'
          then own.result_json->'cardHolds' else '{}'::jsonb end) hold
        where own.company_id = card.company_id and own.id = card.source_run_id
          and hold.value->>'cardId' = card.id::text and hold.value->'settled' is null
          and not coalesce(own.result_json->'cardHoldSettlements' ? hold.key, false))`) as unknown as Array<{ card_id: string; run_id: string;
    kind: string; status: string; repeated: boolean; outcome: string | null; by_user: boolean; source_comment_id: string | null }>;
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
        const [into] = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.id, mergeInto), eq(agentWakeupRequests.companyId, scope.companyId),
            eq(agentWakeupRequests.status, "deferred_issue_execution"))).for("update");
        const [message] = into ? await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
          eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt))) : [];
        if (into && message) {
          // In the order the person sent them: the run's record of held input is a JSON object, whose keys are not in that order.
          const ids = await inSavedOrder(tx, scope.companyId, issueId!, [...queuedCommentIdsFromWakePayload(into.payload), commentId]);
          await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(record(into.payload), ids), updatedAt: now })
            .where(and(eq(agentWakeupRequests.id, into.id), eq(agentWakeupRequests.companyId, scope.companyId)));
          wakeId = into.id;
        }
      }
      if (!wakeId && record(hold.opening).userId) {
        const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.id, commentId),
          eq(issueComments.companyId, scope.companyId), isNull(issueComments.deletedAt)));
        if (message) wakeId = await releaseOpening(tx, { companyId: scope.companyId, agentId: run.agentId, runId: run.id, issueId: issueId!,
          commentId, userId: String(record(hold.opening).userId), now, extra });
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
      await markGivenBack(tx, scope.companyId, record(run.contextSnapshot), Object.fromEntries(restored.filter(id => holds[id]).map(id => [id, released[id]])), now);
    }
  }
  // A person's cancel or withdrawal woke the agent with the card's own close, which the native run presents as the typed close (its id, kind and
  // status, bound to its message). The held messages' wake is the agent's one wake for that close, so it carries the same close, marked as that
  // wake was (`mutation: "interaction"`, and in the context for a question card, as run preparation marks it): a wake not so marked loses the
  // close when it becomes a run (wake-queue/domain/context.ts).
  for (const [cardId, { id: wakeId, commentIds }] of cardWake) {
    const card = closed.find(row => row.card_id === cardId);
    // Once all are on it: the run's record of held input is a JSON object, whose keys are in no order of theirs.
    await standAtOldest(tx, scope.companyId, wakeId, commentIds, scope.behind);
    if (!card || card.status !== "cancelled" || card.outcome === "skipped" || !card.by_user) continue;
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
      sql`${heartbeatRuns.resultJson}->'presentationDecision' is null`,
      // Once every message the turn took has been handed back, there is nothing left to wait for. A turn whose text is
      // refused (a report whose task was opened again) never gets a saved answer, and must not hold the chat.
      sql`exists (select 1 from (select jsonb_object_keys(case when jsonb_typeof(${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements') = 'object'
          then ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements' else '{}'::jsonb end) as id
          union all select jsonb_array_elements_text(coalesce(${heartbeatRuns.contextSnapshot}->'wakeCommentIds', '[]'::jsonb)
            || coalesce(${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds', '[]'::jsonb)) where ${beganWithMoreSql}) taken
        where not coalesce(${heartbeatRuns.resultJson}->'steeredWakeReleases' ? taken.id, false))`));
  return Boolean(turn) && (turn!.controllerBootId === currentControllerBootId() || await foreignNativeFinalizationControllerHeld(turn!));
}

/**
 * What a message with files that joined a turn still needs once that turn has ended; null when nothing.
 * The history carries its words, not its files. With no file copied, the message goes back to its wake.
 * Once a copy was installed the agent may have read it, so a second go could repeat work: the person is told.
 * She's told, too, when an answer covers the message though not every file was ever copied.
 * For a chat, the caller has already checked reply attribution (`answered`) and the turn's own cards.
 * Nothing is owed for a message that went on with its task while this run had it: the new holder's own request brings it (hand-over.fork.ts).
 * `movedOn`: the task has another holder by now, or none.
 */
async function owedForItsFiles(tx: Tx, input: { companyId: string; runId: string; agentId: string; commentId: string; turnId: string | null; afterEventSeq: number; first: boolean;
  chat: boolean; stopped: boolean; answered: boolean }) {
  // Only the last answer of the turn that took this message counts. Earlier unlabelled prose and a
  // later recovery turn must not override an answer that explicitly names other messages.
  const turn = input.first ? sql`(select began.payload#>>'{prpEvent,turnId}' from heartbeat_run_events began
    where began.run_id = ended.run_id and began.event_type in ('turn.accepted', 'turn.started') order by began.seq limit 1)` : sql`${input.turnId}`;
  const [row] = await tx.execute<{ issueId: string; movedOn: boolean; copied: boolean; complete: boolean; resumed: boolean; answer: string | null }>(sql`
    select message.issue_id as "issueId", bool_or(task.conversation_agent_id is null and task.assignee_agent_id is distinct from ${input.agentId}::uuid) as "movedOn",
      bool_or(files.copied) as copied, bool_and(files.copied) as complete,
      -- A restart goes on in another turn of the same run. With the files copied and an answer given there, nothing is missing.
      exists (select 1 from heartbeat_run_events said join heartbeat_run_events ended on ended.run_id = said.run_id and ended.seq > said.seq
          and ended.event_type = 'turn.completed' and ended.source_event_id is not null and ended.payload#>>'{prpEvent,turnId}' = said.payload#>>'{prpEvent,turnId}'
        where said.run_id = ${input.runId}::uuid and said.seq > ${input.afterEventSeq} and said.event_type = 'item.completed' and said.source_event_id is not null
          and said.payload#>>'{prpEvent,payload,kind}' = 'agentMessage' and said.payload#>>'{prpEvent,payload,channel}' in ('final', 'unknown')
          and said.payload#>>'{prpEvent,itemId}' not like '%:stopped' and said.payload#>>'{prpEvent,turnId}' is distinct from ${turn}) as resumed,
      (select coalesce((select case when ${input.first} and coalesce(said.payload#>'{prpEvent,payload,answers}', '[]'::jsonb) = '[]'::jsonb then 'opening'
            when coalesce(said.payload#>'{prpEvent,payload,answers}' ? ${input.commentId}, true) then 'answered' else 'omitted' end
          from heartbeat_run_events said where said.run_id = ended.run_id and said.seq > ${input.afterEventSeq} and said.seq < ended.seq
            and said.event_type = 'item.completed' and said.source_event_id is not null
            and said.payload#>>'{prpEvent,turnId}' = ended.payload#>>'{prpEvent,turnId}'
            and said.payload#>>'{prpEvent,payload,kind}' = 'agentMessage' and said.payload#>>'{prpEvent,payload,channel}' in ('final', 'unknown')
            and said.payload#>>'{prpEvent,itemId}' not like '%:stopped' order by said.seq desc limit 1), 'silent')
        from heartbeat_run_events ended where ended.run_id = ${input.runId}::uuid and ended.event_type = 'turn.completed'
          and ended.source_event_id is not null and ended.payload#>>'{prpEvent,turnId}' = ${turn} order by ended.seq limit 1) as answer
    from issue_comments message join issues task on task.id = message.issue_id
      join lateral (select exists (select 1 from activity_log installed where installed.run_id = ${input.runId}::uuid
          and installed.action = 'runner.artifact_install' and installed.details->>'outcome' = 'completed'
          and installed.details->>'artifactId' = file.asset_id::text) as copied
        from issue_attachments file where file.issue_comment_id = message.id and file.company_id = message.company_id) files on true
    where message.id = ${input.commentId}::uuid and message.company_id = ${input.companyId}::uuid and message.deleted_at is null
      and (task.conversation_agent_id is null or ${input.chat || input.stopped})
      and not exists (select 1 from agent_wakeup_requests handed where handed.company_id = message.company_id and handed.agent_id <> ${input.agentId}::uuid
        and handed.payload->>'issueId' = message.issue_id::text and handed.payload->>${HANDED_ON_FOR}::text is not null
        and handed.requested_at >= (select own.created_at from heartbeat_runs own where own.id = ${input.runId}::uuid) and handed.payload#>'{_paperclipWakeContext,wakeCommentIds}' ? ${input.commentId})
      ${input.first ? sql`and not exists (select 1 from heartbeat_runs later join heartbeat_runs lost on lost.id = ${input.runId}::uuid
          where later.company_id = lost.company_id and later.agent_id = lost.agent_id and later.native_issue_id = message.issue_id and later.id <> lost.id
            and later.created_at >= lost.created_at and ((later.context_snapshot#>>'{firstTurnQueuedInput,runId}' = later.id::text
              and later.context_snapshot#>'{firstTurnQueuedInput,commentIds}' ? ${input.commentId}
              and exists (select 1 from heartbeat_run_events began where began.run_id = later.id and began.event_type in ('turn.accepted', 'turn.started')))
              or later.result_json#>>array['queuedSteeringAcknowledgements', ${input.commentId}, 'status'] = 'acknowledged'))` : sql``}
    group by message.issue_id`);
  if (!row || (row.complete && row.resumed)) return null;
  // The driver lists steers in its answer, not the opening. Completion alone is not an answer.
  if (input.answered || row.answer === "opening" || (!input.chat && row.answer === "answered"))
    return row.complete ? null : { issueId: row.issueId, movedOn: row.movedOn, warn: true };
  return { issueId: row.issueId, movedOn: row.movedOn, warn: row.copied || (input.first && row.answer === "silent") };
}

/** The messages the run's first turn took in as it began: each with the request it came by. */
async function takenIntoFirstTurn(tx: Tx, companyId: string, run: { id: string; contextSnapshot: unknown }) {
  const receipt = readFirstTurnQueuedInputReceipt(run);
  if (!receipt?.commentIds.length || !receipt.wakeupRequestIds.length) return [];
  const wakes = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.id, receipt.wakeupRequestIds)));
  return receipt.commentIds.map(commentId => ({ commentId, turnId: null, afterEventSeq: 0, acknowledgedAt: new Date(receipt.claimedAt), first: true,
    queueId: wakes.find(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId))?.id ?? null }));
}

async function settleRelease(tx: Tx, input: { companyId: string; runId: string }, holder?: string | null) {
  const [cleared] = await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'steeredWakeReleasePending'` })
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      sql`${heartbeatRuns.resultJson} ? 'steeredWakeReleasePending'`)).returning({ agentId: heartbeatRuns.agentId });
  if (cleared) await notifyQueuedRunDispatch(tx, { companyId: input.companyId, agentId: holder ?? cleared.agentId });
}

async function boundReleaseLockWait(tx: Tx, runId: string) {
  // A blocked wake must not occupy the recovery worker indefinitely. Keep a shorter site timeout.
  await tx.execute(sql`select set_config('lock_timeout', '500ms', true)
    where current_setting('lock_timeout')::interval not between interval '1 ms' and interval '500 ms'
      and exists (select 1 from heartbeat_runs where id = ${runId}::uuid and result_json ? 'steeredWakeReleasePending')`);
}

/**
 * A person's message steered into a running chat turn is acknowledged by the provider, and the ACK cancels the message's own wake (queued-comment-board-postgres.ts: nothing else
 * owns it any more, the live turn does). The turn owns it only until the run ends: when the run ends without a reply that COVERS the message, the message would be left with no reply
 * and no wake.
 *
 * An exact reply receipt or a presented final must name the message. A progress note is never an answer.
 *
 * For each acknowledged message that is not covered, its cancelled wake is released ONCE: the wake goes back to `deferred_issue_execution` and the release drain that follows the run's end
 * promotes it as any deferred wake, in the kept conversation (the next run reads the session, including the cut turn's tool results). Plain chat messages of a failed
 * turn, its owed opening included, share the first wake given back that the drain can start. The run records the release (`steeredWakeReleases`), so a second end of the same run releases nothing.
 *
 * Input that the turn's own card took up is not released: an answered card covers it, and a card that still waits holds it
 * (`cardHolds`) until it is answered or closes unanswered (restoreHeldOnClosedCards). Returns the comment ids released or restored.
 *
 * A run that a Pause or the company's STOP cut short (isRunCutByPause) gives its messages back in a task too: its row is
 * cancelled, so no later pass counts them delivered, and nothing else owns them. They wait as the Pause's other saved
 * messages do, and the Resume sends them once: in a chat in the order they were written, in a task what joined the turn first, then the work it joined.
 */
export async function releaseUncoveredSteeredWakes(db: Db, input: { companyId: string; runId: string; now?: Date }): Promise<string[]> {
  const now = input.now ?? new Date();
  const movedOn: Array<{ issueId: string; wakeId: string }> = [];
  const returned = await db.transaction(async tx => {
    await boundReleaseLockWait(tx, input.runId);
    // A warning is a comment and points at the task. Take the task first, as the queue's own locks do (task, then run), or the two could stop each other.
    await tx.execute(sql`select id from issues where company_id = ${input.companyId}::uuid
      and id = (select coalesce(native_issue_id, issue_id) from heartbeat_runs where id = ${input.runId}::uuid) for key share`);
    // Then the messages' wakes before the run, by id, as a send's receipt takes them (queued-comment-board-postgres.ts): those that joined, and those of the first turn.
    const locked = await tx.execute<{ id: string; keptIssueId: string | null }>(sql`select w.id,
      case when w.status = 'cancelled' and w.error = ${KEPT_FOR_NEXT_HOLDER} and w.payload->>'steeredWakeReleasedFromRun' = ${input.runId}
        then w.payload->>'issueId' end as "keptIssueId"
      from agent_wakeup_requests w where w.company_id = ${input.companyId}::uuid and w.id in (
      select ${canonicalExecutionUuid(sql`taken.id`)} from heartbeat_runs r cross join lateral (
        select ack.value->>'queueId' as id from jsonb_each(case when jsonb_typeof(r.result_json->'queuedSteeringAcknowledgements') = 'object'
          then r.result_json->'queuedSteeringAcknowledgements' else '{}'::jsonb end) ack
        union all select sealed.id from jsonb_array_elements_text(case when r.context_snapshot#>>'{firstTurnQueuedInput,runId}' = r.id::text
          and jsonb_typeof(r.context_snapshot#>'{firstTurnQueuedInput,wakeupRequestIds}') = 'array'
          then r.context_snapshot#>'{firstTurnQueuedInput,wakeupRequestIds}' else '[]'::jsonb end) sealed(id)) taken
      where r.id = ${input.runId}::uuid and r.company_id = ${input.companyId}::uuid) order by w.id for update of w`);
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      noted: sql<boolean>`${heartbeatRuns.resultJson} ? 'steeredWakeReleasePending'`,
      status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
      contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId", "conversationSessionGeneration", "firstTurnQueuedInput", "sourceRunId"]),
      more: sql<boolean>`coalesce(${beganWithMoreSql}, false)` })
      // NO KEY UPDATE, the lock an update of this row takes: it orders this run's ends and closes, and lets a card's answer, which holds the card,
      // still insert rows that point at this run (their key check takes KEY SHARE). FOR UPDATE would wait on that answer while it waits on us.
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("no key update");
    if (!run) return [];
    // If ownership changed, commit the return with the note still in place. Even a
    // process loss before the transfer then leaves work for the ordinary release worker.
    const finish = async (ids: string[]) => {
      if (!movedOn.length && run.noted) await settleRelease(tx, input);
      if (movedOn.length && !run.noted) await noteSteeredWakeRelease(tx, { ...input, joined: true });
      return ids;
    };
    // A previous close may have committed the return but not reached handOnToHolder. Retry just
    // that transfer after commit, never the release itself. A completed transfer changed the reason.
    for (const wake of locked) if (wake.keptIssueId) movedOn.push({ issueId: wake.keptIssueId, wakeId: wake.id });
    const context = record(run.contextSnapshot);
    const chatId = typeof context.issueId === "string" ? context.issueId : null;
    // Input an earlier turn of this chat held on its own card comes back once if that card has since closed unanswered.
    const restored = chatId ? await restoreHeldOnClosedCards(tx, { companyId: input.companyId, issueId: chatId, now }) : [];
    const [current] = await tx.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    const result = record(current?.resultJson);
    const stopped = typeof record(result.personStop).requestedAt === "string";
    const cut = isRunCutByPause({ status: run.status, errorCode: run.errorCode, resultJson: result });
    const executionWait = cut ? deferredWorkIntentWait("agent.not_invokable", "Agent is not invokable in its current state. Your message is saved.",
      { status: "paused", reason: "paused", savedAtPauseStop: true }) : undefined;
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        turnId: typeof ack.turnId === "string" && ack.turnId.length > 0 ? ack.turnId : null,
        afterEventSeq: typeof ack.afterEventSeq === "number" ? ack.afterEventSeq : 0,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    const first = await takenIntoFirstTurn(tx, input.companyId, run);
    if (acknowledgements.length === 0 && first.length === 0 && !run.more) return finish(restored);
    const released = record(result.steeredWakeReleases);
    const holds = record(result.cardHolds);
    const notices = record(result.fileReadNotices);
    let warned = false;
    const generation = context.conversationSessionGeneration ?? null;
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    let held = false;
    // The opening wake was consumed by this run, not cancelled by the steer. Retain its history and
    // create one normal deferred request for the still-owed opening under the same run lock.
    // While the turn's own card still waits (ownCardTakingUpSql), the opening waits on it instead: no run starts before the
    // person answers, the answer's wake carries the turn on, and the opening comes back once if that card closes unanswered
    // (restoreHeldOnClosedCards).
    const opening = !stopped && (acknowledgements.length > 0 || run.more) ? await unansweredSteeredOpening(tx, input.companyId, run.id) : null;
    // A waiting card holds all of its turn's opening messages, not only the last.
    const goBack: string[] = [];
    let behindAnswer: string | null = null;
    let turnWakeId: string | null = null;
    const onTurnWake: string[] = [];
    if (opening) for (const openingId of opening.commentIds) {
      if (released[openingId] || holds[openingId]) continue;
      const waiting = await ownCardTakingUp(tx, input.companyId, run.id, openingId, "pending");
      // What the question was about is settled by its saved answer, even if that is sent late or given up: a hanging worker may still send it. If something
      // joined the turn, an opening comes back all the same.
      if (!acknowledgements.length && (waiting ?? await ownCardGivenUp(tx, input.companyId, run.id, openingId))?.settles) continue;
      // The card may have closed while we waited for its row: read it again, also for what comes back anyway. Without its name the brake would miss this return.
      if (!waiting) opening.closedCardId ??= await ownClosedCardId(tx, input.companyId, run.id);
      if (!waiting && !opening.comesBack && (opening.broke || !opening.closedCardId)) continue;
      if (!waiting) {
        goBack.push(openingId);
        const answered = behindAnswer ? null : await ownCardTakingUp(tx, input.companyId, run.id, openingId);
        if (answered) behindAnswer = await waitingAnswer(tx, input.companyId, answered.id);
        continue;
      }
      held = true;
      holds[openingId] = { cardId: waiting.id, covers: waiting.covers, issueId: opening.issueId, generation, at: now.toISOString(), opening: { userId: opening.userId } };
    }
    // An opening that goes back takes what joined it along: one next turn, in the order the person wrote. But the answer to the opening's own card, while it
    // waits for its turn, mostly settles the opening: that waits right behind it, alone.
    const together = goBack.length > 0 && !opening!.inbound && !behindAnswer;
    const extra = opening?.closedCardId && !behindAnswer ? { restoredFromCard: opening.closedCardId } : undefined;
    for (const ack of [...acknowledgements.map(ack => ({ ...ack, first: false })), ...first]) {
      // Keep the exact spelling of message.id::text before either lookup: a UUID cast alone also accepts noncanonical receipts.
      if (!isCanonicalUuid(ack.commentId) || !ack.queueId || !isCanonicalUuid(ack.queueId)) continue;
      if (notices[ack.commentId] || released[ack.commentId] || holds[ack.commentId] || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      const replied = replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId));
      const [message] = stopped || ack.first ? [] : await tx.select({ id: issueComments.id, issueId: issueComments.issueId, chatAgentId: issues.conversationAgentId,
        owner: sql<boolean>`${issueComments.authorUserId} = ${issues.conversationUserId}` }).from(issueComments)
        .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId), eq(cut ? issues.assigneeAgentId : issues.conversationAgentId, run.agentId)))
        .where(and(
        eq(issueComments.id, ack.commentId), eq(issueComments.companyId, input.companyId), isNull(issueComments.deletedAt),
        sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId)));
      const covered = replied || !message ? [] : await tx.execute(sql`select ${steeredReplyCoversSql({ companyId: sql`${input.companyId}::uuid`, issueId: sql`${message.issueId}::uuid`, runId: sql`${run.id}::uuid`,
        agentId: sql`${run.agentId}::uuid`, commentId: sql`${ack.commentId}::text`, ackAt: sql`${ack.acknowledgedAt.toISOString()}::timestamptz` })} as covered`);
      const answered = replied || covered[0]?.covered === true;
      // A later answer or Stop retires the original debt too. Check even if a competing pass
      // already cleared the note while we waited for the run lock.
      if (message && !answered && generation != null && chatId && !(await unansweredHandedInputs(tx, input.companyId, chatId, [ack.commentId])).length) continue;
      // The run's own card was asked after the model read this message (ownCardTakingUpSql). An answered card took the
      // message up, and its answer is the reply (as for a first-turn join, queued-comment-delivery.ts firstTurnJoinAnsweredSql):
      // sent again, it would be done twice. A card that still waits holds the message: no run starts for it before the
      // person answers, and it comes back once if the card closes unanswered. A card with no recorded tool call (made before
      // calls were recorded, or by another path) takes up nothing: the message gets its wake back, as before.
      const card = !answered && message && ack.turnId ? await ownCardTakingUp(tx, input.companyId, run.id, ack.commentId) : null;
      if (card && (!card.pending || card.settles)) continue;
      if (card) {
        holds[ack.commentId] = { cardId: card.id, covers: card.covers, issueId: message!.issueId, generation, queueId: ack.queueId, at: now.toISOString() };
        held = true;
        continue;
      }
      // Installation is recorded before the tool even returns. The agent may have read the file or
      // done the work since then. A wake repeats the entire request, so warn once under the run lock.
      const files = await owedForItsFiles(tx, { companyId: input.companyId, runId: run.id, agentId: run.agentId, chat: Boolean(message?.chatAgentId), stopped, answered,
        ...ack });
      // A turn that a Pause cut is only put off: what it had not answered comes back with its files, copied or not, as a text does.
      if (files?.warn && !(cut && message && !answered)) {
        const [notice] = await insertIssueComment(tx, { companyId: input.companyId, issueId: files.issueId, authorType: "system",
          body: `Your agent may not have opened all the files in [your message](#comment-${ack.commentId}) before the turn ended. You can send the files again.`,
          presentation: { ...systemNoticePresentation({ tone: "warning", title: "Your agent may have missed a file" }), detailsDefaultOpen: true } });
        notices[ack.commentId] = notice!.id;
        warned = true;
        continue;
      }
      if (stopped || answered || (!message && !files)) continue;
      const share = message?.owner && message.issueId === chatId && (together || ["failed", "timed_out", "interrupted"].includes(run.status));
      const wakeId = await releaseSteer(tx, { companyId: input.companyId, runId: run.id, queueId: ack.queueId, commentId: ack.commentId, now, executionWait,
        into: share ? turnWakeId : null, ...(share && together && { extra }) });
      if (!wakeId) continue;
      if (share && !turnWakeId) {
        [turnWakeId = null] = (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
          .where(and(eq(agentWakeupRequests.id, wakeId), eq(agentWakeupRequests.companyId, input.companyId), runnableChatWake))).map(wake => wake.id);
      }
      if (wakeId === turnWakeId) onTurnWake.push(ack.commentId);
      if (files?.movedOn) {
        // The task was handed on while this turn had the message. It waits for whoever holds the task, never for a turn of the former holder.
        // An external chat's own receipt stays as it is, as at the hand-over itself.
        const kept = await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, error: KEPT_FOR_NEXT_HOLDER })
          .where(and(eq(agentWakeupRequests.id, wakeId), sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`))
          .returning({ id: agentWakeupRequests.id });
        if (kept.length) movedOn.push({ issueId: files.issueId, wakeId });
      }
      released[ack.commentId] = { wakeId, at: now.toISOString() };
      done.push(ack.commentId);
    }
    // The opening joins that request. Several openings came in one turn: without such a request they share the first one's.
    if (opening) for (const openingId of goBack) {
      const shared = turnWakeId && !opening.inbound ? await releaseSteer(tx, { companyId: input.companyId, runId: run.id, queueId: turnWakeId, commentId: openingId, now }) : null;
      const requestId = shared ?? await releaseOpening(tx, { issueId: opening.issueId, userId: opening.userId, commentId: openingId, companyId: input.companyId,
        agentId: run.agentId, runId: run.id, now, extra: { ...(executionWait && { executionWait }), ...extra } });
      released[openingId] = { wakeId: requestId, at: now.toISOString() };
      if (!opening.inbound) turnWakeId ??= requestId;
      if (requestId === turnWakeId) onTurnWake.push(openingId);
    }
    if (turnWakeId) await standAtOldest(tx, input.companyId, turnWakeId, onTurnWake, behindAnswer);
    done.unshift(...goBack);
    await markGivenBack(tx, input.companyId, context, Object.fromEntries(done.map(id => [id, released[id]])), now);
    if (done.length > 0 || held || warned) {
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, steeredWakeReleases: released, ...(held ? { cardHolds: holds } : {}),
        ...(warned ? { fileReadNotices: notices } : {}) }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    return finish([...restored, ...done]);
  });
  if (movedOn.length) await handOnToHolder(db, { companyId: input.companyId, runId: input.runId, issueId: movedOn[0]!.issueId, wakeIds: movedOn.map(row => row.wakeId) });
  return returned;
}

/** In a transaction of its own: the hand-over takes the task before the requests, and the one above holds a run. */
async function handOnToHolder(db: Db, input: { companyId: string; runId: string; issueId: string; wakeIds: string[] }) {
  const { handOverWaitingStarts } = await import("../modules/wake-queue/index.js");
  await db.transaction(async tx => {
    await boundReleaseLockWait(tx, input.runId);
    const [task] = await tx.select({ holder: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    if (task?.holder) await handOverWaitingStarts(tx as unknown as Db, { companyId: input.companyId, issueId: input.issueId, fromAgentId: null,
      toAgentId: task.holder, onlyWakeIds: input.wakeIds });
    // With no holder the parked request itself is durable: assignment takes
    // this same task lock and collects KEPT_FOR_NEXT_HOLDER. Take the run last.
    await settleRelease(tx, input, task?.holder);
  });
}
