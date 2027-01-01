import { and, asc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, type Db } from "@paperclipai/db";
import { RESET_WHITESPACE } from "../lib/conversation-wake-policy.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { isRunCutByPause } from "./governance-pause-stop.js";
import { NATIVE_TURN_START_REFUSED } from "./native-runtime/native-turn-start-refusal.js";
import { answerCustody, custodyParts } from "./question-response-delivery.js";
import { userStopBoundaryAt } from "./run-cancellation.js";
import { personStopPressedAt } from "./saved-receipt-authority.js";

/**
 * Fork: a person answered a card, and the run that should have brought the answer ended before the agent could hear it. The answer is
 * still owed. Its own wake starts once more by itself. When that start falls too, the answer goes where a Stop puts it: held on the card's
 * delivery, shown as saved, and taken along by the next message or Retry of the person who gave it (question-response-delivery.ts).
 *
 * Nobody else's turn is given it meanwhile, because it would act on it with that other person's access. A run that may have reached the agent
 * counts as heard: the answer is then in the task's history, and no order goes out twice.
 */
type Tx = Pick<Db, "select" | "insert" | "update">;
type Task = { companyId: string; issueId: string; agentId: string };
const delivery = issueQuestionResponseDeliveries, wake = agentWakeupRequests, card = issueThreadInteractions, run = heartbeatRuns;

/** In the wake of an answer that only the parking of its task holds: since when. It counts while the delivery is held since then. */
const HELD_BY_PARKING = "heldByParking";

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The run's order reached the agent, or may have. A native run notes the dispatch before it asks the provider, so a refused start is the one
 * dispatch that provably sent nothing. Other adapters need not record what their program did: for them the start itself counts. */
const mayHaveAsked = (name: "heartbeat_runs" | "later") => {
  const r = sql.raw(name);
  return sql`((${r}.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb and ${r}.error_code is distinct from ${NATIVE_TURN_START_REFUSED})
    or (${r}.runtime_mode is distinct from 'native' and ${r}.runtime_mode_resolved_at is not null and ${r}.started_at is not null)
    or ${r}.result_json#>'{executionRecovery,providerWorkStarted}' = 'true'::jsonb
    or exists (select 1 from native_run_results result where result.company_id = ${r}.company_id and result.run_id = ${r}.id)
    or exists (select 1 from heartbeat_run_events seen where seen.company_id = ${r}.company_id and seen.run_id = ${r}.id
      and (seen.event_type like 'turn.%' and (seen.event_type <> 'turn.submitted' or ${r}.error_code is distinct from ${NATIVE_TURN_START_REFUSED})
        or seen.event_type like 'tool.%' or seen.event_type like 'semantic_tool.%' or seen.event_type like 'item.%'
        or seen.event_type in ('provider.event', 'provider.rpc_result', 'run.result.proposed')))) is true`;
};

/** Runs that open the session for something else than the task's own input. */
const SESSION_CONTROLS = ["contextCompactionRequestId", "goalControlRequestId", "resumeSessionGoalHeartbeat", "antigravitySwarmCommentId"];

/** The task's answers that are still owed after such a run. The caller holds the task. An answer is not among them while a later run of the
 * task is on its way, or once one has opened: that run was given it. A session control and a swarm open without the task's own input.
 * `stoppedRunId`: a person stops this run, so it is no longer on its way. A Stop also holds what a connected chat's answer left behind. */
async function owedAnswers(tx: Tx, task: Task, stoppedRunId?: string) {
  const later = sql`exists (select 1 from heartbeat_runs later where later.company_id = ${wake.companyId} and later.agent_id = ${wake.agentId}
    and later.id <> ${run.id} and later.created_at >= ${run.createdAt}
    and (later.issue_id = ${delivery.issueId} or later.native_issue_id = ${delivery.issueId} or later.context_snapshot->>'issueId' = ${delivery.issueId}::text)
    and ((later.status in ('queued', 'running', 'scheduled_retry') ${stoppedRunId ? sql`and later.id <> ${stoppedRunId}::uuid` : sql``}) or ((later.status = 'succeeded' or ${mayHaveAsked("later")})
      and not (later.context_snapshot ?| ${sql.param(SESSION_CONTROLS)}::text[]))))`;
  const waiting = and(isNull(wake.runId), eq(wake.status, "deferred_issue_execution"));
  return tx.select({ row: delivery, wake: { id: wake.id, payload: wake.payload }, answeredBy: card.resolvedByUserId, answeredAt: card.resolvedAt,
    fallen: { id: run.id, status: run.status, errorCode: run.errorCode, resultJson: run.resultJson, responsibleUserId: run.responsibleUserId } })
    .from(delivery).innerJoin(card, custodyParts.cardScope)
    .innerJoin(wake, and(eq(wake.companyId, delivery.companyId), eq(wake.agentId, task.agentId), eq(wake.idempotencyKey, delivery.correlationId),
      eq(wake.requestedByActorType, "user"), sql`${wake.payload}->>'issueId' = ${delivery.issueId}::text`))
    .leftJoin(run, and(eq(run.id, wake.runId), eq(run.companyId, wake.companyId)))
    .where(and(eq(delivery.companyId, task.companyId), eq(delivery.issueId, task.issueId), isNull(delivery.heldAt),
      eq(card.kind, "ask_user_questions"), eq(card.status, "answered"), isNotNull(card.resolvedByUserId), isNull(card.resolvedByAgentId), isNotNull(card.resolvedAt),
      stoppedRunId ? undefined : sql`${wake.payload}->'externalChatContinuation' is distinct from 'true'::jsonb`,
      sql`not exists (select 1 from agent_wakeup_requests newer where newer.company_id = ${wake.companyId} and newer.idempotency_key = ${wake.idempotencyKey}
        and (newer.requested_at, newer.id) > (${wake.requestedAt}, ${wake.id}))`,
      // The new conversation of a chat begins with the person's "/new", also while the server has yet to open it.
      custodyParts.inCurrentConversationGeneration, sql`not exists (select 1 from issues chat join issue_comments reset on reset.company_id = chat.company_id and reset.issue_id = chat.id
        where chat.company_id = ${delivery.companyId} and chat.id = ${delivery.issueId} and chat.conversation_agent_id is not null
          and reset.author_user_id is not null and reset.created_at > ${card.createdAt} and btrim(reset.body, ${RESET_WHITESPACE}) = '/new')`,
      or(and(eq(delivery.status, "fallback_queued"), or(
        and(inArray(run.status, ["failed", "timed_out", "interrupted", "cancelled"]), sql`not ${mayHaveAsked("heartbeat_runs")}`, sql`not ${later}`),
        // Its second start still waits in line.
        and(waiting, sql`${wake.payload} ? 'answerRetryOfRunId'`))),
      // What the server before this one kept in the wake itself: an answer a Stop had held, or one whose second start had fallen.
      and(inArray(delivery.status, ["fallback_queued", "delivered"]), isNull(wake.runId), or(
        and(eq(wake.status, "cancelled"), sql`${wake.payload} ? 'heldByPersonStop'`),
        and(eq(wake.status, "deferred_issue_execution"), sql`${wake.payload}#>>'{executionWait,reason}' = 'answer_waiting'`))))))
    .orderBy(asc(delivery.createdAt), asc(delivery.id)).for("update", { of: delivery });
}
type OwedAnswer = Awaited<ReturnType<typeof owedAnswers>>[number];

/** The answer's wake without its messages. The turn that asked had read the one that the card came from. Of the others keep those that no
 * other saved request has: a fallen start hands a person's messages back by itself. */
async function answerAlone(tx: Tx, task: Task, answer: OwedAnswer, keepMessages: boolean) {
  const payload = record(answer.wake.payload);
  let messages = keepMessages ? queuedCommentIdsFromWakePayload(payload).filter(id => id !== payload.sourceCommentId) : [];
  if (messages.length) {
    const saved = new Set((await tx.select({ payload: wake.payload }).from(wake).where(and(eq(wake.companyId, task.companyId), eq(wake.agentId, task.agentId),
      eq(wake.status, "deferred_issue_execution"), ne(wake.id, answer.wake.id), sql`${wake.payload}->>'issueId' = ${task.issueId}`)))
      .flatMap(other => queuedCommentIdsFromWakePayload(other.payload)));
    messages = messages.filter(id => !saved.has(id));
  }
  const { wakeCommentId: _one, wakeCommentIds: _all, heldByPersonStop: _held, [HELD_BY_PARKING]: _parking, preDispatchInputOnly: _parked, executionWait: _wait, ...own } =
    withQueuedCommentIdsInWakePayload(payload, messages);
  return own;
}

async function hold(tx: Tx, task: Task, answer: OwedAnswer, since = answer.answeredAt, parked = false) {
  await tx.update(wake).set({ payload: { ...await answerAlone(tx, task, answer, false), ...(parked ? { [HELD_BY_PARKING]: since!.toISOString() } : {}) } }).where(and(eq(wake.companyId, task.companyId), eq(wake.id, answer.wake.id)));
  // Held since it was given: any message the person has written after it may bring it. After a Stop, only one written after that.
  const [held] = await tx.update(delivery).set({ status: "held", heldAt: since, answeringUserId: answer.answeredBy, targetRunId: null, targetTurnId: null,
    authorizingReceiptId: null, acknowledgedAt: null, attemptCount: custodyParts.nextGeneration, updatedAt: new Date() })
    .where(and(eq(delivery.companyId, task.companyId), eq(delivery.id, answer.row.id), isNull(delivery.heldAt))).returning();
  if (held) await custodyParts.project(tx, held, task.agentId);
}

/** The run is over and its task is free, and nothing has been started from the line yet. True if it leaves an answer owed: the answer has its
 * own way back, so the server need not also repeat the run. */
export async function returnFallenAnswers(tx: Tx, ended: Task & { runId: string }): Promise<boolean> {
  let returned = false;
  const answers = await owedAnswers(tx, ended);
  const [last] = answers.length ? await tx.select({ code: run.errorCode, cardId: sql<string | null>`${run.contextSnapshot}->>'interactionId'` }).from(run)
    .where(and(eq(run.companyId, ended.companyId), eq(run.id, ended.runId))) : [];
  // Two ends that are no failed start: somebody parked the task, or gave it to somebody else.
  const parked = last?.code === "issue_not_in_progress", handedOver = last?.code === "issue_reassigned";
  for (const answer of answers) {
    if (!answer.fallen) continue;
    const ownRun = answer.fallen.id === ended.runId;
    // The server's own repeat of that run took the answer along, under a request of its own.
    if (!ownRun && (handedOver || last?.cardId !== answer.row.interactionId)) continue;
    const result = record(answer.fallen.resultJson);
    // A pause puts the work off. Its Resume starts it again.
    if (isRunCutByPause(answer.fallen) || answer.fallen.errorCode === "issue_paused" || result.treeHoldSuppression || result.treeHoldTurnStop || result.pauseTurnStop) continue;
    returned = true;
    const payload = record(answer.wake.payload);
    const stopped = result.personStop || result.personStopHeld || result.cancelledByUserId || ["user", "board"].includes(String(result.cancelledByActorType));
    // The next turn for its person takes it along (takeParkedAnswers).
    if (parked && !stopped) { await hold(tx, ended, answer, undefined, true); continue; }
    // One that is handed over waits in the line, and goes along from there (handOverWaitingStarts).
    if (!ownRun || stopped || (payload.answerRetryOfRunId && !handedOver)) { await hold(tx, ended, answer); continue; }
    const own = await answerAlone(tx, ended, answer, true);
    const { interactionId, sourceRunId, sourceCommentId, carriedQuestionCommentIds } = own;
    // Whom the fallen start worked for. The real start sets it anew: whoever's turn had asked the card.
    const { responsibleUserId } = answer.fallen;
    await notifyDeferredExecutionWork(tx, { companyId: ended.companyId, requestId: answer.wake.id, immediate: true });
    await tx.update(wake).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null, error: null, updatedAt: new Date(),
      payload: { ...own, answerRetryOfRunId: ended.runId, [DEFERRED_WAKE_CONTEXT_KEY]: { ...record(own[DEFERRED_WAKE_CONTEXT_KEY]), issueId: ended.issueId, taskId: ended.issueId,
        source: "issue.interaction.respond", wakeReason: "issue_commented", mutation: "interaction", interactionId, interactionKind: "ask_user_questions",
        interactionStatus: "answered", sourceRunId, sourceCommentId, carriedQuestionCommentIds, ...(responsibleUserId ? { responsibleUserId } : {}) } } })
      .where(and(eq(wake.companyId, ended.companyId), eq(wake.id, answer.wake.id), eq(wake.runId, ended.runId)));
    await tx.update(delivery).set({ deliveryMode: "wake_fallback", targetRunId: null, targetTurnId: null, acknowledgedAt: null, attemptCount: custodyParts.nextGeneration, updatedAt: new Date() })
      .where(and(eq(delivery.companyId, ended.companyId), eq(delivery.id, answer.row.id)));
  }
  return returned;
}

/** A person stops a run of the task. An answer whose start had fallen before that waits for its person, as the answers do that the Stop finds in
 * the line (answerCustody.hold). */
export async function holdFallenAnswersAtStop(tx: Tx, stopped: Task & { runId: string }, pressedAt: string) {
  const at = new Date(pressedAt);
  // What only the parking of the task held, a Stop holds from now on: for its person's next message or Retry.
  await tx.update(wake).set({ payload: sql`${wake.payload} - ${HELD_BY_PARKING}::text` }).where(and(eq(wake.companyId, stopped.companyId), eq(wake.agentId, stopped.agentId),
    sql`${wake.payload}->>'issueId' = ${stopped.issueId}`, eq(wake.status, "deferred_issue_execution"), isNull(wake.runId), sql`${wake.payload} ? ${HELD_BY_PARKING}::text`));
  for (const answer of await owedAnswers(tx, stopped, stopped.runId)) if (answer.answeredAt! <= at) await hold(tx, stopped, answer, at);
}

/** When the Stop was pressed that holds this answer. Held only since the handover, it would stay behind for a message that its person had
 * written in between and that still waits. */
async function stoppedAt(tx: Tx, task: Task, answer: OwedAnswer) {
  const byStop = record(answer.wake.payload).heldByPersonStop, runId = typeof byStop === "string" ? byStop : answer.fallen?.id;
  const [stopped] = runId ? await tx.select({ id: run.id, status: run.status, finishedAt: run.finishedAt, resultJson: run.resultJson }).from(run)
    .where(and(eq(run.companyId, task.companyId), sql`${run.id}::text = ${runId}`)) : [];
  const pressedAt = stopped ? personStopPressedAt(stopped, answer.answeredBy) ?? NaN : NaN;
  const at = Number.isFinite(pressedAt) ? new Date(pressedAt) : stopped && userStopBoundaryAt(stopped);
  return at ? new Date(Math.max(at.getTime(), answer.answeredAt!.getTime())) : new Date();
}

/** The task goes to somebody else. What a Stop had held in the way of the server before this one, or had left with the stopped run, is held on the
 * card's delivery first: that goes along with the task (answerCustody.reproject), and no turn is given it before its person writes. */
export async function holdStoppedAnswersAtHandOver(tx: Tx, task: { companyId: string; issueId: string; agentId: string | null }) {
  if (!task.agentId) return;
  const from = { companyId: task.companyId, issueId: task.issueId, agentId: task.agentId };
  for (const answer of await owedAnswers(tx, from)) {
    const result = record(answer.fallen?.resultJson), legacy = record(answer.wake.payload).heldByPersonStop !== undefined;
    if (legacy || (answer.fallen?.status === "cancelled" && (result.personStop || result.personStopHeld || result.cancelledByUserId || ["user", "board"].includes(String(result.cancelledByActorType)))))
      await hold(tx, from, answer, await stoppedAt(tx, from, answer));
  }
}

/** A run of the task is about to be admitted. The person's own message or Retry takes such an answer along: held here, reserved for the run right
 * after. Another person's run does not get to see it (answersStartingAfter for one that waits in line). The person's other runs are given it by the task's history (answers-not-brought.fork.ts). */
export async function holdFallenAnswers(tx: Tx, next: Task & { userId: string | null | undefined; continuation?: { userId: string; commentId?: string } }) {
  if (!next.userId) return;
  for (const answer of await owedAnswers(tx, next)) {
    if (answer.answeredBy === next.userId) {
      if (next.continuation?.userId !== answer.answeredBy) continue;
      const [message] = next.continuation.commentId ? await tx.select({ at: issueComments.createdAt }).from(issueComments)
        .where(and(eq(issueComments.companyId, next.companyId), eq(issueComments.id, next.continuation.commentId))) : [];
      if (message && message.at < answer.answeredAt!) continue;
    } else if (!answer.fallen && record(answer.wake.payload).answerRetryOfRunId && !record(answer.wake.payload).preDispatchInputOnly) {
      // Its second start waits in line, and begins after this run.
      continue;
    }
    await hold(tx, next, answer);
  }
}

/** A run was admitted without a message or Retry of its person: it takes along what only the parking of the task holds for them. If it is called off or
 * falls before the agent could hear it, their next one does. A session control opens without the task's own input. */
export async function takeParkedAnswers(tx: Tx, next: Task & { runId: string; userId: string; receiptId: string; context: Record<string, unknown> }) {
  if (SESSION_CONTROLS.some(key => next.context[key] !== undefined)) return;
  const theirs = and(eq(delivery.companyId, next.companyId), eq(delivery.issueId, next.issueId), eq(delivery.answeringUserId, next.userId), isNotNull(delivery.heldAt));
  const ended = await tx.select({ run }).from(delivery).innerJoin(run, and(eq(run.companyId, delivery.companyId), eq(run.id, delivery.targetRunId)))
    .where(and(theirs, eq(delivery.status, "reserved"), inArray(run.status, ["failed", "timed_out", "interrupted", "cancelled"]))).for("update", { of: run });
  for (const row of ended) await answerCustody.release(tx, row.run);
  const rows = await tx.select({ id: delivery.id }).from(delivery).innerJoin(wake, and(eq(wake.companyId, delivery.companyId), eq(wake.agentId, next.agentId),
    eq(wake.idempotencyKey, delivery.correlationId), eq(wake.status, "deferred_issue_execution"), isNull(wake.runId)))
    .where(and(theirs, eq(delivery.status, "held"), custodyParts.inCurrentConversationGeneration,
      sql`(${wake.payload}->>${HELD_BY_PARKING}::text)::timestamptz = ${delivery.heldAt}`)).for("update", { of: delivery });
  if (!rows.length) return;
  const taken = await tx.update(delivery).set({ status: "reserved", targetRunId: next.runId, targetTurnId: null, authorizingReceiptId: next.receiptId, deliveryMode: "coalesced",
    attemptCount: custodyParts.nextGeneration, updatedAt: new Date() }).where(and(theirs, inArray(delivery.id, rows.map(row => row.id)))).returning();
  return custodyParts.projectRun(tx, next, taken);
}

/** The cards whose answer starts once more after this run, and was given by somebody else than the person the run works for. */
export async function answersStartingAfter(db: Pick<Db, "select">, scope: { companyId: string; issueId: string; runId: string }): Promise<Set<string>> {
  const rows = await db.select({ id: delivery.interactionId }).from(delivery).innerJoin(card, custodyParts.cardScope)
    .innerJoin(run, and(eq(run.companyId, delivery.companyId), eq(run.id, scope.runId)))
    .innerJoin(wake, and(eq(wake.companyId, delivery.companyId), eq(wake.idempotencyKey, delivery.correlationId), eq(wake.status, "deferred_issue_execution"), isNull(wake.runId)))
    .where(and(eq(delivery.companyId, scope.companyId), eq(delivery.issueId, scope.issueId), isNull(delivery.heldAt), eq(delivery.status, "fallback_queued"),
      sql`${wake.payload} ? 'answerRetryOfRunId'`, sql`${card.resolvedByUserId} is distinct from ${run.responsibleUserId}`));
  return new Set(rows.map(row => row.id));
}
