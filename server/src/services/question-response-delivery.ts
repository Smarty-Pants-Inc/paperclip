import { ENDED_ANSWER_STATES, SENDABLE_ANSWER_STATES, wakeOfNoUnknownAnswer } from "./answer-delivery-states.fork.js";
import { notifyChatRunMilestones } from "./chat-run-milestone-notifications.js";
import { PROVIDER_INPUT_ANSWER_TOO_LARGE, PROVIDER_INPUT_NOT_SENT_CODES, writeUnmaskableAnswerNotice } from "./provider-input-redaction.js";
import { and, asc, desc, eq, inArray, isNull, lte, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  agents,
  activityLog,
  chatPublications,
  heartbeatRuns,
  heartbeatRunEvents,
  issueComments,
  issueQuestionResponseDeliveries,
  issues,
  issueThreadInteractions,
} from "@paperclipai/db";
import type {
  AskUserQuestionsInteraction,
  PaperclipQuestionSetPayload,
} from "@paperclipai/shared";
import type { PaperclipQuestionResponse } from "../vendor/paperclip-runner/index.js";
import { alias } from "drizzle-orm/pg-core";
import { isUniqueViolation } from "../db-errors.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { isConversation, RESET_WHITESPACE } from "../lib/conversation-wake-policy.js";
import { getTelemetryClient } from "../telemetry.js";
import { logger } from "../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import type { heartbeatService } from "./heartbeat.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { heldInputCarriedByAnswer, ownCardTookUpSteer, settleHeldOnAnswer } from "./steered-wake-release.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { reopenForAnswer } from "./question-answer-reopens.fork.js";
import { toldToLeaveAnswer } from "./answers-not-brought.fork.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";

const DELIVERY_CLAIM_STALE_MS = 30_000;
const DELIVERY_CLAIM_REFRESH_MS = 10_000;
const MAX_DELIVERY_ATTEMPTS = 5;

/** A non-owning controller can release a claim just after the owner observes
 * it. Retry that durable obligation promptly during handoff. hasPending keeps
 * the worker quiet once all answers settle; retained history is not work. */
export function registerQuestionResponseDeliveryWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  service: Pick<ReturnType<typeof questionResponseDeliveryService>, "sweepPending" | "hasPending">,
  retryMs = 1_000,
) {
  return coordinator.register(DELIVERY_QUEUES.question, {
    retryMs, run: () => service.sweepPending(), hasPending: () => service.hasPending(),
  });
}
const DELIVERY_CORRELATION_PREFIX = "question-response:";
const QUESTION_RESPONSE_WAKE_IDEMPOTENCY_CONSTRAINT =
  "agent_wakeup_requests_question_response_delivery_idempotency_uq";

class DeliveryClaimUnavailableError extends Error {
  constructor() {
    super("question_response_delivery_claim_unavailable");
    this.name = "DeliveryClaimUnavailableError";
  }
}
const DURABLE_WAKE_REQUEST_STATUSES = [
  "queued",
  "claimed",
  "running",
  "succeeded",
  "completed",
  "coalesced",
  "deferred_issue_execution",
  "retrying",
  "scheduled_retry",
] as const;

type QuestionInteractionRow = typeof issueThreadInteractions.$inferSelect;
type DeliveryRow = typeof issueQuestionResponseDeliveries.$inferSelect;
type Heartbeat = Pick<
  ReturnType<typeof heartbeatService>,
  "wakeup" | "cancelRun"
>;
type QuestionResponseSteer = (input: {
  runId: string;
  message: string;
  correlationId: string;
}) => Promise<{ turnId?: string | null }>;
type NativeQuestionResponseResolver = (
  interaction: AskUserQuestionsInteraction,
) => Promise<"not_native" | "pending" | "queued">;

type WakeRow = typeof agentWakeupRequests.$inferSelect;
/** The wake that carries a card's answer. The message it names is the one its card came from: a turn has read that message already. */
export const isAnswerWake = (wake: Pick<WakeRow, "idempotencyKey">) => wake.idempotencyKey?.startsWith(DELIVERY_CORRELATION_PREFIX) === true;
const heldByStop = sql`${agentWakeupRequests.status} = 'cancelled' and ${agentWakeupRequests.payload} ? 'heldByPersonStop'`;

/**
 * Fork: a person's Stop takes back what they had waiting, but an answer to a card has no input box to go back to. It is kept: its wake is
 * cancelled, so nothing starts for it, and names the stopped run (`heldByPersonStop`) until the person's next step takes it along
 * (takeHeldAnswers). Another person's answer, one given after the press, one in a connected chat and one on its way into the turn are left as
 * they are; one the turn has read is not kept. The caller holds the task, these wakes and the run, and no turn was given the wakes.
 * Ours: the turn that asked goes on after its question, so it can look at its card. That says nothing about whether it has taken the answer up: it's kept.
 * So is one that the stopped turn was told to leave to the next.
 */
export async function holdStoppedAnswers(tx: Pick<Db, "update">, wakes: WakeRow[],
  stop: { runId: string; userId: string; pressedAt: string; received: string[] }) {
  const own = wakes.filter(wake => isAnswerWake(wake) && wake.requestedByActorType === "user" && wake.requestedByActorId === stop.userId &&
    wake.payload?.externalChatContinuation !== true && !Object.keys(record(wake.payload?.queuedSteeringReservations)).length &&
    !stop.received.includes(String(wake.payload?.interactionId)));
  if (!own.length) return;
  const { payload, companyId } = agentWakeupRequests, at = new Date();
  await tx.update(agentWakeupRequests).set({ status: "cancelled", runId: null, finishedAt: at, updatedAt: at,
    payload: sql`case when exists (select 1 from heartbeat_run_events seen where seen.company_id = ${companyId} and seen.run_id = ${stop.runId}
        and seen.event_type = 'interaction.response_read' and seen.payload->>'interactionId' = ${payload}->>'interactionId'
        and seen.payload->>'status' = 'answered' and not exists (select 1 from issue_thread_interactions asked where asked.company_id = ${companyId}
          and asked.id::text = ${payload}->>'interactionId' and (asked.source_run_id = ${stop.runId}::uuid
            or ${toldToLeaveAnswer(own[0]!.companyId, sql`${stop.runId}::uuid`, sql`asked.resolved_at`)}))) then ${payload}
      else ${payload} || ${JSON.stringify({ heldByPersonStop: stop.runId })}::jsonb end`,
  }).where(and(wakeOfNoUnknownAnswer, inArray(agentWakeupRequests.id, own.map(wake => wake.id)), sql`exists (select 1 from issue_thread_interactions card
    where card.company_id = ${companyId} and card.id::text = ${payload}->>'interactionId' and card.resolved_at <= ${stop.pressedAt}::timestamptz)`));
}

type AnswerStep = { companyId: string; wakeId: string; context: Record<string, unknown>; responsibleUserId: string };
type AnswerRelease = { companyId: string; agentId: string; issueId: string; runId: string };

// A failed run can still have delivered its input. Use the same evidence at release and
// at admission, whichever takes the issue lock first. The run alias here is h.
const mayHaveRead = (card: string | ReturnType<typeof sql>) => sql`
  -- A proved local refusal never sent the order. A lost acknowledgement might have.
  (h.runtime_mode is distinct from 'native' and (h.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb
    or (h.runtime_mode_resolved_at is not null and h.started_at is not null)))
  or (h.error_code is distinct from 'native_turn_start_refused' and h.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb)
  or h.result_json#>'{executionRecovery,providerWorkStarted}' = 'true'::jsonb
  or exists (select 1 from native_run_results result where result.company_id = h.company_id and result.run_id = h.id)
  or exists (select 1 from heartbeat_run_events turn where turn.company_id = h.company_id and turn.run_id = h.id
    and ((turn.event_type like 'turn.%' and (turn.event_type <> 'turn.submitted' or h.error_code is distinct from 'native_turn_start_refused'))
      or turn.event_type like 'tool.%' or turn.event_type like 'semantic_tool.%'
      or turn.event_type like 'item.%' or turn.event_type in ('provider.event', 'provider.rpc_result', 'run.result.proposed')
      or (turn.event_type = 'interaction.response_read' and turn.payload->>'interactionId' = ${card}
        and turn.payload->>'status' = 'answered')))`;

// Only a reservation made here, for this run's own message. A newer server's
// reservation (stopHeldAnswerIds alone) must never be claimed by this server.
const ownReservation = sql`d.status = 'reserved' and d.delivery_mode = 'coalesced'
  and d.company_id = h.company_id and d.target_run_id = h.id
  and to_jsonb(d)->>'held_at' is not null and to_jsonb(d)->>'authorizing_receipt_id' = h.wakeup_request_id::text
  and h.context_snapshot->'savedInteractionIds' ? d.interaction_id::text`;

/** The request stays deferred until the turn is heard. A server change before
 * release can therefore return the reservation to held without rebuilding it. */
export async function finishCarriedAnswers(tx: Pick<Db, "execute">, companyId: string, runId: string, accepted = false) {
  const heard = accepted ? sql`true` : sql`(h.status = 'succeeded' or ${mayHaveRead(sql`d.interaction_id::text`)}) is true`;
  const rows = await tx.execute(sql`with owned as (
    select d.id, ${heard} as heard from issue_question_response_deliveries d join heartbeat_runs h on d.target_run_id = h.id
    where h.company_id = ${companyId} and h.id = ${runId} and ${ownReservation} for update of d
  ), settled as (
    update issue_question_response_deliveries d set
      status = case when owned.heard then 'delivered' else 'held' end,
      target_run_id = case when owned.heard then d.target_run_id end,
      acknowledged_at = case when owned.heard then now() end,
      updated_at = now(), attempt_count = d.attempt_count + 1
    from owned where d.id = owned.id returning d.status, d.correlation_id, d.issue_id
  ), joined as (
    update agent_wakeup_requests w set status = 'coalesced', run_id = ${runId}, finished_at = now(), updated_at = now()
    from settled s where s.status = 'delivered' and w.company_id = ${companyId} and w.idempotency_key = s.correlation_id
      and w.payload->>'issueId' = s.issue_id::text and w.payload#>>'{executionWait,reason}' = 'person_stop_answer'
      and w.status = 'deferred_issue_execution' and w.run_id is null
  ) select 1 from settled where status = 'held' limit 1`);
  return rows.length > 0;
}

/** Both sides of the race take the task lock. Admission can win before release, or find a wake
 * an older server left bound. A Stop belongs to the person; an ordinary failure belongs to the task. */
async function unheardAnswers(tx: Db, input: AnswerStep | AnswerRelease) {
  const w = agentWakeupRequests, step = alias(w, "next_step"), r = heartbeatRuns;
  // A startup cancellation alone can also be a timeout or a budget pause.
  const stopped = sql`(${r.resultJson}->>'cancelledByActorType' in ('user', 'board') or ${r.resultJson}->>'cancelledByUserId' is not null
    or ${r.resultJson}#>>'{cancellation,source}' = 'operator' or ${r.resultJson}#>>'{startupCancellation,requestedBy,type}' = 'board'
    or ${r.resultJson} ?| array['personStop', 'personStopHeld'] or exists (select 1 from person_stop_receipts s where s.run_id = ${r.id})) is true`;
  const ended = inArray(r.status, ["failed", "timed_out", "interrupted", "cancelled"]);
  const projected = sql<boolean>`${w.payload}#>>'{executionWait,reason}' is not distinct from 'person_stop_answer'`;
  const query = tx.select({ id: w.id, runId: w.runId, payload: w.payload, adapterType: agents.adapterType, projected }).from(w)
    .innerJoin(agents, and(eq(agents.id, w.agentId), eq(agents.companyId, w.companyId)))
    .leftJoin(r, and(eq(r.id, w.runId), eq(r.companyId, w.companyId), eq(r.agentId, w.agentId),
      sql`coalesce(${r.nativeIssueId}::text, ${r.issueId}::text, ${r.contextSnapshot}->>'issueId') = ${w.payload}->>'issueId'`));
  const fallen = and(ended, sql`not (${stopped})`);
  const deferred = and(isNull(w.runId), eq(w.status, "deferred_issue_execution"));
  const waiting = and(deferred, sql`${w.payload} ? 'answerRetryOfRunId'`);
  const samePerson = and(eq(step.requestedByActorType, "user"), eq(step.requestedByActorId, w.requestedByActorId));
  const ownStop = and(samePerson, or(and(ended, stopped), heldByStop));
  const eligible = or(and(projected, samePerson, deferred),
    and(sql`not (${projected})`, or(fallen, waiting, ownStop)));
  const scoped = "wakeId" in input ? query.innerJoin(step, and(eq(step.companyId, w.companyId), eq(step.id, input.wakeId),
    eq(step.agentId, w.agentId), sql`${step.id} <> ${w.id} and coalesce(${step.payload}->>'issueId', ${compactLine(input.context.issueId)}::text) = ${w.payload}->>'issueId'`,
    eq(w.requestedByActorId, input.responsibleUserId), eligible)) : query;
  const held = await scoped.where(and(eq(w.companyId, input.companyId), eq(w.requestedByActorType, "user"),
      "runId" in input ? and(sql`not (${projected})`, eq(w.runId, input.runId), eq(w.agentId, input.agentId), sql`${w.payload}->>'issueId' = ${input.issueId}`, fallen) : undefined,
      sql`${w.idempotencyKey} like 'question-response:%' and ${w.idempotencyKey} = 'question-response:' || (${w.payload}->>'interactionId')
        and ${w.payload}->>'interactionStatus' = 'answered' and ${w.payload}->'externalChatContinuation' is distinct from 'true'::jsonb
        and coalesce(${w.payload}->'queuedSteeringReservations', '{}'::jsonb) = '{}'::jsonb`,
      or(projected, and(wakeOfNoUnknownAnswer, sql`not exists (select 1 from issue_question_response_deliveries d where d.company_id = ${w.companyId}
        and d.interaction_id = ${canonicalExecutionUuid(sql`${w.payload}->>'interactionId'`)} and (d.status = 'failed' or d.delivery_mode = 'steered'))`)),
      sql`not exists (select 1 from agent_wakeup_requests other where other.company_id = ${w.companyId} and other.idempotency_key = ${w.idempotencyKey}
        and other.id <> ${w.id} and other.idempotency_key like 'question-response:%' and other.status not in ('skipped', 'failed', 'cancelled'))`,
      sql`not exists (select 1 from issue_comments said where said.company_id = ${w.companyId}
        and said.id = ${canonicalExecutionUuid(sql`${"context" in input ? compactLine(input.context.wakeCommentId) : null}::text`)} and btrim(said.body, ${RESET_WHITESPACE}) = '/new')`,
      // An answer from before a '/new' belongs to the conversation that ended there.
      sql`not exists (select 1 from issue_comments reset where reset.company_id = ${w.companyId} and reset.issue_id = ${canonicalExecutionUuid(sql`${w.payload}->>'issueId'`)}
        and btrim(reset.body, ${RESET_WHITESPACE}) = '/new' and reset.created_at > ${w.requestedAt})`))
    .orderBy(asc(w.requestedAt), asc(w.id)).for("update", { of: w });
  if (!held.length) return held;
  const { readQueuedInteractionResponse } = await import("./queued-interaction-response.js");
  const owed: typeof held = [];
  for (const answer of held) {
    const issueId = String(answer.payload?.issueId), card = String(answer.payload?.interactionId);
    if (owed.some(other => other.payload?.interactionId === card)) continue;
    if (answer.projected) {
      // A newer server reserves by updating this same held row. Lock and recheck it before
      // including the card in a run. Read optional columns through JSON on an older schema.
      if (answer.payload?.mutation !== "interaction") continue;
      const [locked] = await tx.execute(sql`select d.id from issue_question_response_deliveries d
        join issue_thread_interactions i on i.company_id = d.company_id and i.issue_id = d.issue_id and i.id = d.interaction_id
        where d.company_id = ${input.companyId} and d.issue_id::text = ${issueId} and d.correlation_id = ${`question-response:${card}`}
          and i.id::text = ${card} and i.resolved_by_user_id = to_jsonb(d)->>'answering_user_id' and i.resolved_by_agent_id is null
          and to_jsonb(d)->>'held_at' is not null and to_jsonb(d) ? 'authorizing_receipt_id'
          -- Reassignment can recreate the wake after a reset. The card still predates it.
          and not exists (select 1 from issue_comments reset where reset.company_id = d.company_id and reset.issue_id = d.issue_id
            and btrim(reset.body, ${RESET_WHITESPACE}) = '/new' and reset.created_at > i.created_at)
          and (d.status = 'held' or exists (select 1 from heartbeat_runs h where ${ownReservation}
            and h.status in ('failed', 'timed_out', 'interrupted', 'cancelled') and (${mayHaveRead(card)}) is not true))
          and ${"wakeId" in input ? sql`exists (select 1 from issue_comments c where c.company_id = d.company_id and c.issue_id = d.issue_id
            and c.id = ${canonicalExecutionUuid(sql`${compactLine(input.context.wakeCommentId)}::text`)}
            and c.author_user_id = ${input.responsibleUserId} and c.author_user_id = i.resolved_by_user_id and c.author_agent_id is null
            and c.author_type = 'user' and c.deleted_at is null and c.conversation_session_generation is null
            and c.created_at >= (to_jsonb(d)->>'held_at')::timestamptz)` : sql`true`}
        for update of d`);
      if (!locked) continue;
    }
    // Try the bound run first, but a retry may have replaced the actual taker. Order only IDs,
    // then open one context at a time until we have proof (including on older, failed runs).
    const [taker] = await tx.execute(sql`
      with candidates as materialized (
        select ${answer.runId}::uuid as id
        union all
        (select id from heartbeat_runs where company_id = ${input.companyId} and context_snapshot->>'issueId' = ${issueId}
          and id is distinct from ${answer.runId}::uuid order by created_at desc)
      )
      select id from candidates c where exists (
        select 1 from heartbeat_runs h where h.company_id = ${input.companyId} and h.id = c.id
          and (h.id = ${answer.runId}::uuid or h.context_snapshot->'interactionIds' ? ${card}
            or (h.context_snapshot->>'interactionId' = ${card} and h.context_snapshot->>'interactionStatus' = 'answered'))
          and (h.status in ('queued', 'running', 'scheduled_retry', 'succeeded')
            or ${mayHaveRead(card)})
        offset 0
      ) limit 1`);
    if (taker) continue;
    const response = await readQueuedInteractionResponse(tx, input.companyId, issueId, answer.payload);
    if (response?.source.interactionKind === "ask_user_questions") owed.push(answer);
  }
  return owed;
}

/** Return the very same receipt to the ordinary release drain once. Its source message
 * was already heard when the card was asked; it is provenance, not another comment. */
export async function returnUnheardAnswers(tx: Db, input: AnswerRelease) {
  const answers = await unheardAnswers(tx, input);
  for (const answer of answers) {
    const payload = withQueuedCommentIdsInWakePayload(answer.payload, []);
    const waiting = Boolean(payload.answerRetryOfRunId);
    delete payload.heldByPersonStop;
    delete payload.wakeCommentId;
    delete payload.wakeCommentIds;
    const { interactionId, sourceRunId, sourceCommentId, carriedQuestionCommentIds } = payload;
    payload._paperclipWakeContext = { ...record(payload._paperclipWakeContext), issueId: input.issueId, taskId: input.issueId,
      source: "issue.interaction.respond", wakeReason: "issue_commented", mutation: "interaction", interactionId,
      interactionKind: "ask_user_questions", interactionStatus: "answered", sourceRunId, sourceCommentId, carriedQuestionCommentIds };
    if (waiting) {
      payload.preDispatchInputOnly = true;
      payload.executionWait = { ...record(payload.executionWait), reason: "answer_waiting",
        message: "The agent couldn't start. Your answer is saved for the next turn." };
    } else payload.answerRetryOfRunId = input.runId;
    const w = agentWakeupRequests;
    if (!waiting) await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: answer.id, immediate: true });
    await tx.update(w).set({ status: "deferred_issue_execution", runId: null, payload, claimedAt: null, finishedAt: null,
      error: null, updatedAt: new Date() }).where(and(eq(w.companyId, input.companyId), eq(w.id, answer.id), eq(w.runId, input.runId)));
  }
  // The queue owns the one repeat. Don't also request a generic recovery of this start.
  return answers.length > 0;
}

/** Under the task lock, take answers with the next fresh or promoted start. Non-Runner adapters read one card per run. */
export async function takeHeldAnswers(tx: Db, next: AnswerStep) {
  const { context } = next, w = agentWakeupRequests;
  const nothing = { context, bind: async (_runId: string) => {} };
  if (context.contextCompactionRequestId || context.antigravitySwarmCommentId || context.chatConversationId || context.externalChatContinuation ||
      String(context.source ?? "").startsWith("chat:")) return nothing;
  const own = compactLine(context.interactionId), owed = await unheardAnswers(tx, next);
  const taken = owed[0]?.adapterType === "paperclip_runner" ? owed : own ? [] : owed.slice(0, 1);
  if (!taken.length) return nothing;
  const cards = taken.map(answer => String(answer.payload?.interactionId));
  const list = (ids: unknown) => Array.isArray(ids) ? ids.filter((id): id is string => typeof id === "string") : [];
  const interactionIds = [...new Set([...cards, ...list(context.interactionIds), ...(own ? [own] : [])])];
  return {
    // A compact resume sends just the primary answer, after the messages. Keep the full framing and the new message's own identity.
    context: { ...context, interactionIds, savedInteractionIds: [...new Set([...list(context.savedInteractionIds), ...cards])],
      ...(own ? {} : { interactionId: cards.at(-1), interactionKind: "ask_user_questions", interactionStatus: "answered" }) },
    bind: async (runId: string) => {
      const at = new Date();
      const projected = taken.filter(answer => answer.projected).map(answer => String(answer.payload?.interactionId));
      // Only a verified newer-schema hold has these columns. Use the same reservation
      // as the other server, including the receipt it will need to seal the answer.
      if (projected.length) await tx.execute(sql`update issue_question_response_deliveries
        set status = 'reserved', delivery_mode = 'coalesced', target_run_id = ${runId}, target_turn_id = null,
          authorizing_receipt_id = ${next.wakeId}, acknowledged_at = null, attempt_count = attempt_count + 1, updated_at = now()
        where company_id = ${next.companyId} and interaction_id = any(${sql.param(projected)}::uuid[])`);
      const ordinary = taken.filter(answer => !answer.projected);
      if (!ordinary.length) return;
      await tx.update(w).set({ status: "coalesced", runId, finishedAt: at, updatedAt: at, error: null,
        // Admission beat release: this is already the next try. Do not grant another if it falls too.
        payload: sql`case when ${w.runId} is not null and not (${w.payload} ? 'answerRetryOfRunId')
          then ${w.payload} || jsonb_build_object('answerRetryOfRunId', ${w.runId}) else ${w.payload} end`,
      }).where(and(eq(w.companyId, next.companyId), inArray(w.id, ordinary.map(answer => answer.id))));
    },
  };
}

export interface QuestionResponseDeliveryEnvelope {
  schema: "paperclip.question_response_delivery.v1";
  interactionId: string;
  sourceRunId: string | null;
  questionSet: PaperclipQuestionSetPayload;
  response: PaperclipQuestionResponse;
}

export interface QuestionResponseDeliveryOutcome {
  deliveryId: string;
  status: DeliveryRow["status"];
  mode: DeliveryRow["deliveryMode"];
  targetRunId: string | null;
  targetTurnId: string | null;
  duplicate: boolean;
}

export interface QuestionResponseDeliveryServiceOptions {
  heartbeat: Heartbeat;
  /** Kept for caller compatibility. The wake queue owns steering decisions. */
  steer?: QuestionResponseSteer;
  /** Resolve the original in-flight native input request before considering a continuation run. */
  resolveNativeQuestion?: NativeQuestionResponseResolver;
  now?: () => Date;
  /** Test-only lease timings. Production callers use the bounded defaults. */
  claimStaleMs?: number;
  claimRefreshMs?: number;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function compactLine(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const normalized = value.replace(/\s+/g, " ").trim();
  return normalized.length > 0 ? normalized : null;
}

function canonicalQuestionSet(
  interaction: Pick<AskUserQuestionsInteraction, "title" | "payload">,
): PaperclipQuestionSetPayload {
  if (interaction.payload.questionSet)
    return structuredClone(interaction.payload.questionSet);
  return {
    schema: "paperclip.question_set.v1",
    ...(interaction.title ? { title: interaction.title } : {}),
    ...(interaction.payload.submitLabel
      ? { submitLabel: interaction.payload.submitLabel }
      : {}),
    questions: interaction.payload.questions.map((question) => {
      const customOption = question.options.find(
        (option) => option.freeText === true,
      );
      return {
        id: question.id,
        prompt: question.prompt,
        ...(question.helpText ? { helpText: question.helpText } : {}),
        required: question.required === true,
        answerMode:
          question.selectionMode === "multi"
            ? ("multi_select" as const)
            : ("single_select" as const),
        options: question.options
          .filter((option) => option.freeText !== true)
          .map((option) => ({
            id: option.id,
            label: option.label,
            ...(option.description ? { description: option.description } : {}),
          })),
        ...(customOption
          ? {
              customAnswer: {
                enabled: true as const,
                label: customOption.label,
                ...(customOption.description
                  ? { placeholder: customOption.description }
                  : {}),
              },
            }
          : {}),
      };
    }),
  };
}

export function buildQuestionResponseDeliveryEnvelope(
  interaction: AskUserQuestionsInteraction,
): QuestionResponseDeliveryEnvelope {
  if (
    interaction.status !== "answered" ||
    !interaction.result ||
    interaction.result.cancelled === true
  ) {
    throw new Error("question_response_interaction_not_answered");
  }
  const questionSet = canonicalQuestionSet(interaction);
  const questionById = new Map(
    questionSet.questions.map((question) => [question.id, question]),
  );
  const response: PaperclipQuestionResponse = {
    schema: "paperclip.question_response.v1",
    answers: Object.fromEntries(
      interaction.result.answers.map((answer) => {
        const question = questionById.get(answer.questionId);
        return [
          answer.questionId,
          question?.answerMode === "text"
            ? { ...(answer.otherText ? { text: answer.otherText } : {}) }
            : {
                selectedOptionIds: answer.optionIds,
                ...(answer.otherText ? { customText: answer.otherText } : {}),
              },
        ];
      }),
    ),
  };
  return {
    schema: "paperclip.question_response_delivery.v1",
    interactionId: interaction.id,
    sourceRunId: interaction.sourceRunId ?? null,
    questionSet,
    response,
  };
}

function questionAnswerLines(
  envelope: QuestionResponseDeliveryEnvelope,
): string[] {
  const lines: string[] = [];
  for (const question of envelope.questionSet.questions) {
    const answer = envelope.response.answers[question.id];
    if (!answer) continue;
    const optionLabelById = new Map(
      (question.options ?? []).map((option) => [option.id, option.label]),
    );
    const values = (answer.selectedOptionIds ?? []).map(
      (optionId) => optionLabelById.get(optionId) ?? optionId,
    );
    const text = compactLine(answer.text);
    const customText = compactLine(answer.customText);
    if (text) values.push(text);
    if (customText) values.push(customText);
    const header = compactLine(question.header);
    const prompt = compactLine(question.prompt);
    const label =
      header && prompt && header !== prompt
        ? `${header} — ${prompt}`
        : (header ?? prompt ?? question.id);
    lines.push(`- ${label}: ${values.join(", ") || "No answer"}`);
  }
  return lines;
}

export function formatQuestionResponseSummary(
  envelope: QuestionResponseDeliveryEnvelope,
): string {
  const lines = questionAnswerLines(envelope);
  return lines.length > 0
    ? ["Resolved questions and answers:", ...lines].join("\n")
    : "Resolved questions and answers.";
}

export function formatDurableQuestionResponseSummary(
  interaction: AskUserQuestionsInteraction,
): string {
  const existing = compactLine(interaction.result?.summaryMarkdown);
  return (
    existing ??
    formatQuestionResponseSummary(
      buildQuestionResponseDeliveryEnvelope(interaction),
    )
  );
}

export function formatQuestionResponseSteeringMessage(
  envelope: QuestionResponseDeliveryEnvelope,
): string {
  const lines = questionAnswerLines(envelope);
  return lines.length > 0
    ? ["Answered questions", "", ...lines].join("\n")
    : "Answered questions";
}

function hydrateQuestionInteraction(
  row: QuestionInteractionRow,
): AskUserQuestionsInteraction {
  return {
    ...row,
    kind: "ask_user_questions",
    status: row.status as AskUserQuestionsInteraction["status"],
    continuationPolicy:
      row.continuationPolicy as AskUserQuestionsInteraction["continuationPolicy"],
    resolverPolicy: row.effectiveResolverPolicy,
    requestedResolverPolicy: row.requestedResolverPolicy,
    effectiveResolverPolicy: row.effectiveResolverPolicy,
    resolverPolicyProvenance: row.resolverPolicyProvenance,
    effectiveResolverPolicySource: row.effectiveResolverPolicySource,
    legacyResolverPolicyAliases: { requested: null, effective: null },
    payload: row.payload as AskUserQuestionsInteraction["payload"],
    result: row.result as AskUserQuestionsInteraction["result"],
  };
}

export function questionResponseDeliveryValues(
  interaction: AskUserQuestionsInteraction,
) {
  const envelope = buildQuestionResponseDeliveryEnvelope(interaction);
  return {
    companyId: interaction.companyId,
    issueId: interaction.issueId,
    interactionId: interaction.id,
    sourceRunId: interaction.sourceRunId ?? null,
    correlationId: `${DELIVERY_CORRELATION_PREFIX}${interaction.id}`,
    payloadSha256: nativeSha256(envelope),
  };
}

/**
 * An intentional retired question source is not a failed execution incident.
 * This is only a stop classification: the dedicated answer wake still needs
 * its own fresh source/principal attestation before it can execute. Call while
 * holding the task lock; no provider operation or successor is started here.
 */
export async function isRetiredExternalChatQuestionSource(
  database: Db,
  scope: { companyId: string; issueId: string; agentId: string; runId: string },
): Promise<boolean> {
  const source = await database.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, scope.runId),
    eq(heartbeatRuns.companyId, scope.companyId),
    eq(heartbeatRuns.agentId, scope.agentId),
    eq(heartbeatRuns.nativeIssueId, scope.issueId),
    eq(heartbeatRuns.runtimeMode, "native"),
    eq(heartbeatRuns.status, "cancelled"),
    eq(heartbeatRuns.errorCode, "external_chat_continuation"),
  )).limit(1).then(rows => rows[0] ?? null);
  if (!source) return false;
  const result = record(source.resultJson);
  const cancellation = record(result.nativeCancellation);
  const interactionId = result.interactionId;
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  if (
    result.externalChatContinuation !== true ||
    typeof interactionId !== "string" || !uuid.test(interactionId) ||
    cancellation.schema !== "paperclip.native-cancellation.v1" ||
    cancellation.companyId !== scope.companyId ||
    cancellation.runId !== scope.runId ||
    cancellation.issueId !== scope.issueId ||
    cancellation.scope !== "run" ||
    cancellation.dispatchState !== "acknowledged" ||
    typeof cancellation.intentId !== "string" ||
    typeof cancellation.intentAuditId !== "string" || !uuid.test(cancellation.intentAuditId) ||
    typeof cancellation.acknowledgementAuditId !== "string" || !uuid.test(cancellation.acknowledgementAuditId)
  ) return false;
  const interaction = await database.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.id, interactionId),
    eq(issueThreadInteractions.companyId, scope.companyId),
    eq(issueThreadInteractions.issueId, scope.issueId),
    eq(issueThreadInteractions.createdByAgentId, scope.agentId),
    eq(issueThreadInteractions.sourceRunId, scope.runId),
    eq(issueThreadInteractions.kind, "ask_user_questions"),
    eq(issueThreadInteractions.status, "answered"),
  )).limit(1).then(rows => rows[0] ?? null);
  if (!interaction) return false;
  let expected: ReturnType<typeof questionResponseDeliveryValues>;
  try {
    expected = questionResponseDeliveryValues(hydrateQuestionInteraction(interaction));
  } catch {
    return false;
  }
  const delivery = await database.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries).where(and(
    eq(issueQuestionResponseDeliveries.companyId, scope.companyId),
    eq(issueQuestionResponseDeliveries.issueId, scope.issueId),
    eq(issueQuestionResponseDeliveries.interactionId, interactionId),
    eq(issueQuestionResponseDeliveries.sourceRunId, scope.runId),
    eq(issueQuestionResponseDeliveries.correlationId, expected.correlationId),
    eq(issueQuestionResponseDeliveries.payloadSha256, expected.payloadSha256),
  )).limit(1);
  if (!delivery.length) return false;
  const audits = await database.select().from(activityLog).where(and(
    eq(activityLog.companyId, scope.companyId),
    eq(activityLog.agentId, scope.agentId),
    eq(activityLog.runId, scope.runId),
    eq(activityLog.entityType, "heartbeat_run"),
    eq(activityLog.entityId, scope.runId),
    eq(activityLog.actorType, "system"),
    eq(activityLog.actorId, "native-session-cancellation"),
    inArray(activityLog.id, [cancellation.intentAuditId, cancellation.acknowledgementAuditId]),
  ));
  return audits.some(audit => audit.id === cancellation.intentAuditId &&
    audit.action === "native.cancellation_intent_recorded" &&
    record(audit.details).intentId === cancellation.intentId &&
    record(audit.details).scope === "run") &&
    audits.some(audit => audit.id === cancellation.acknowledgementAuditId &&
      audit.action === "native.cancellation_dispatch_acknowledged" &&
      record(audit.details).intentId === cancellation.intentId &&
      record(audit.details).intentAuditId === cancellation.intentAuditId &&
      record(audit.details).scope === "run");
}

function issueIdFromRun(
  run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot">,
) {
  const context = record(run.contextSnapshot);
  return compactLine(context.issueId) ?? compactLine(context.taskId);
}

function sourceCommentIdFromRun(
  run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot"> | null,
) {
  const context = record(run?.contextSnapshot);
  const batched = Array.isArray(context.wakeCommentIds)
    ? context.wakeCommentIds
        .map((value) => compactLine(value))
        .filter((value): value is string => Boolean(value))
    : [];
  return (
    batched.at(-1) ??
    compactLine(context.wakeCommentId) ??
    compactLine(context.commentId)
  );
}

function hasExternalChatOrigin(
  run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot"> | null,
) {
  const source = compactLine(record(run?.contextSnapshot).source);
  return (
    source?.startsWith("chat:") === true ||
    source === "external_chat.interaction.resolve"
  );
}

function actorForInteraction(interaction: QuestionInteractionRow) {
  if (interaction.resolvedByUserId) {
    return {
      actorType: "user" as const,
      actorId: interaction.resolvedByUserId,
    };
  }
  if (interaction.resolvedByAgentId) {
    return {
      actorType: "agent" as const,
      actorId: interaction.resolvedByAgentId,
    };
  }
  return { actorType: "system" as const, actorId: "question-response-outbox" };
}

/**
 * Ours: an answer that went to the agent by a wake is read and masked again by the run that wake starts, in its preparation
 * (the task's continuation and the wake payload) or at its runtime selection. When that run refuses it (a question or
 * choice id that holds a registered value, or values that cannot be read), the answer was never sent. Every answer that
 * run carried is then failed, bounded as a failed native delivery is, and the person is told once that it was not sent:
 * - a wake-fallback delivery that names the run;
 * - one whose wake was deferred while a turn held the task, so it named no run, and whose wake the run took when it was
 *   promoted (that wake's idempotency key is the interaction's, question-response:ID). It is bound to the run here;
 * - one coalesced into the run, while it was queued.
 * Returns how many it failed.
 */
/**
 * The answer's committed wake wins over a stale coalescing target. Admission can start preparation before
 * wakeup returns to the claimant: only that exact wake can identify a still-delivering fallback.
 */
function carriedByRunCondition(runId: string) {
  const d = issueQuestionResponseDeliveries, w = agentWakeupRequests;
  const answerWake = sql`${w.companyId} = ${d.companyId} and ${w.idempotencyKey} = 'question-response:' || ${d.interactionId}::text`;
  const boundHere = sql`exists (select 1 from ${w} where ${answerWake} and ${w.runId} = ${runId})`;
  const target = or(boundHere, and(eq(d.targetRunId, runId),
    sql`not exists (select 1 from ${w} where ${answerWake} and ${w.runId} is not null and ${w.runId} <> ${runId})`));
  return and(or(
    and(eq(d.status, "delivering"), isNull(d.deliveryMode), boundHere),
    and(eq(d.status, "fallback_queued"), eq(d.deliveryMode, "wake_fallback"), target),
    and(eq(d.status, "delivered"), eq(d.deliveryMode, "coalesced"), target),
    sql`exists (select 1 from issue_question_response_deliveries d join heartbeat_runs h on d.target_run_id = h.id
      where d.id = ${d.id} and h.id = ${runId} and ${ownReservation})`),
    // Reattachment rebuilds today's continuation but reuses the original native input. A later
    // refusal cannot undo an admitted answer or assert non-delivery after a provider turn began.
    sql`exists (select 1 from ${heartbeatRuns} r where r.id = ${runId} and r.company_id = ${d.companyId}
      and not coalesce(r.runner_profile_json #> '{nativeOpeningHumanResponses,bootstrap}' ? ${d.interactionId}::text, false)
      and not coalesce(r.runner_profile_json #> '{nativeOpeningHumanResponses,resume}' ? ${d.interactionId}::text, false)
      and not coalesce(r.runner_profile_json #> '{nativeExecutionInput,interactionResponses}'
        @> jsonb_build_array(jsonb_build_object('interactionId', ${d.interactionId}::text)), false)
      and not exists (select 1 from ${heartbeatRunEvents} e where e.company_id = r.company_id and e.run_id = r.id
        and e.agent_id = r.agent_id and e.source_event_id is not null
        and e.event_type in ('turn.submitted', 'turn.started', 'turn.accepted', 'turn.completed')))`);
}

/** The cards whose answers a run carries (carriedByRunCondition). */
export async function carriedAnswerInteractionIds(db: Db, input: { companyId: string; runId: string }) {
  const d = issueQuestionResponseDeliveries;
  const rows = await db.selectDistinct({ interactionId: d.interactionId }).from(d)
    .where(and(eq(d.companyId, input.companyId), carriedByRunCondition(input.runId)));
  return rows.map(row => row.interactionId);
}

export async function failRefusedWakeAnswers(db: Db, input: { companyId: string; runId: string; errorCode: string;
  /** Only the answers to these cards (a continuation that left them out, withheld-answers.ts); otherwise all it carried. */
  interactionIds?: string[] }) {
  const publications: ActivityPublication[] = [];
  const at = new Date();
  const d = issueQuestionResponseDeliveries;
  const carriedByRun = carriedByRunCondition(input.runId);
  const cards = input.interactionIds ? inArray(d.interactionId, input.interactionIds) : undefined;
  const failed = await db.transaction(async (tx) => {
    const candidates = await tx.select({ id: d.id, issueId: d.issueId, status: d.status }).from(d)
      .where(and(eq(d.companyId, input.companyId), carriedByRun, cards));
    if (candidates.length === 0) return 0;
    // The notice writes a comment, which locks the issue: take it first, as recordTerminal does.
    for (const issueId of [...new Set(candidates.map(row => row.issueId))].sort()) {
      await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId))).for("update");
    }
    // A failed claim is terminal too: the claimant's status/generation fence will read back this result.
    for (const issueId of new Set(candidates.filter(row => row.status === "delivering").map(row => row.issueId))) {
      await notifyChatRunMilestones(tx, { companyId: input.companyId, issueId });
    }
    const rows = await tx.update(d).set({ status: "failed", targetRunId: input.runId, lastErrorCode: input.errorCode,
      deliveryMode: sql`case when ${d.status} = 'delivering' or ${d.targetRunId} <> ${input.runId} then 'wake_fallback' else ${d.deliveryMode} end`,
      acknowledgedAt: null, errorCount: sql`${d.errorCount} + 1`, updatedAt: at })
      .where(and(eq(d.companyId, input.companyId), inArray(d.id, candidates.map(row => row.id)), carriedByRun, cards))
      .returning();
    for (const row of rows) {
      await logActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system", actorId: "question-response-delivery",
        runId: input.runId, action: "issue.question_response_delivery_failed", entityType: "issue", entityId: row.issueId,
        details: { deliveryId: row.id, interactionId: row.interactionId, targetRunId: input.runId, deliveryStatus: "failed",
          deliveryMode: row.deliveryMode, errorCode: input.errorCode } }, publications);
      await writeUnmaskableAnswerNotice(tx as unknown as Db, { companyId: input.companyId, issueId: row.issueId,
        interactionId: row.interactionId, reason: input.errorCode }, publications);
    }
    return rows.length;
  });
  for (const publication of publications) publishActivity(publication);
  return failed;
}

export function questionResponseDeliveryService(
  db: Db,
  options: QuestionResponseDeliveryServiceOptions,
) {
  const resolveNativeQuestion = options.resolveNativeQuestion;
  const now = options.now ?? (() => new Date());
  const claimStaleMs = Math.max(
    2,
    options.claimStaleMs ?? DELIVERY_CLAIM_STALE_MS,
  );
  const claimRefreshMs = Math.max(
    1,
    Math.min(
      options.claimRefreshMs ?? DELIVERY_CLAIM_REFRESH_MS,
      Math.floor(claimStaleMs / 2),
    ),
  );

  async function claim(interactionId: string): Promise<DeliveryRow | null> {
    const claimAt = now();
    return db.transaction(async (tx) => {
      const current = await tx
        .select()
        .from(issueQuestionResponseDeliveries)
        .where(eq(issueQuestionResponseDeliveries.interactionId, interactionId))
        .for("update")
        .limit(1)
        .then((rows) => rows[0] ?? null);
      if (
        !current ||
        !SENDABLE_ANSWER_STATES.includes(current.status)
      )
        return null;
      if (
        current.status === "delivering" &&
        current.lastAttemptAt &&
        current.lastAttemptAt.getTime() > claimAt.getTime() - claimStaleMs
      )
        return null;
      if (current.status !== "delivering") {
        await notifyChatRunMilestones(tx, { companyId: current.companyId, issueId: current.issueId });
      }
      return tx
        .update(issueQuestionResponseDeliveries)
        .set({
          status: "delivering",
          attemptCount: sql`${issueQuestionResponseDeliveries.attemptCount} + 1`,
          lastAttemptAt: claimAt,
          updatedAt: claimAt,
        })
        .where(eq(issueQuestionResponseDeliveries.id, current.id))
        .returning()
        .then((rows) => rows[0] ?? null);
    });
  }

  async function terminalOutcome(
    interactionId: string,
  ): Promise<QuestionResponseDeliveryOutcome | null> {
    const row = await db
      .select()
      .from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.interactionId, interactionId))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (
      !row ||
      !ENDED_ANSWER_STATES.includes(row.status)
    )
      return null;
    return {
      deliveryId: row.id,
      status: row.status,
      mode: row.deliveryMode,
      targetRunId: row.targetRunId,
      targetTurnId: row.targetTurnId,
      duplicate: true,
    };
  }

  async function recordTerminal(input: {
    delivery: DeliveryRow;
    interaction: QuestionInteractionRow;
    status: "delivered" | "fallback_queued" | "failed";
    mode: "steered" | "coalesced" | "wake_fallback" | null;
    targetRunId: string | null;
    targetTurnId?: string | null;
    adapter: string;
    errorCode?: string | null;
    ordinaryFallback?: boolean;
    /** A deterministic failure still counts as this claim's one failed attempt. */
    countError?: boolean;
  }): Promise<QuestionResponseDeliveryOutcome> {
    const at = now();
    const noticePublications: ActivityPublication[] = [];
    const tellsNotSent = input.status === "failed" && input.errorCode != null && PROVIDER_INPUT_NOT_SENT_CODES.includes(input.errorCode);
    const updated = await db.transaction(async (tx) => {
      // The notice writes a comment, which locks the issue: take it FIRST, before the delivery row's run references,
      // the order a Stop takes them (issue, then run), so the two never wait on each other.
      if (tellsNotSent) await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.id, input.interaction.issueId), eq(issues.companyId, input.interaction.companyId))).for("update");
      await notifyChatRunMilestones(tx, { companyId: input.delivery.companyId, issueId: input.delivery.issueId });
      const row = await tx
        .update(issueQuestionResponseDeliveries)
        .set({
          status: input.status,
          deliveryMode: input.mode,
          targetRunId: input.targetRunId,
          targetTurnId: input.targetTurnId ?? null,
          acknowledgedAt: input.status === "failed" ? null : at,
          lastErrorCode: input.errorCode ?? null,
          ...(input.countError ? { errorCount: sql`${issueQuestionResponseDeliveries.errorCount} + 1` } : {}),
          updatedAt: at,
        })
        .where(
          and(
            eq(issueQuestionResponseDeliveries.id, input.delivery.id),
            eq(issueQuestionResponseDeliveries.status, "delivering"),
            eq(
              issueQuestionResponseDeliveries.attemptCount,
              input.delivery.attemptCount,
            ),
          ),
        )
        .returning()
        .then((rows) => rows[0] ?? null);
      if (!row) return null;
      // What the card's own turn held on it: carried by the answer's wake, or, with no such wake, given back once.
      if (input.interaction.sourceRunId) {
        await settleHeldOnAnswer(tx as unknown as Db, { companyId: input.interaction.companyId, cardId: input.interaction.id,
          runId: input.interaction.sourceRunId, now: at,
          wakeKey: input.status !== "failed" && (input.mode === "wake_fallback" || input.mode === "coalesced")
            ? `question-response:${input.interaction.id}` : null });
      }
      await logActivity(tx as unknown as Db, {
        companyId: input.interaction.companyId,
        actorType: "system",
        actorId: "question-response-delivery",
        agentId: input.interaction.resolvedByAgentId,
        runId: input.targetRunId,
        action:
          input.status === "failed"
            ? "issue.question_response_delivery_failed"
            : "issue.question_response_delivered",
        entityType: "issue",
        entityId: input.interaction.issueId,
        details: {
          deliveryId: row.id,
          interactionId: input.interaction.id,
          sourceRunId: input.interaction.sourceRunId,
          targetRunId: input.targetRunId,
          targetTurnId: input.targetTurnId ?? null,
          correlationId: row.correlationId,
          payloadSha256: row.payloadSha256,
          deliveryStatus: input.status,
          deliveryMode: input.mode,
          adapter: input.adapter,
          errorCode: input.errorCode ?? null,
        },
      });
      // Ours: an answer that could not be masked is never sent; the person learns it was not, in this same commit.
      if (tellsNotSent) {
        // A plain message cannot resolve a provider's open question. Release the waiting run through the same
        // durable cancellation path as a withdrawn question, atomically with the refusal. Never invent an answer.
        const { requestNativeQuestionRunCancellation } = await import("./native-runtime/native-question-bridge.js");
        await requestNativeQuestionRunCancellation(tx, input.interaction, {
          kind: "interaction_cancelled", interactionId: input.interaction.id,
        }, { onlyIfPending: true });
        await writeUnmaskableAnswerNotice(tx as unknown as Db, { companyId: input.interaction.companyId,
          issueId: input.interaction.issueId, interactionId: input.interaction.id, reason: input.errorCode ?? undefined }, noticePublications);
      }
      return row;
    });
    for (const publication of noticePublications) publishActivity(publication);

    const persisted =
      updated ??
      (await db
        .select()
        .from(issueQuestionResponseDeliveries)
        .where(eq(issueQuestionResponseDeliveries.id, input.delivery.id))
        .limit(1)
        .then((rows) => rows[0] ?? null));
    const result: DeliveryRow = persisted ?? input.delivery;
    if (updated) {
      const { companyId, issueId, id: interactionId, createdByAgentId: agentId } = input.interaction;
      if (input.ordinaryFallback && updated.status === "fallback_queued" && updated.deliveryMode === "wake_fallback" &&
          input.interaction.resolvedByUserId && !input.interaction.resolvedByAgentId && agentId && !crossProcessWorkEnabled()) {
        // Either claimant can commit; the typed head is not eligible until then.
        void import("../modules/wake-queue/index.js")
          .then(({ reconsiderQueuedCommentSteering }) => reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId }))
          .catch(() => logger.warn({ issueId, interactionId }, "question response steering could not start; answer remains queued"));
      }
      getTelemetryClient()?.trackDynamic("question_response.delivery", {
        adapter: input.adapter,
        outcome: input.mode ?? "failed",
      });
    }
    return {
      deliveryId: result.id,
      status: result.status,
      mode: result.deliveryMode,
      targetRunId: result.targetRunId,
      targetTurnId: result.targetTurnId,
      duplicate: !updated,
    };
  }

  async function releaseForRetry(
    delivery: DeliveryRow,
    errorCode: string,
    options: { bounded: boolean } = { bounded: true },
  ) {
    const at = now();
    const nextErrorCount = delivery.errorCount + (options.bounded ? 1 : 0);
    const exhausted =
      options.bounded && nextErrorCount >= MAX_DELIVERY_ATTEMPTS;
    await db.transaction(async (tx) => {
      const ownedClaim = and(
        eq(issueQuestionResponseDeliveries.id, delivery.id),
        eq(issueQuestionResponseDeliveries.status, "delivering"),
        eq(issueQuestionResponseDeliveries.attemptCount, delivery.attemptCount),
      );
      const [current] = await tx.select({ id: issueQuestionResponseDeliveries.id })
        .from(issueQuestionResponseDeliveries).where(ownedClaim).for("update");
      if (!current) return;
      if (!exhausted) {
        await notifyChatRunMilestones(tx, { companyId: delivery.companyId, issueId: delivery.issueId });
      }
      await tx.update(issueQuestionResponseDeliveries)
        .set({
          // Keep an exhausted claim owned until recordTerminal commits its outcome.
          status: exhausted ? "delivering" : "pending",
          ...(options.bounded ? { errorCount: nextErrorCount } : {}),
          lastErrorCode: errorCode,
          updatedAt: at,
        })
        .where(ownedClaim);
    });
    return exhausted;
  }

  async function withClaimLease<T>(
    delivery: DeliveryRow,
    operation: () => Promise<T>,
  ): Promise<T> {
    let stopped = false;
    let renewal = Promise.resolve();
    const timer = setInterval(() => {
      renewal = renewal
        .then(async () => {
          if (stopped) return;
          const renewedAt = now();
          const renewed = await db
            .update(issueQuestionResponseDeliveries)
            .set({
              lastAttemptAt: renewedAt,
              updatedAt: renewedAt,
            })
            .where(
              and(
                eq(issueQuestionResponseDeliveries.id, delivery.id),
                eq(issueQuestionResponseDeliveries.status, "delivering"),
                eq(
                  issueQuestionResponseDeliveries.attemptCount,
                  delivery.attemptCount,
                ),
              ),
            )
            .returning({ id: issueQuestionResponseDeliveries.id });
          if (renewed.length === 0) stopped = true;
        })
        .catch((error) => {
          logger.warn(
            { err: error, deliveryId: delivery.id },
            "question response claim lease renewal failed",
          );
        });
    }, claimRefreshMs);
    timer.unref?.();
    let result: T | undefined;
    let operationError: unknown;
    try {
      result = await operation();
    } catch (error) {
      operationError = error;
    } finally {
      stopped = true;
      clearInterval(timer);
      await renewal;
    }

    // `attemptCount` is the claim generation. A stale worker must not continue
    // after a sweep has reclaimed the row for a newer attempt, even if its
    // external side effect eventually resolves. Confirm ownership after the
    // side effect so a rejected native steer cannot fall through to a second
    // wake after losing its claim.
    let ownsClaim = false;
    try {
      ownsClaim = await db
        .select({ id: issueQuestionResponseDeliveries.id })
        .from(issueQuestionResponseDeliveries)
        .where(
          and(
            eq(issueQuestionResponseDeliveries.id, delivery.id),
            eq(issueQuestionResponseDeliveries.status, "delivering"),
            eq(
              issueQuestionResponseDeliveries.attemptCount,
              delivery.attemptCount,
            ),
          ),
        )
        .limit(1)
        .then((rows) => rows.length === 1);
    } catch (error) {
      logger.warn(
        { err: error, deliveryId: delivery.id },
        "question response claim ownership check failed",
      );
      throw new DeliveryClaimUnavailableError();
    }
    if (!ownsClaim) throw new DeliveryClaimUnavailableError();
    if (operationError !== undefined) throw operationError;
    return result as T;
  }

  async function findDurableWakeRequest(input: {
    companyId: string;
    idempotencyKey: string;
  }) {
    const request = await db
      .select({
        agentId: agentWakeupRequests.agentId,
        id: agentWakeupRequests.id,
        runId: agentWakeupRequests.runId,
        status: agentWakeupRequests.status,
      })
      .from(agentWakeupRequests)
      .where(
        and(
          eq(agentWakeupRequests.companyId, input.companyId),
          eq(agentWakeupRequests.idempotencyKey, input.idempotencyKey),
          // An answer a Stop kept is saved too: a second wake for it would start by itself.
          or(inArray(agentWakeupRequests.status, [
            ...DURABLE_WAKE_REQUEST_STATUSES,
          ]), heldByStop),
        ),
      )
      .orderBy(desc(agentWakeupRequests.createdAt))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (!request?.runId) return request ? { request, run: null } : null;
    const run = await db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, request.runId),
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.agentId, request.agentId),
        ),
      )
      .limit(1)
      .then((rows) => rows[0] ?? null);
    return { request, run };
  }

  async function deliver(
    interactionId: string,
  ): Promise<QuestionResponseDeliveryOutcome | null> {
    const claimed = await claim(interactionId);
    if (!claimed) return terminalOutcome(interactionId);

    const interaction = await db
      .select()
      .from(issueThreadInteractions)
      .where(
        and(
          eq(issueThreadInteractions.id, interactionId),
          eq(issueThreadInteractions.companyId, claimed.companyId),
          eq(issueThreadInteractions.issueId, claimed.issueId),
        ),
      )
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (
      !interaction ||
      interaction.kind !== "ask_user_questions" ||
      interaction.status !== "answered"
    ) {
      return recordTerminal({
        delivery: claimed,
        interaction:
          interaction ??
          ({
            id: interactionId,
            companyId: claimed.companyId,
            issueId: claimed.issueId,
            sourceRunId: claimed.sourceRunId,
            resolvedByAgentId: null,
          } as QuestionInteractionRow),
        status: "failed",
        mode: null,
        targetRunId: null,
        adapter: "unknown",
        errorCode: "question_response_interaction_invalid",
      });
    }

    const [savedIssue, agent, sourceRun, externalInteractionPublication] =
      await Promise.all([
        db
          .select()
          .from(issues)
          .where(
            and(
              eq(issues.id, interaction.issueId),
              eq(issues.companyId, interaction.companyId),
            ),
          )
          .limit(1)
          .then((rows) => rows[0] ?? null),
        interaction.createdByAgentId
          ? db
              .select({ adapterType: agents.adapterType })
              .from(agents)
              .where(
                and(
                  eq(agents.id, interaction.createdByAgentId),
                  eq(agents.companyId, interaction.companyId),
                ),
              )
              .limit(1)
              .then((rows) => rows[0] ?? null)
          : Promise.resolve(null),
        interaction.sourceRunId
          ? db
              .select()
              .from(heartbeatRuns)
              .where(
                and(
                  eq(heartbeatRuns.id, interaction.sourceRunId),
                  eq(heartbeatRuns.companyId, interaction.companyId),
                ),
              )
              .limit(1)
              .then((rows) => rows[0] ?? null)
          : Promise.resolve(null),
        db
          .select({ id: chatPublications.id })
          .from(chatPublications)
          .where(
            and(
              eq(chatPublications.companyId, interaction.companyId),
              eq(chatPublications.issueId, interaction.issueId),
              eq(
                sql<string>`${chatPublications.payload}->>'interactionId'`,
                interaction.id,
              ),
            ),
          )
          .limit(1)
          .then((rows) => rows[0] ?? null),
      ]);
    const adapter = agent?.adapterType ?? "unknown";
    const hydratedInteraction = hydrateQuestionInteraction(interaction);
    const envelope = buildQuestionResponseDeliveryEnvelope(hydratedInteraction);
    if (nativeSha256(envelope) !== claimed.payloadSha256) {
      return recordTerminal({
        delivery: claimed,
        interaction,
        status: "failed",
        mode: null,
        targetRunId: null,
        adapter,
        errorCode: "question_response_payload_digest_mismatch",
      });
    }
    // Ours: the agent has finished its task while its question was open, or while this answer was on its way. The task is opened only for the answer that was saved
    // (just checked), and only while this delivery is still this worker's: otherwise it'd stay open with nobody at work on it.
    let issue = savedIssue;
    if (savedIssue?.status === "done") try {
      issue = await reopenForAnswer(db, { companyId: interaction.companyId, issueId: interaction.issueId, interactionId: interaction.id }, async tx => {
        const [own] = await tx.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries).where(and(eq(issueQuestionResponseDeliveries.id, claimed.id),
          eq(issueQuestionResponseDeliveries.status, "delivering"), eq(issueQuestionResponseDeliveries.attemptCount, claimed.attemptCount))).for("update");
        if (!own) throw new DeliveryClaimUnavailableError();
      }) ?? savedIssue;
    } catch (error) {
      if (error instanceof DeliveryClaimUnavailableError) return terminalOutcome(interactionId);
      // The task can't be opened again, for example because nobody can give its agent work any more. As for a wake that fails: this answer is tried
      // again a few times and is then over, and the answers behind it in the same sweep go on. What went wrong stands in the server's log only.
      const errorCode = "question_response_reopen_failed", exhausted = await releaseForRetry(claimed, errorCode);
      logger.warn({ err: error, deliveryId: claimed.id, interactionId, errorCount: claimed.errorCount + 1, exhausted }, "question response could not open its finished task again");
      return exhausted ? recordTerminal({ delivery: claimed, interaction, status: "failed", mode: null, targetRunId: null, adapter, errorCode }) : null;
    }
    if (
      !issue ||
      !issue.assigneeAgentId ||
      issue.status === "done" ||
      issue.status === "cancelled"
    ) {
      return recordTerminal({
        delivery: claimed,
        interaction,
        status: "failed",
        mode: null,
        targetRunId: null,
        adapter,
        errorCode: !issue
          ? "question_response_issue_missing"
          : "question_response_target_unavailable",
      });
    }
    const assigneeAgentId = issue.assigneeAgentId;
    const inferredSourceCommentId =
      sourceRun && issueIdFromRun(sourceRun) === interaction.issueId
        ? sourceCommentIdFromRun(sourceRun)
        : null;
    const sourceCommentCandidate =
      interaction.sourceCommentId ?? inferredSourceCommentId;
    const continuationSourceCommentId = sourceCommentCandidate
      ? await db
          .select({ id: issueComments.id })
          .from(issueComments)
          .where(
            and(
              eq(issueComments.id, sourceCommentCandidate),
              eq(issueComments.companyId, interaction.companyId),
              eq(issueComments.issueId, interaction.issueId),
            ),
          )
          .limit(1)
          .then((rows) => rows[0]?.id ?? null)
      : null;

    // A steered message this card took up (the model read it, then asked) is not fresh input to the answer's run: the
    // answer stays bound to it (sourceCommentId), as the answer to a card asked during the turn does once its run ends.
    const freshSourceCommentId = continuationSourceCommentId && interaction.sourceRunId
      && ["ask_user_questions", "request_confirmation", "request_checkbox_confirmation"].includes(interaction.kind)
      && await ownCardTookUpSteer(db, { companyId: interaction.companyId, runId: interaction.sourceRunId, cardId: interaction.id,
        commentId: continuationSourceCommentId })
      // Ours: nor is a chat message that the reply beside the card has answered.
      || (continuationSourceCommentId && issue.conversationAgentId
        && (await unansweredHandedInputs(db, interaction.companyId, interaction.issueId, [continuationSourceCommentId])).length === 0)
      ? null : continuationSourceCommentId;

    const liveRuns = await db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, interaction.companyId),
          eq(heartbeatRuns.agentId, assigneeAgentId),
          inArray(heartbeatRuns.status, [
            "queued",
            "running",
            "scheduled_retry",
          ]),
        ),
      )
      .orderBy(asc(heartbeatRuns.createdAt));
    const issueRuns = liveRuns.filter(
      (run) => issueIdFromRun(run) === interaction.issueId,
    );
    const issueRunIds = issueRuns.map((run) => run.id);
    const interactionIdsFromRunContext = issueRuns
      .map((run) => compactLine(record(run.contextSnapshot).interactionId))
      .filter((value): value is string => Boolean(value));
    const deliveryDerivedRuns =
      issueRunIds.length > 0
        ? await db
            .select({
              interactionId: issueQuestionResponseDeliveries.interactionId,
              targetRunId: issueQuestionResponseDeliveries.targetRunId,
            })
            .from(issueQuestionResponseDeliveries)
            .where(
              and(
                eq(
                  issueQuestionResponseDeliveries.companyId,
                  interaction.companyId,
                ),
                inArray(
                  issueQuestionResponseDeliveries.targetRunId,
                  issueRunIds,
                ),
                inArray(issueQuestionResponseDeliveries.status, [
                  "delivering",
                  "delivered",
                  "fallback_queued",
                ]),
              ),
            )
        : [];
    const derivedInteractionIds = [
      ...new Set([
        ...interactionIdsFromRunContext,
        ...deliveryDerivedRuns.map((row) => row.interactionId),
      ]),
    ];
    const externallyPublishedInteractions =
      derivedInteractionIds.length > 0
        ? await db
            .select({
              interactionId: sql<string>`${chatPublications.payload}->>'interactionId'`,
            })
            .from(chatPublications)
            .where(
              and(
                eq(chatPublications.companyId, interaction.companyId),
                eq(chatPublications.issueId, interaction.issueId),
                inArray(chatPublications.state, [
                  "published",
                  "streaming",
                  "delivery_unknown",
                ]),
                inArray(
                  sql<string>`${chatPublications.payload}->>'interactionId'`,
                  derivedInteractionIds,
                ),
              ),
            )
        : [];
    const externalInteractionIds = new Set(
      externallyPublishedInteractions.map((row) => row.interactionId),
    );
    const externallyDerivedRunIds = new Set([
      ...issueRuns
        .filter((run) => {
          const interactionId = compactLine(
            record(run.contextSnapshot).interactionId,
          );
          return Boolean(
            interactionId && externalInteractionIds.has(interactionId),
          );
        })
        .map((run) => run.id),
      ...deliveryDerivedRuns
        .filter((row) => externalInteractionIds.has(row.interactionId))
        .map((row) => row.targetRunId)
        .filter((runId): runId is string => Boolean(runId)),
    ]);
    // A run already carrying any external-chat turn is not a safe target for
    // another interaction's answer. Without per-output causality, steering or
    // coalescing would mix both turns and could disclose one provider's work
    // through another provider bot. Use a dedicated continuation instead.
    const externalChatBoundary =
      Boolean(externalInteractionPublication) ||
      hasExternalChatOrigin(sourceRun) ||
      issueRuns.some(hasExternalChatOrigin) ||
      externallyDerivedRunIds.size > 0;
    // `executionRunId` is the issue's authoritative active-run pointer. Fall
    // back to the newest matching running row only for legacy/racy rows where
    // the pointer has not been populated yet; choosing the oldest stale row
    // could steer an answer into the wrong provider turn.
    const successorRunning =
      (issue.executionRunId
        ? issueRuns.find(
            (run) =>
              run.id === issue.executionRunId &&
              run.status === "running" &&
              run.id !== interaction.sourceRunId,
          )
        : null) ??
      [...issueRuns]
        .reverse()
        .find(
          (run) =>
            run.status === "running" && run.id !== interaction.sourceRunId,
        ) ??
      null;
    // Conversation admission never coalesces. A deferred answer belongs to its own future run,
    // including when a concurrent claimant already saved its wake.
    const queuedSuccessor = isConversation(issue) ? null :
      issueRuns.find(
        (run) =>
          (run.status === "queued" || run.status === "scheduled_retry") &&
          run.id !== interaction.sourceRunId,
      ) ?? null;

    // A provider input request can keep its source process alive while it waits
    // for an answer in either runtime mode. External chat answers intentionally
    // continue in a fresh run so output from overlapping provider turns cannot
    // be mixed. The old process must therefore release both the per-agent
    // runner slot and the issue execution lock before the isolated continuation
    // is enqueued. In particular, ACPX-backed local adapters may still persist
    // as `legacy` runs even though their interaction is provider-native.
    if (
      externalChatBoundary &&
      sourceRun?.id === interaction.sourceRunId &&
      (sourceRun.status === "queued" || sourceRun.status === "running")
    ) {
      try {
        await withClaimLease(claimed, () =>
          options.heartbeat.cancelRun(
            sourceRun.id,
            "Superseded by a dedicated external-chat answer continuation",
            {
              errorCode: "external_chat_continuation",
              resultJson: {
                interactionId: interaction.id,
                externalChatContinuation: true,
              },
              eventMessage:
                "source run cancelled for isolated external-chat answer continuation",
              eventPayload: { interactionId: interaction.id },
              terminationGraceMs: 2_000,
              suppressImmediateRecovery: true,
            },
          ),
        );
      } catch (error) {
        if (error instanceof DeliveryClaimUnavailableError)
          return terminalOutcome(interactionId);
        const errorCode =
          error instanceof Error && compactLine(error.message)
            ? compactLine(error.message)!.slice(0, 160)
            : "external_chat_source_run_cancellation_failed";
        const exhausted = await releaseForRetry(claimed, errorCode);
        logger.warn(
          {
            err: error,
            deliveryId: claimed.id,
            interactionId,
            sourceRunId: sourceRun.id,
            attemptCount: claimed.attemptCount,
            errorCount: claimed.errorCount + 1,
            exhausted,
          },
          "external-chat answer continuation will retry after source run cancellation failure",
        );
        if (!exhausted) return null;
        return recordTerminal({
          delivery: claimed,
          interaction,
          status: "failed",
          mode: null,
          targetRunId: sourceRun.id,
          adapter,
          errorCode,
        });
      }
    }

    if (resolveNativeQuestion && !externalChatBoundary) {
      try {
        const nativeDisposition = await withClaimLease(claimed, () =>
          resolveNativeQuestion(hydratedInteraction),
        );
        if (nativeDisposition === "queued") {
          return recordTerminal({
            delivery: claimed,
            interaction,
            status: "delivered",
            mode: "steered",
            targetRunId: interaction.sourceRunId,
            adapter,
          });
        }
        if (nativeDisposition === "pending") {
          await releaseForRetry(
            claimed,
            "native_question_session_unavailable",
            { bounded: false },
          );
          return null;
        }
      } catch (error) {
        if (error instanceof DeliveryClaimUnavailableError)
          return terminalOutcome(interactionId);
        const errorCode =
          error instanceof Error && compactLine(error.message)
            ? compactLine(error.message)!.slice(0, 160)
            : "native_question_delivery_failed";
        if (errorCode === PROVIDER_INPUT_ANSWER_TOO_LARGE) {
          // These answers will never fit one runner command: settle the delivery once instead of retrying it.
          logger.warn(
            { deliveryId: claimed.id, interactionId, reason: errorCode },
            "native question response not sent: the combined answers exceed one runner command",
          );
          return recordTerminal({
            delivery: claimed,
            interaction,
            status: "failed",
            mode: null,
            targetRunId: interaction.sourceRunId,
            adapter,
            errorCode,
            countError: true,
          });
        }
        const exhausted = await releaseForRetry(claimed, errorCode);
        logger.warn(
          {
            err: error,
            deliveryId: claimed.id,
            interactionId,
            attemptCount: claimed.attemptCount,
            errorCount: claimed.errorCount + 1,
            exhausted,
          },
          "native question response delivery will retry",
        );
        if (!exhausted) return null;
        return recordTerminal({
          delivery: claimed,
          interaction,
          status: "failed",
          mode: null,
          targetRunId: interaction.sourceRunId,
          adapter,
          errorCode,
        });
      }
    }

    // Leave the answer owed to the wake queue. It can take an eligible typed
    // answer on the current turn only after the fallback commits.
    const steeringErrorCode = successorRunning && externalChatBoundary
      ? "steering_external_chat_context_incompatible" : null;

    const actor = actorForInteraction(interaction);
    // Input the card's own turn held on it that the card was not bound to: the answer's run carries it (received, not presented again).
    const carriedHeld = interaction.sourceRunId
      ? await heldInputCarriedByAnswer(db, { companyId: interaction.companyId, cardId: interaction.id, runId: interaction.sourceRunId })
      : [];
    // This is a new, migration-fenced namespace. The partial unique index on
    // agent_wakeup_requests makes the wake transaction itself idempotent, so a
    // reclaimed stale worker cannot create a second continuation run.
    const wakeIdempotencyKey = `question-response:${interaction.id}`;
    try {
      const existingWake = await findDurableWakeRequest({
        companyId: interaction.companyId,
        idempotencyKey: wakeIdempotencyKey,
      });
      const wakeRun =
        existingWake?.run ??
        (existingWake
          ? null
          : await withClaimLease(claimed, () =>
              options.heartbeat.wakeup(assigneeAgentId, {
                source: "automation",
                triggerDetail: "system",
                reason: "issue_commented",
                payload: {
                  issueId: issue.id,
                  interactionId: interaction.id,
                  interactionKind: interaction.kind,
                  interactionStatus: interaction.status,
                  sourceCommentId: continuationSourceCommentId,
                  sourceRunId: interaction.sourceRunId,
                  externalChatContinuation: externalChatBoundary,
                  ...(carriedHeld.length ? { carriedQuestionCommentIds: carriedHeld } : {}),
                  ...(freshSourceCommentId
                    ? {
                        wakeCommentId: freshSourceCommentId,
                        wakeCommentIds: [freshSourceCommentId],
                      }
                    : {}),
                  mutation: "interaction",
                },
                idempotencyKey: wakeIdempotencyKey,
                allowRunCoalescing: !externalChatBoundary,
                requestedByActorType: actor.actorType,
                requestedByActorId: actor.actorId,
                contextSnapshot: {
                  issueId: issue.id,
                  taskId: issue.id,
                  interactionId: interaction.id,
                  interactionKind: interaction.kind,
                  interactionStatus: interaction.status,
                  mutation: "interaction",
                  sourceCommentId: continuationSourceCommentId,
                  sourceRunId: interaction.sourceRunId,
                  externalChatContinuation: externalChatBoundary,
                  ...(carriedHeld.length ? { carriedQuestionCommentIds: carriedHeld } : {}),
                  ...(freshSourceCommentId
                    ? {
                        wakeCommentId: freshSourceCommentId,
                        wakeCommentIds: [freshSourceCommentId],
                      }
                    : {}),
                  wakeReason: "issue_commented",
                  source: "issue.interaction.respond",
                },
              }),
            ));
      const durableWake =
        existingWake ??
        (wakeRun
          ? null
          : await findDurableWakeRequest({
              companyId: interaction.companyId,
              idempotencyKey: wakeIdempotencyKey,
            }));
      if (!wakeRun && !durableWake) {
        const errorCode = "question_response_wake_skipped";
        // Scheduling suppression is an availability state, not a delivery
        // failure. Keep the durable receipt retryable until the suppression is
        // lifted; the bounded limit remains reserved for actual wake errors.
        await releaseForRetry(claimed, errorCode, { bounded: false });
        return null;
      }
      const eligibleQueuedSuccessor = externalChatBoundary
        ? null
        : queuedSuccessor;
      const targetRun =
        wakeRun ?? durableWake?.run ?? eligibleQueuedSuccessor ?? null;
      const coalesced = Boolean(
        eligibleQueuedSuccessor && targetRun?.id === eligibleQueuedSuccessor.id,
      );
      return recordTerminal({
        delivery: claimed,
        interaction,
        status: coalesced ? "delivered" : "fallback_queued",
        mode: coalesced ? "coalesced" : "wake_fallback",
        targetRunId: targetRun?.id ?? null,
        adapter: targetRun?.driverKind ?? adapter,
        errorCode: steeringErrorCode,
        ordinaryFallback: !externalChatBoundary,
      });
    } catch (error) {
      if (error instanceof DeliveryClaimUnavailableError)
        return terminalOutcome(interactionId);
      if (
        isUniqueViolation(error, QUESTION_RESPONSE_WAKE_IDEMPOTENCY_CONSTRAINT)
      ) {
        // A concurrent claimant won the transactional wake fence after our
        // preflight lookup. Reuse its committed receipt instead of consuming
        // an error retry or issuing another continuation.
        const durableWake = await findDurableWakeRequest({
          companyId: interaction.companyId,
          idempotencyKey: wakeIdempotencyKey,
        });
        if (durableWake) {
          const eligibleQueuedSuccessor = externalChatBoundary
            ? null
            : queuedSuccessor;
          const targetRun = durableWake.run ?? eligibleQueuedSuccessor ?? null;
          const coalesced = Boolean(
            eligibleQueuedSuccessor &&
            targetRun?.id === eligibleQueuedSuccessor.id,
          );
          return recordTerminal({
            delivery: claimed,
            interaction,
            status: coalesced ? "delivered" : "fallback_queued",
            mode: coalesced ? "coalesced" : "wake_fallback",
            targetRunId: targetRun?.id ?? null,
            adapter: targetRun?.driverKind ?? adapter,
            errorCode: steeringErrorCode,
            ordinaryFallback: !externalChatBoundary,
          });
        }
      }
      const errorCode =
        error instanceof Error && compactLine(error.message)
          ? compactLine(error.message)!.slice(0, 160)
          : "question_response_wake_failed";
      const exhausted = await releaseForRetry(claimed, errorCode);
      logger.warn(
        {
          err: error,
          deliveryId: claimed.id,
          interactionId,
          attemptCount: claimed.attemptCount,
          errorCount: claimed.errorCount + 1,
          exhausted,
        },
        "question response delivery will retry after wake failure",
      );
      if (!exhausted) return null;
      return recordTerminal({
        delivery: claimed,
        interaction,
        status: "failed",
        mode: null,
        targetRunId: null,
        adapter,
        errorCode,
      });
    }
  }

  async function sweepPending(limit = 50) {
    const sweepAt = now();
    const staleAt = new Date(sweepAt.getTime() - claimStaleMs);
    await db.transaction(async (tx) => {
      const staleClaims = await tx.select({
        id: issueQuestionResponseDeliveries.id,
        companyId: issueQuestionResponseDeliveries.companyId,
        issueId: issueQuestionResponseDeliveries.issueId,
      }).from(issueQuestionResponseDeliveries).where(and(
        eq(issueQuestionResponseDeliveries.status, "delivering"),
        or(
          isNull(issueQuestionResponseDeliveries.lastAttemptAt),
          lte(issueQuestionResponseDeliveries.lastAttemptAt, staleAt),
        ),
      )).orderBy(asc(issueQuestionResponseDeliveries.id)).for("update");
      if (staleClaims.length === 0) return;
      const notified = new Set<string>();
      for (const claim of staleClaims) {
        const scope = `${claim.companyId}:${claim.issueId}`;
        if (notified.has(scope)) continue;
        await notifyChatRunMilestones(tx, claim);
        notified.add(scope);
      }
      for (let offset = 0; offset < staleClaims.length; offset += 500) {
        await tx.update(issueQuestionResponseDeliveries)
          .set({ status: "pending", updatedAt: sweepAt })
          .where(inArray(issueQuestionResponseDeliveries.id, staleClaims.slice(offset, offset + 500).map(claim => claim.id)));
      }
    });
    const ids = await db
      .select({ interactionId: issueQuestionResponseDeliveries.interactionId })
      .from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.status, "pending"))
      .orderBy(asc(issueQuestionResponseDeliveries.createdAt))
      .limit(limit)
      .then((rows) => rows.map((row) => row.interactionId));
    const counts = {
      scanned: ids.length,
      steered: 0,
      coalesced: 0,
      wakeFallback: 0,
      failed: 0,
    };
    for (const id of ids) {
      const outcome = await deliver(id);
      if (outcome?.mode === "steered") counts.steered += 1;
      else if (outcome?.mode === "coalesced") counts.coalesced += 1;
      else if (outcome?.mode === "wake_fallback") counts.wakeFallback += 1;
      else if (outcome?.status === "failed") counts.failed += 1;
    }
    return counts;
  }

  async function hasPending() {
    return (await db.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries)
      .where(inArray(issueQuestionResponseDeliveries.status, ["pending", "delivering"])).limit(1)).length > 0;
  }
  return { deliver, sweepPending, hasPending };
}
