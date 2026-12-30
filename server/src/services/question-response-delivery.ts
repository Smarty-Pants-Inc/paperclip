import { providerInputRedactor } from "./provider-input-redaction.js";
import { consumedInteractionResponseExists } from "./interaction-response-consumption.js";
import { PERSON_STOP_ANSWER_HOLD } from "../lib/person-stop-answer-hold.js";
import { ENDED_ANSWER_STATES, HELD_ANSWER_STATES, SENDABLE_ANSWER_STATES } from "./answer-delivery-states.fork.js";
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
  issueTreeHoldMembers,
  issueTreeHolds,
} from "@paperclipai/db";
import {
  isUuidLike,
  type AskUserQuestionsInteraction,
  type PaperclipQuestionSetPayload,
} from "@paperclipai/shared";
import { unreadSteeredMessageIds, type PaperclipQuestionResponse } from "../vendor/paperclip-runner/index.js";
import { isUniqueViolation } from "../db-errors.js";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { getTelemetryClient } from "../telemetry.js";
import { logger } from "../middleware/logger.js";
import { logActivity, logActivityAfterCommit, publishActivity, type ActivityPublication } from "./activity-log.js";
import type { heartbeatService } from "./heartbeat.js";
import { retryDeadlockVictim } from "./transient-lock-contention.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { savedInputFollowsStops } from "./saved-receipt-authority.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { heldInputCarriedByAnswer, ownCardTookUpSteer, settleHeldOnAnswer } from "./steered-wake-release.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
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

/** A held answer as the agent receives it: the person's own words are kept exactly, line breaks and
 * whitespace included (code, lists, indentation), as the typed answer keeps them. */
function formatHeldAnswer(envelope: QuestionResponseDeliveryEnvelope): string {
  const lines = ["Answered questions", ""];
  for (const question of envelope.questionSet.questions) {
    const answer = envelope.response.answers[question.id];
    if (!answer) continue;
    const labels = new Map((question.options ?? []).map(option => [option.id, option.label]));
    const header = compactLine(question.header), prompt = compactLine(question.prompt);
    const label = header && prompt && header !== prompt ? `${header} — ${prompt}` : (header ?? prompt ?? question.id);
    const chosen = (answer.selectedOptionIds ?? []).map(id => labels.get(id) ?? id);
    const written = [answer.text, answer.customText].filter((text): text is string => typeof text === "string" && text.trim() !== "");
    lines.push(`- ${label}: ${chosen.join(", ") || (written.length ? "" : "No answer")}`.trimEnd(), ...written);
  }
  return lines.join("\n");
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
    answeringUserId: interaction.resolvedByUserId ?? null,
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

// Stop custody belongs to the task, not the disposable wake or a copy of a
// run's context. Callers serialize on the task, then the run, then the card.
const delivery = issueQuestionResponseDeliveries;
type Store = Pick<Db, "select" | "insert" | "update">;
type Scope = { companyId: string; issueId: string };
type Target = Scope & { runId: string; agentId: string };
export type SealedAnswer = { interactionId: string; generation: number; text: string };
export const savedAnswerWait = { reason: PERSON_STOP_ANSWER_HOLD, trigger: null,
  message: "Your answer is saved. The agent gets it when you send a message or continue the task." };
const owed = and(inArray(delivery.status, ["held", "reserved"]), sql`${delivery.heldAt} is not null`);
const scoped = (scope: Scope) => and(eq(delivery.companyId, scope.companyId), eq(delivery.issueId, scope.issueId));
const cardScope = and(eq(delivery.companyId, issueThreadInteractions.companyId), eq(delivery.issueId, issueThreadInteractions.issueId),
  eq(delivery.interactionId, issueThreadInteractions.id));
/** In an Agent Chat, a held answer belongs only to the conversation session that produced it.
 * Once /new advances conversationSessionGeneration or records a boundary comment, prior-session
 * custody cannot leak into the new conversation. */
const inCurrentConversationGeneration = sql<boolean>`exists (
  select 1 from issues conv_issue
  join issue_thread_interactions conv_card
    on conv_card.company_id = ${delivery.companyId}
    and conv_card.issue_id = ${delivery.issueId}
    and conv_card.id = ${delivery.interactionId}
  where conv_issue.id = ${delivery.issueId} and conv_issue.company_id = ${delivery.companyId}
    and (conv_issue.conversation_agent_id is null or (
      (conv_issue.conversation_boundary_comment_id is null or exists (
        select 1 from issue_comments conv_boundary
        where conv_boundary.id = conv_issue.conversation_boundary_comment_id
          and conv_boundary.company_id = conv_issue.company_id
          and conv_card.created_at > conv_boundary.created_at
      ))
      and (${delivery.sourceRunId} is null or exists (
        select 1 from heartbeat_runs conv_src
        where conv_src.id = ${delivery.sourceRunId} and conv_src.company_id = conv_issue.company_id
          and (conv_src.context_snapshot->>'conversationSessionGeneration' = conv_issue.conversation_session_generation::text
            or (conv_issue.conversation_session_generation = 0 and conv_src.context_snapshot->>'conversationSessionGeneration' is null))
      ))
    ))
)`;
const targetRunInCurrentConversationGeneration = (target: Target) => sql<boolean>`exists (
  select 1 from issues conv_target_issue
  join heartbeat_runs conv_target_run
    on conv_target_run.id = ${target.runId} and conv_target_run.company_id = conv_target_issue.company_id
  where conv_target_issue.id = ${target.issueId} and conv_target_issue.company_id = ${target.companyId}
    and (conv_target_issue.conversation_agent_id is null
      or conv_target_run.context_snapshot->>'conversationSessionGeneration' = conv_target_issue.conversation_session_generation::text
      or (conv_target_issue.conversation_session_generation = 0 and conv_target_run.context_snapshot->>'conversationSessionGeneration' is null))
)`;
export const heldAndNotSettled = sql<boolean>`exists (select 1 from ${delivery} where ${cardScope} and ${owed} and ${inCurrentConversationGeneration})`;
export const pendingAnswerDelivery = sql<boolean>`exists (select 1 from ${delivery}
  where ${cardScope} and ${isNull(delivery.heldAt)} and ${inArray(delivery.status, ["pending", "delivering", "fallback_queued"])})`;
/** The same test for an answer's wake (its key is the delivery's correlation id): while the answer is held and not
 * settled, that wake is the answer's saved hold. Only this custody closes it, never a run that once started from it. */
export const wakeHoldsUnsettledAnswer = sql<boolean>`exists (select 1 from ${delivery}
  where ${delivery.correlationId} = ${agentWakeupRequests.idempotencyKey} and ${delivery.companyId} = ${agentWakeupRequests.companyId}
  and ${delivery.issueId}::text = ${agentWakeupRequests.payload}->>'issueId' and ${owed} and ${inCurrentConversationGeneration})`;
const nextGeneration = sql`${delivery.attemptCount} + 1`;
const projection = (row: DeliveryRow) => and(eq(agentWakeupRequests.companyId, row.companyId),
  eq(agentWakeupRequests.idempotencyKey, `question-response:${row.interactionId}`),
  sql`${agentWakeupRequests.payload}->>'issueId' = ${row.issueId}`);

async function project(tx: Store, row: DeliveryRow, agentId: string | null) {
  const [wake] = await tx.select().from(agentWakeupRequests).where(projection(row))
    .orderBy(desc(agentWakeupRequests.requestedAt)).limit(1).for("update");
  if (!wake && !agentId) return;
  const payload = { ...wake?.payload, issueId: row.issueId, interactionId: row.interactionId, mutation: "interaction",
    interactionKind: "ask_user_questions", interactionStatus: "answered", executionWait: savedAnswerWait,
    queuedSteeringReservations: {}, queuedCommentInterrupt: undefined };
  const values = { requestedByActorId: row.answeringUserId, requestedByActorType: "user", status: "deferred_issue_execution",
    runId: null, finishedAt: null, error: null, payload, updatedAt: new Date() };
  if (wake) await tx.update(agentWakeupRequests).set({ ...values, agentId: agentId ?? wake.agentId }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.companyId, row.companyId)));
  else if (agentId) await tx.insert(agentWakeupRequests).values({ ...values, companyId: row.companyId, agentId, source: "automation",
    triggerDetail: "system", reason: "issue_commented", idempotencyKey: `question-response:${row.interactionId}` });
}

/** The run's provider has not accepted a turn: an answer that run's fallback carried is not yet with the agent. */
const notAcceptedBy = (target: Target) => sql`not exists (select 1 from ${heartbeatRunEvents}
  where ${heartbeatRunEvents.companyId} = ${target.companyId} and ${heartbeatRunEvents.runId} = ${target.runId}
  and ${heartbeatRunEvents.sourceEventId} is not null and ${heartbeatRunEvents.eventType} in ('turn.started', 'turn.accepted'))`;

/** What a hand-back names: the message an answer rode on, or an answer steered on its own. */
const handedBackInput = (returned: string[]) => or(inArray(delivery.authorizingReceiptId, returned),
  and(isNull(delivery.authorizingReceiptId), inArray(delivery.interactionId, returned)));
/** Held, a steered answer keeps its turn: the report that the agent read it can come after the Stop (reserve reads it). */
const ofSteeredTurn = <T>(column: T) => sql`case when ${delivery.deliveryMode} = 'steered' then ${column} end`;

/** A late clear_queue may name a cancelled wake, or no wake (request.resolve).
 * A replay of that notice cannot revoke a newer authorization. */
async function hold(tx: Store, target: Target, pressedAt: string, returned?: string[],
  options: { pause?: true; readmitted?: string[] } = {}) {
  const at = new Date(pressedAt);
  const [task] = await tx.select({ agentId: issues.assigneeAgentId }).from(issues)
    .where(and(eq(issues.companyId, target.companyId), eq(issues.id, target.issueId)));
  if (!task) return;
  if (options.pause && returned?.length) return pauseHandBack(tx, target, returned, task.agentId);
  // clear_queue names the carrier comment, not the answers appended to it.
  // The hand-back is explicit evidence the message went unread, even after the turn's end counted it read.
  // When the carrier itself is readmitted (e.g. another person's Stop), keep the original hold timestamp
  // so that readmitted message still satisfies heldAt <= comment.createdAt on reservation.
  const readmittedIds = options.readmitted?.length ? options.readmitted : null;
  if (returned?.length) for (const row of await tx.update(delivery).set({
    status: "held", targetRunId: null, targetTurnId: null,
    authorizingReceiptId: null, acknowledgedAt: null, attemptCount: nextGeneration, updatedAt: new Date(),
    heldAt: readmittedIds
      ? sql`case when ${inArray(delivery.authorizingReceiptId, readmittedIds)} then ${delivery.heldAt} else ${at.toISOString()}::timestamptz end`
      : at,
  })
    .where(and(scoped(target), sql`${delivery.heldAt} is not null`, inArray(delivery.status, ["reserved", "delivered", "held"]),
      eq(delivery.deliveryMode, "steered"), eq(delivery.targetRunId, target.runId), handedBackInput(returned)))
    .returning()) await project(tx, row, task.agentId);
  const rows = await tx.select({ row: delivery, author: issueThreadInteractions.resolvedByUserId })
    .from(delivery).innerJoin(issueThreadInteractions, cardScope).where(and(scoped(target), isNull(delivery.heldAt),
      eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"),
      sql`${issueThreadInteractions.resolvedByUserId} is not null`, isNull(issueThreadInteractions.resolvedByAgentId),
      lte(issueThreadInteractions.resolvedAt, at),
      returned ? and(inArray(delivery.interactionId, returned), or(eq(delivery.targetRunId, target.runId),
        and(isNull(delivery.targetRunId), inArray(delivery.status, ["pending", "delivering", "fallback_queued"])))) :
        or(and(eq(delivery.targetRunId, target.runId), eq(delivery.status, "reserved")),
          // The answer transaction may have committed before its worker has
          // created the fallback wake, even for an older run's question.
          and(inArray(delivery.status, ["pending", "delivering"]), eq(issueThreadInteractions.createdByAgentId, target.agentId)),
          and(inArray(delivery.status, ["pending", "delivering", "fallback_queued"]),
            or(eq(delivery.sourceRunId, target.runId), sql`exists (select 1 from ${agentWakeupRequests}
              where ${agentWakeupRequests.companyId} = ${target.companyId} and ${agentWakeupRequests.agentId} = ${target.agentId}
              and ${agentWakeupRequests.idempotencyKey} = 'question-response:' || ${delivery.interactionId}::text
              and ((${agentWakeupRequests.runId} = ${target.runId} and ${notAcceptedBy(target)}) or (${agentWakeupRequests.runId} is null
                and ${agentWakeupRequests.status} in ('queued','deferred_issue_execution'))))`)))))
    .orderBy(delivery.id).for("update", { of: delivery });
  for (const { row, author } of rows) {
    const [held] = await tx.update(delivery).set({ status: "held", heldAt: at, answeringUserId: author,
      ...(returned ? { targetRunId: null, targetTurnId: null }
        : { targetRunId: ofSteeredTurn(delivery.targetRunId), targetTurnId: ofSteeredTurn(delivery.targetTurnId) }), authorizingReceiptId: null, acknowledgedAt: null,
      attemptCount: nextGeneration, updatedAt: new Date() }).where(and(eq(delivery.id, row.id), eq(delivery.companyId, row.companyId))).returning();
    await project(tx, held, task.agentId);
  }
}

/** A Pause is not a Stop: what it hands back keeps the authority it had. An answer that rode the person's message
 * stays held under its original hold, so the Resume of that same message carries it. An answer steered on its own
 * goes back to its fallback wake, which the Pause's hand-back saves for the Resume. */
async function pauseHandBack(tx: Store, target: Target, returned: string[], agentId: string | null) {
  for (const row of await tx.update(delivery).set({ status: "held", targetRunId: null, targetTurnId: null,
    authorizingReceiptId: null, acknowledgedAt: null, attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(target), sql`${delivery.heldAt} is not null`, inArray(delivery.status, ["reserved", "delivered"]),
      eq(delivery.deliveryMode, "steered"), eq(delivery.targetRunId, target.runId), handedBackInput(returned)))
    .returning()) await project(tx, row, agentId);
  await tx.update(delivery).set({ status: "fallback_queued", deliveryMode: "wake_fallback", targetRunId: null, targetTurnId: null,
    acknowledgedAt: null, attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(target), isNull(delivery.heldAt), inArray(delivery.status, ["reserved", "delivered"]),
      eq(delivery.deliveryMode, "steered"), eq(delivery.targetRunId, target.runId), inArray(delivery.interactionId, returned)));
}

async function reproject(tx: Store, scope: Scope, agentId: string | null) {
  const rows = await tx.update(delivery).set({ status: "held", targetRunId: null, targetTurnId: null,
    authorizingReceiptId: null, attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(scope), owed)).returning();
  for (const row of rows) await project(tx, row, agentId);
}

async function savedAnswer(tx: Pick<Store, "select">, scope: Scope, userId?: string) {
  const [row] = await tx.select({ id: delivery.id, interactionId: delivery.interactionId, userId: delivery.answeringUserId })
    .from(delivery).where(and(scoped(scope), owed, inCurrentConversationGeneration,
      userId ? eq(delivery.answeringUserId, userId) : undefined))
    .orderBy(asc(delivery.createdAt)).limit(1);
  if (!row) return null;
  return { ...row, payload: { mutation: "interaction", interactionId: row.interactionId, interactionStatus: "answered",
    interactionKind: "ask_user_questions", issueId: scope.issueId, executionWait: savedAnswerWait } };
}

export const CONVERSATION_RESET_ANSWER_NOTICE = "Not sent: the conversation was restarted with /new.";

/** A /new conversation session cuts off prior session history and held answers: retire every owed answer
 * from the ended session so the fresh conversation never replays it as input or shows a stale saved banner,
 * and record a plain notice on the old card so the person knows it will not arrive. */
async function resetConversation(tx: Store, scope: Scope) {
  const now = new Date();
  const retired = await tx.update(delivery).set({
    status: "failed", lastErrorCode: "conversation_session_reset",
    targetRunId: null, targetTurnId: null, authorizingReceiptId: null, acknowledgedAt: null,
    attemptCount: nextGeneration, updatedAt: now,
  }).where(and(scoped(scope), owed)).returning();
  for (const row of retired) {
    await tx.update(issueThreadInteractions).set({
      result: sql`coalesce(${issueThreadInteractions.result}, '{}'::jsonb) || jsonb_build_object('reason', ${CONVERSATION_RESET_ANSWER_NOTICE}::text)`,
      updatedAt: now,
    }).where(and(
      eq(issueThreadInteractions.companyId, row.companyId),
      eq(issueThreadInteractions.issueId, row.issueId),
      eq(issueThreadInteractions.id, row.interactionId),
      eq(issueThreadInteractions.status, "answered"),
    ));
    await tx.update(agentWakeupRequests).set({
      status: "cancelled", finishedAt: now, updatedAt: now, error: "Superseded by /new conversation session",
    }).where(and(projection(row), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${PERSON_STOP_ANSWER_HOLD}`));
  }
  return retired.map(row => row.interactionId);
}

/** The optional source run is part of the canonical digest. Verify it before
 * the FK clears, and attest exactly the same revision without that pointer. */
async function projectRun(tx: Store, target: Target, rows: DeliveryRow[]) {
  if (!rows.length) return;
  const [current] = await tx.select({ existing: sql<unknown>`${heartbeatRuns.contextSnapshot}->'stopHeldAnswerIds'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, target.companyId), eq(heartbeatRuns.id, target.runId)));
  const prior = Array.isArray(current?.existing) ? current.existing.filter((id): id is string => typeof id === "string") : [];
  const ids = [...new Set([...prior, ...rows.map(row => row.interactionId)])];
  await tx.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb)
    || jsonb_build_object('stopHeldAnswerIds', ${JSON.stringify(ids)}::jsonb)` })
    .where(and(eq(heartbeatRuns.companyId, target.companyId), eq(heartbeatRuns.id, target.runId)));
  return ids;
}

async function pausedBeforeProviderStartup(
  tx: Pick<Store, "select">,
  companyId: string,
  run: { id: string; errorCode?: string | null; resultJson?: Record<string, unknown> | null },
  holdId?: string,
): Promise<boolean> {
  if (holdId && !isUuidLike(holdId)) return false;
  const suppressedHoldId = run.errorCode === "issue_paused"
    ? compactLine(record(record(run.resultJson).treeHoldSuppression).holdId)
    : null;
  if (suppressedHoldId && isUuidLike(suppressedHoldId) && (!holdId || suppressedHoldId === holdId)) {
    const [suppressed] = await tx.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(and(
      eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.id, suppressedHoldId), eq(issueTreeHolds.mode, "pause"),
    )).limit(1);
    if (suppressed) return true;
  }
  const [member] = await tx.select({ holdId: issueTreeHoldMembers.holdId }).from(issueTreeHoldMembers)
    .innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
    .where(and(
      eq(issueTreeHoldMembers.companyId, companyId),
      eq(issueTreeHoldMembers.activeRunId, run.id),
      eq(issueTreeHoldMembers.skipped, false),
      eq(issueTreeHolds.companyId, companyId),
      eq(issueTreeHolds.mode, "pause"),
      holdId ? eq(issueTreeHolds.id, holdId) : undefined,
    )).limit(1);
  return Boolean(member);
}

// A terminal write may precede scheduling a successor. Keep the predecessor
// and authorization only for a provably unsealed failure; a Stop or ambiguous
// hand-off always requires a new click. The projection stays held throughout.
async function release(tx: Store, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "id" | "status" | "resultJson" | "contextSnapshot"> &
    Partial<Pick<typeof heartbeatRuns.$inferSelect, "runtimeMode" | "usageJson" | "errorCode">>) {
  // Legacy adapters have no PRP turn id. Require both the hand-over of the whole
  // sealed text (marked before the stored prompt is cut) and that the program
  // worked on it. Hand-off, process launch and success alone are not evidence and
  // leave the answer visible. Some programs never report their use. The reply of a
  // turn that succeeded, returned with its result or already written after the
  // hand-off, then shows that the model read it.
  const receipt = record(run.contextSnapshot?.firstTurnQueuedInput);
  if (run.runtimeMode === "legacy" && receipt.runId === run.id && Array.isArray(receipt.answers) &&
      (Number(run.usageJson?.inputTokens) > 0 || (run.status === "succeeded" && (compactLine(run.resultJson?.summary) || (await tx.select({ id: issueComments.id })
        .from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.createdByRunId, run.id),
          sql`${issueComments.issueId}::text = ${run.contextSnapshot?.issueId}`, sql`${issueComments.authorAgentId} is not null`,
          isNull(issueComments.deletedAt), sql`btrim(${issueComments.body}) <> ''`,
          sql`${issueComments.presentation}->>'kind' is distinct from 'system_notice'`,
          sql`${issueComments.createdAt} >= ${receipt.claimedAt}::timestamptz`)).limit(1)).length > 0)))) {
    const [handed] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "adapter.invoke"), sql`${heartbeatRunEvents.payload}->'carriesHeldAnswers' = 'true'::jsonb`)).limit(1);
    if (handed) for (const answer of receipt.answers as SealedAnswer[])
      await settle(tx, { companyId: run.companyId, runId: run.id }, `adapter:${handed.id}`, answer.interactionId, answer.generation);
  }
  const treePause = typeof record(run.resultJson?.treeHoldTurnStop).holdId === "string";
  if (treePause) {
    // A task Pause is not a Stop: a direct steered answer (never Stop-held) returns to fallback_queued
    // so Resume's bootstrap carries it without masking.
    await tx.update(delivery).set({
      status: "fallback_queued", deliveryMode: "wake_fallback", targetRunId: null, targetTurnId: null,
      acknowledgedAt: null, attemptCount: nextGeneration, updatedAt: new Date(),
    }).where(and(eq(delivery.companyId, run.companyId), eq(delivery.targetRunId, run.id),
      eq(delivery.status, "reserved"), isNull(delivery.heldAt)));
  }
  const dispatched = Boolean(run.resultJson?.firstTurnDispatchCommitted || receipt.runId === run.id);
  const pausedBeforeDispatch = run.status === "cancelled" && !run.resultJson?.personStop && !dispatched
    && await pausedBeforeProviderStartup(tx, run.companyId, run);
  const canInherit = (run.status !== "cancelled" || preProviderDeferral(run.resultJson) || pausedBeforeDispatch)
    && !run.resultJson?.personStop && !dispatched;
  const stopUserId = typeof record(run.resultJson?.personStop).userId === "string"
    ? String(record(run.resultJson?.personStop).userId) : null;
  const rows = await tx.update(delivery).set({ status: "held", attemptCount: nextGeneration, updatedAt: new Date(),
    authorizingReceiptId: canInherit ? delivery.authorizingReceiptId : ofSteeredTurn(delivery.authorizingReceiptId),
    targetTurnId: ofSteeredTurn(delivery.targetTurnId), heldAt: sql`case when ${treePause} then coalesce(${delivery.heldAt}, now())
      when ${stopUserId !== null} and ${delivery.deliveryMode} = 'steered' and ${delivery.heldAt} is not null
        and ${delivery.answeringUserId} is distinct from ${stopUserId} then ${delivery.heldAt}
      when ${dispatched} or ${delivery.deliveryMode} = 'steered'
      then now() else coalesce(${delivery.heldAt}, now()) end` })
    .where(and(eq(delivery.companyId, run.companyId), eq(delivery.targetRunId, run.id), eq(delivery.status, "reserved"),
      sql`${delivery.answeringUserId} is not null`)).returning();
  for (const row of rows) {
    if (row.deliveryMode !== "steered") continue;
    const [task] = await tx.select({ agent: issues.assigneeAgentId }).from(issues).where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.issueId)));
    if (task) await project(tx, row, task.agent);
  }
}

async function reserve(tx: Store, target: Target, userId: string, receiptId: string, commentId?: string, steerTurnId?: string,
  options: { treeResumeFromRunId?: string } = {}) {
  const treeResumeFrom = options.treeResumeFromRunId;
  const [receipt] = treeResumeFrom
    ? (commentId && isUuidLike(treeResumeFrom)
      ? await tx.select({ requestedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.id, receiptId), eq(agentWakeupRequests.companyId, target.companyId),
          eq(agentWakeupRequests.agentId, target.agentId), eq(agentWakeupRequests.reason, "issue_tree_resumed"),
          eq(agentWakeupRequests.idempotencyKey, `tree-hold-resume:${treeResumeFrom}`),
          sql`exists (select 1 from ${heartbeatRuns} interrupted
            where interrupted.id = ${treeResumeFrom}::uuid and interrupted.company_id = ${target.companyId}
              and coalesce(interrupted.native_issue_id::text, interrupted.issue_id::text, interrupted.context_snapshot->>'issueId') = ${target.issueId}
              and interrupted.result_json->'treeHoldTurnStop'->>'holdId' is not null
              and jsonb_typeof(interrupted.result_json->'treeHoldReturned') = 'array'
              and interrupted.result_json->'treeHoldReturned' ? ${commentId})`))
      : [])
    : await tx.select({ requestedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, receiptId), eq(agentWakeupRequests.companyId, target.companyId),
        eq(agentWakeupRequests.agentId, target.agentId), eq(agentWakeupRequests.requestedByActorType, "user"),
        eq(agentWakeupRequests.requestedByActorId, userId)));
  if (!receipt) return;
  const [comment] = commentId ? await tx.select({ at: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, target.companyId), eq(issueComments.issueId, target.issueId), eq(issueComments.id, commentId),
    eq(issueComments.authorUserId, userId), isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId),
    isNull(issueComments.conversationSessionGeneration),
    sql`btrim(${issueComments.body}, E' \t\r\n') <> '/new'`)) : [];
  if (commentId && !comment) return;
  // Some queue fences cancel directly rather than going through run lifecycle.
  // Reconcile those durable decisions under the same task lock before a new Send.
  const abandoned = await tx.select({ run: heartbeatRuns }).from(delivery).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.id, delivery.targetRunId), eq(heartbeatRuns.companyId, target.companyId)))
    .where(and(scoped(target), owed, eq(delivery.status, "reserved"), eq(delivery.answeringUserId, userId),
      inArray(heartbeatRuns.status, ["failed", "cancelled", "timed_out", "interrupted", "succeeded"]))).for("update", { of: heartbeatRuns });
  for (const { run } of abandoned) await release(tx, run);
  // An answer a successful turn of this task already read, and replied to, is delivered: never send it again.
  // So is one that a stopped turn read just as the Stop held it. Its report only gets stored: settling it there would
  // take the answer's wake after the run, the opposite order of the Stop's own locks.
  const readAtStop: string[] = [];
  for (const row of await tx.select().from(delivery).where(and(scoped(target), eq(delivery.status, "held"),
    eq(delivery.answeringUserId, userId), eq(delivery.deliveryMode, "steered"))))
    if (row.targetRunId && row.targetTurnId && (await readInTurn(tx, { companyId: row.companyId, runId: row.targetRunId },
      row.targetTurnId, { stopped: true }))(row)) readAtStop.push(row.id);
  const read = await tx.update(delivery).set({ status: "delivered", acknowledgedAt: new Date(), updatedAt: new Date() })
    .where(and(scoped(target), eq(delivery.status, "held"), eq(delivery.answeringUserId, userId), or(inArray(delivery.id, readAtStop), sql`exists (select 1
      from ${issueThreadInteractions} where ${cardScope} and ${consumedInteractionResponseExists(target.companyId, target.issueId)})`)))
    .returning();
  for (const row of read) await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(),
    error: "The agent already read this answer" }).where(and(projection(row), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${PERSON_STOP_ANSWER_HOLD}`));
  // A first turn is authorized by its wake. A live steer is authorized by
  // one specific Send within a possibly batched wake: that comment is also
  // the provider's correlation id, never the whole batch.
  const rows = await tx.update(delivery).set({ status: "reserved", targetRunId: target.runId, targetTurnId: steerTurnId ?? null,
    authorizingReceiptId: steerTurnId ? commentId : receiptId, deliveryMode: steerTurnId ? "steered" : "coalesced",
    attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(target), eq(delivery.status, "held"), eq(delivery.answeringUserId, userId),
      inCurrentConversationGeneration, targetRunInCurrentConversationGeneration(target),
      lte(delivery.heldAt, comment?.at ?? receipt.requestedAt), sql`exists (select 1 from ${issues} where ${issues.id} = ${target.issueId}
        and ${issues.companyId} = ${target.companyId} and ${issues.assigneeAgentId} = ${target.agentId})`)).returning();
  if (steerTurnId) return rows.map(row => row.interactionId);
  return projectRun(tx, target, rows);
}

/** The system's expected wait for a resource (a busy workspace or directory, shared credentials, a provider
 * limit) before any provider work: the run is cancelled only so its bounded retry can take its place. */
function preProviderDeferral(result: Record<string, unknown> | null | undefined) {
  const cancellation = record(record(result).cancellation);
  return record(record(result).executionRecovery).providerWorkStarted === false && cancellation.expected === true &&
    record(cancellation.initiator).type === "system";
}

async function inherit(tx: Store, target: Target, predecessorId: string, options: { pauseHoldId?: string } = {}) {
  const [prior] = await tx.select({
    id: heartbeatRuns.id, status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson,
    errorCode: heartbeatRuns.errorCode,
    sealedRunId: sql<string | null>`${heartbeatRuns.contextSnapshot}#>>'{firstTurnQueuedInput,runId}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, target.companyId),
    eq(heartbeatRuns.id, predecessorId), eq(heartbeatRuns.agentId, target.agentId))).for("update");
  if (!prior || prior.resultJson?.personStop || prior.resultJson?.firstTurnDispatchCommitted || prior.sealedRunId === prior.id) return;
  if (prior.status === "cancelled" && !preProviderDeferral(prior.resultJson)) {
    if (!options.pauseHoldId || !await pausedBeforeProviderStartup(tx, target.companyId, prior, options.pauseHoldId)) return;
  }
  const rows = await tx.update(delivery).set({ targetRunId: target.runId, status: "reserved", attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(target), owed, inCurrentConversationGeneration, targetRunInCurrentConversationGeneration(target),
      eq(delivery.targetRunId, predecessorId), eq(delivery.deliveryMode, "coalesced"),
      sql`${delivery.authorizingReceiptId} is not null`)).returning();
  return projectRun(tx, target, rows);
}

/** Fork: an answer goes with a run only while nothing newer than its person's message or Retry speaks against it: a Stop
 * on the task, a block by a person, or a Retry that lost its run. Else it is saved again, for that person's next message.
 * Each reserved answer is judged by its own authorizing request; without that request it stays saved. */
async function returnOvertaken(tx: Store, target: Target) {
  const mine = and(scoped(target), owed, eq(delivery.targetRunId, target.runId), eq(delivery.status, "reserved"), eq(delivery.deliveryMode, "coalesced"));
  // Here heartbeatRuns is the target. The Stop check below reads the interrupted run instead.
  const carried = sql`coalesce(${heartbeatRuns.contextSnapshot}->'wakeCommentIds', '[]'::jsonb)
    || jsonb_build_array(${heartbeatRuns.contextSnapshot}->'wakeCommentId')`;
  const payload = agentWakeupRequests.payload;
  const answers = await tx.select({ id: delivery.id, userId: delivery.answeringUserId, requestId: agentWakeupRequests.id,
    commentIds: sql<string>`(${carried}
      || coalesce(${payload}->'wakeCommentIds', '[]'::jsonb)
      || coalesce(${payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb)
      || jsonb_build_array(${payload}->'commentId', ${payload}->'wakeCommentId',
        ${payload}#>'{_paperclipWakeContext,commentId}', ${payload}#>'{_paperclipWakeContext,wakeCommentId}'))::text`,
    owned: sql<boolean>`${agentWakeupRequests.reason} is distinct from 'task_retry'
      or ${agentWakeupRequests.id} = ${heartbeatRuns.wakeupRequestId} or ${agentWakeupRequests.runId} = ${heartbeatRuns.id}
      or (${agentWakeupRequests.runId} is not null and ${heartbeatRuns.retryOfRunId} is not null)`,
    at: sql<string>`greatest(${agentWakeupRequests.requestedAt}, (select max(said.created_at) from issue_comments said
      where said.company_id = ${target.companyId} and said.issue_id = ${target.issueId} and said.author_user_id = ${delivery.answeringUserId}
        and (${carried}) ? said.id::text))` })
    .from(delivery).leftJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, delivery.authorizingReceiptId), eq(agentWakeupRequests.companyId, delivery.companyId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, delivery.targetRunId), eq(heartbeatRuns.companyId, delivery.companyId))).where(mine);
  const overtaken: string[] = [];
  for (const answer of answers) {
    // A task Pause is not a Stop. A returned message releases only an answer it carries.
    const lets = sql`${heartbeatRuns.resultJson} ? 'treeHoldTurnStop' or exists (select 1 from issue_tree_hold_members held join issue_tree_holds hold on hold.id = held.hold_id
      where held.active_run_id = ${heartbeatRuns.id} and not held.skipped and hold.mode = 'pause') or exists (select 1 from issue_comments sent
      where sent.company_id = ${target.companyId} and sent.issue_id = ${target.issueId} and sent.author_user_id = ${answer.userId}
        and ${answer.commentIds}::jsonb ? sent.id::text and ${heartbeatRuns.resultJson}->'personStopReadmitted' ? sent.id::text)`;
    if (answer.requestId && answer.owned) {
      const [decided] = await tx.select({ status: sql<string>`${activityLog.details}->>'status'` }).from(activityLog).where(and(
        eq(activityLog.companyId, target.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, target.issueId),
        eq(activityLog.action, "issue.updated"), eq(activityLog.actorType, "user"), sql`${activityLog.details}->>'status' is not null`,
        sql`${activityLog.createdAt} > ${answer.at}::timestamptz`)).orderBy(desc(activityLog.createdAt)).limit(1);
      if (decided?.status !== "blocked" && await savedInputFollowsStops(tx as Db, { companyId: target.companyId, id: target.issueId },
        target.agentId, new Date(answer.at), null, undefined, undefined, lets)) continue;
    }
    overtaken.push(answer.id);
  }
  if (overtaken.length) await tx.update(delivery).set({ status: "held", targetRunId: null, authorizingReceiptId: null, attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(mine, inArray(delivery.id, overtaken)));
}

async function seal(tx: Store, target: Target, steer?: { turnId: string; commentId: string }): Promise<SealedAnswer[]> {
  if (!steer) await returnOvertaken(tx, target);
  const rows = await tx.select({ row: delivery, card: issueThreadInteractions }).from(delivery)
    .innerJoin(issueThreadInteractions, cardScope).innerJoin(issues, and(eq(issues.id, delivery.issueId), eq(issues.companyId, delivery.companyId)))
    .where(and(scoped(target), owed, inCurrentConversationGeneration, targetRunInCurrentConversationGeneration(target),
      eq(delivery.targetRunId, target.runId), eq(delivery.status, "reserved"),
      steer ? and(eq(delivery.deliveryMode, "steered"), eq(delivery.targetTurnId, steer.turnId),
        eq(delivery.authorizingReceiptId, steer.commentId)) : eq(delivery.deliveryMode, "coalesced"),
      sql`${delivery.authorizingReceiptId} is not null`,
      eq(issues.assigneeAgentId, target.agentId), eq(issues.executionRunId, target.runId)))
    .orderBy(asc(delivery.createdAt), asc(delivery.id)).for("update", { of: delivery });
  return rows.map(({ row, card }) => {
    const envelope = buildQuestionResponseDeliveryEnvelope(hydrateQuestionInteraction(card));
    if (row.answeringUserId !== card.resolvedByUserId || nativeSha256(envelope) !== row.payloadSha256)
      throw new Error("question_response_revision_changed");
    return { interactionId: card.id, generation: row.attemptCount, text: formatHeldAnswer(envelope) };
  });
}

/** Caller holds the issue, wake and active run under the existing steering
 * attempt fence. Do not mutate the editable message or its revision digest. */
async function steer(tx: Store, target: Target, wake: typeof agentWakeupRequests.$inferSelect, commentId: string,
  turnId: string, message: string) {
  if (wake.requestedByActorType !== "user" || !wake.requestedByActorId || wake.payload?.mutation === "interaction" ||
      wake.companyId !== target.companyId || wake.agentId !== target.agentId || wake.payload?.issueId !== target.issueId) return message;
  const ids = await reserve(tx, target, wake.requestedByActorId, wake.id, commentId, turnId);
  if (!ids?.length) return message;
  const sealed = await seal(tx, target, { turnId, commentId });
  if (sealed.length !== ids.length) throw new Error("question_response_steer_binding_changed");
  // Ours: the union of both registries of the issue's runs and the live run (provider-input-redaction.ts), read strictly.
  const safe = (await providerInputRedactor(tx as Db, { companyId: target.companyId, issueId: target.issueId, runId: target.runId }))(sealed);
  return [message, ...safe.map(answer => answer.text)].join("\n\n");
}

/** A proven refusal leaves this Send eligible to take its answers in the
 * successor. Never use this for a timeout or an ambiguous transport error.
 * Without a turn: whichever turn they were reserved for. */
async function refuseSteer(tx: Store, scope: Scope, runId: string, commentId: string, turnId?: string) {
  await tx.update(delivery).set({ status: "held", targetRunId: null, targetTurnId: null, authorizingReceiptId: null,
    attemptCount: nextGeneration, updatedAt: new Date() }).where(and(scoped(scope), owed,
    eq(delivery.status, "reserved"), eq(delivery.deliveryMode, "steered"), eq(delivery.targetRunId, runId),
    turnId === undefined ? undefined : eq(delivery.targetTurnId, turnId), eq(delivery.authorizingReceiptId, commentId)));
}

async function settle(tx: Store, run: { companyId: string; runId: string }, turnId: string, interactionId: string, generation: number) {
  const now = new Date();
  const [row] = await tx.update(delivery).set({ status: "delivered", targetTurnId: turnId, acknowledgedAt: now, updatedAt: now })
    .where(and(eq(delivery.companyId, run.companyId), eq(delivery.targetRunId, run.runId), eq(delivery.interactionId, interactionId),
      eq(delivery.status, "reserved"), eq(delivery.attemptCount, generation),
      or(isNull(delivery.targetTurnId), eq(delivery.targetTurnId, turnId)))).returning();
  if (row?.heldAt) await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: run.runId, finishedAt: now, updatedAt: now })
    .where(and(projection(row), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${PERSON_STOP_ANSWER_HOLD}`));
}

type Evidence = Pick<typeof heartbeatRunEvents.$inferSelect,
  "companyId" | "runId" | "eventType" | "payload" | "sourceEventId" | "sourceInstanceId" | "seq">;

function openingAnswerRevision(card: QuestionInteractionRow, bootstrap: boolean): string | null {
  if (!card.resolvedByUserId || card.resolvedByAgentId || card.resolvedByRunId || !card.resolvedAt) return null;
  const result = record(card.result);
  if (card.kind !== "ask_user_questions" || card.status !== "answered" || !Array.isArray(result.answers)) return null;
  const projected = {
    id: card.id, kind: card.kind, status: card.status, resolvedByUserId: card.resolvedByUserId,
    resolvedAt: card.resolvedAt.toISOString(),
    result: { answers: result.answers.map(value => {
      const answer = record(value);
      return { questionId: answer.questionId, optionIds: answer.optionIds, otherText: answer.otherText };
    }) },
  };
  return nativeSha256(bootstrap
    ? JSON.parse(JSON.stringify(projected, (_key, value) =>
        typeof value === "string" ? value.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, "") : value))
    : projected);
}

/** A receipt cannot prove a different turn took the supplement. Some drivers
 * assign the turn id only after submission; in that case bind by the same
 * source's immediately preceding submission, not an earlier run or session. */
async function submittedOpening(tx: Store, event: Evidence, turnId: string) {
  if (!event.sourceInstanceId) return null;
  const [submission] = await tx.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, event.companyId), eq(heartbeatRunEvents.runId, event.runId),
      eq(heartbeatRunEvents.sourceInstanceId, event.sourceInstanceId), sql`${heartbeatRunEvents.sourceEventId} is not null`,
      eq(heartbeatRunEvents.eventType, "turn.submitted"), sql`${heartbeatRunEvents.seq} < ${event.seq}`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const submitted = record(submission?.payload?.prpEvent);
  if (submitted.turnId && submitted.turnId !== turnId) return null;
  const text = record(submitted.payload).text;
  if (typeof text !== "string") return null;
  try {
    const envelope = record(JSON.parse(text));
    const branch = envelope.schema === "paperclip.native-model-envelope.v3" ? "bootstrap" as const
      : envelope.schema === "paperclip.native-continuation.v1" ? "resume" as const : null;
    const prompt = record(envelope.task).prompt ?? envelope.events;
    return typeof prompt === "string" ? { branch, prompt } : null;
  } catch { return null; }
}

/** A controller records the submission just after it sends the turn. When it stops in between and the next one takes over
 * the living Runner, the accepted turn arrives with no submission in the run at all. It is then the sealed first turn:
 * the seal is taken only right before that send. A further start in between could have sent another turn, so with one the
 * outcome stays uncertain and the answer waits. */
async function submissionLostWithController(tx: Store, event: Evidence, claimedAt: unknown) {
  if (typeof claimedAt !== "string") return false;
  const [seen] = await tx.select({
    submissions: sql<number>`count(*) filter (where ${heartbeatRunEvents.eventType} = 'turn.submitted')::int`,
    starts: sql<number>`count(*) filter (where ${heartbeatRunEvents.eventType} = 'native.process_start_requested'
      and ${heartbeatRunEvents.createdAt} > ${claimedAt}::timestamptz)::int`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, event.companyId), eq(heartbeatRunEvents.runId, event.runId),
    inArray(heartbeatRunEvents.eventType, ["turn.submitted", "native.process_start_requested"])));
  return seen?.submissions === 0 && seen.starts === 1;
}

/** A steer ACK only means queued. Use the Runner's FIFO read evidence for
 * this exact turn, including providers reporting a read before the ACK. */
async function settleSteers(tx: Store, run: { companyId: string; runId: string }, turnId: string) {
  // After a Stop, an answer with a saved wake waits for reserve, which holds the locks in the Stop's order.
  const pending = await tx.select().from(delivery).where(and(eq(delivery.companyId, run.companyId),
    eq(delivery.targetRunId, run.runId), eq(delivery.targetTurnId, turnId), eq(delivery.status, "reserved"), eq(delivery.deliveryMode, "steered"),
    or(isNull(delivery.heldAt), sql`not exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${run.runId}
      and ${heartbeatRuns.resultJson} ?| array['personStop', 'cancellation'])`)));
  if (!pending.length) return;
  const read = await readInTurn(tx, run, turnId);
  for (const row of pending) if (read(row)) await settle(tx, run, turnId, row.interactionId, row.attemptCount);
}

/** Which steered input this turn's own record shows as accepted and read. The end of a stopped turn proves no read. */
async function readInTurn(tx: Pick<Store, "select">, run: { companyId: string; runId: string }, turnId: string, options: { stopped?: true } = {}) {
  const events = await tx.select({ eventType: heartbeatRunEvents.eventType,
    itemId: sql<string>`${heartbeatRunEvents.payload}#>>'{prpEvent,itemId}'`,
    kind: sql<string>`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,kind}'` })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.runId),
      sql`${heartbeatRunEvents.sourceEventId} is not null`, sql`${heartbeatRunEvents.payload}#>>'{prpEvent,turnId}' = ${turnId}`,
      inArray(heartbeatRunEvents.eventType, ["turn.completed", "item.started", "item.completed"]))).orderBy(heartbeatRunEvents.seq);
  const unread = unreadSteeredMessageIds(options.stopped ? events.filter(event => event.eventType !== "turn.completed") : events);
  // A message the provider handed back unread (a Stop or Pause) was not read, whatever the turn's end implies.
  const returned = await tx.select({ details: sql<unknown>`${heartbeatRunEvents.payload}#>'{prpEvent,payload,details}'` })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.runId),
      eq(heartbeatRunEvents.eventType, "provider.notice.recorded"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,category}' = 'pi_stop_returned_input'`));
  const handedBack = returned.flatMap(({ details }) => Array.isArray(details) ? details : [])
    .filter(detail => record(detail).name === "returnedCommentIds").flatMap(detail => String(record(detail).value ?? "").split(","))
    .map(id => id.trim().toLowerCase());
  return (row: DeliveryRow) => {
    const carrier = row.authorizingReceiptId ?? row.interactionId;
    return !unread.includes(carrier) && !handedBack.includes(carrier.toLowerCase()) && events.some(event => event.kind === "steering_acknowledgement" &&
        event.itemId?.endsWith(`:steer:${carrier}`));
  };
}

async function queuedSteer(tx: Store, target: Target, interactionId: string, turnId: string) {
  const rows = await tx.update(delivery).set({ status: "reserved", deliveryMode: "steered", targetRunId: target.runId,
    targetTurnId: turnId, acknowledgedAt: null, attemptCount: nextGeneration, updatedAt: new Date() })
    .where(and(scoped(target), eq(delivery.interactionId, interactionId), eq(delivery.status, "fallback_queued")))
    .returning({ id: delivery.id });
  if (rows.length) await settleSteers(tx, target, turnId);
}

async function accept(tx: Store, event: Evidence) {
  const prp = record(event.payload?.prpEvent), body = record(prp.payload);
  const turnId = compactLine(prp.turnId) ?? compactLine(body.providerTurnId);
  if (!event.sourceEventId || !turnId) return;
  if (event.eventType === "turn.started" || event.eventType === "turn.accepted") {
    // A run that an answer's own fallback wake started carries that answer: its accepted turn delivers it.
    const now = new Date();
    await tx.update(delivery).set({ status: "delivered", targetRunId: event.runId, targetTurnId: turnId, acknowledgedAt: now, updatedAt: now })
      .where(and(eq(delivery.companyId, event.companyId), eq(delivery.status, "fallback_queued"), sql`exists (select 1
        from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${event.companyId}
        and ${agentWakeupRequests.idempotencyKey} = 'question-response:' || ${delivery.interactionId}::text
        and ${agentWakeupRequests.runId} = ${event.runId})`));
    const [run] = await tx.select({
      issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`,
      input: sql<unknown>`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput'`,
      openingResponses: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeOpeningHumanResponses'`,
      preparedPrompt: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,task,prompt}'`,
      preparedContinuation: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,continuationPrompt}'`,
    }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, event.companyId), eq(heartbeatRuns.id, event.runId)));
    const receipt = record(run?.input);
    const sealed = receipt.runId === event.runId && Array.isArray(receipt.answers) ? receipt.answers as SealedAnswer[] : [];
    const opening = await submittedOpening(tx, event, turnId);
    if (!opening) {
      if (sealed.length && await submissionLostWithController(tx, event, receipt.claimedAt))
        for (const answer of sealed) await settle(tx, event, turnId, answer.interactionId, answer.generation);
      return;
    }
    // An unrelated run's accepted opening (fresh bootstrap or resume) may already carry an unheld answer.
    // Settle it on that accepted evidence so a later Stop does not re-hold it and the next Send does not replay it.
    const witness = opening.branch ? record(record(run?.openingResponses)[opening.branch]) : {};
    const witnessIds = Object.keys(witness).filter(isUuidLike);
    const preparedMatches = opening.branch === "bootstrap"
      ? (typeof run?.preparedPrompt !== "string" || opening.prompt.includes(run.preparedPrompt))
      : opening.branch === "resume"
        ? (typeof run?.preparedContinuation !== "string" || opening.prompt.startsWith(run.preparedContinuation))
        : false;
    if (witnessIds.length && run?.issueId && isUuidLike(run.issueId) && preparedMatches) {
      const carried = await tx.select({ row: delivery, card: issueThreadInteractions }).from(delivery)
        .innerJoin(issueThreadInteractions, cardScope).where(and(
          eq(delivery.companyId, event.companyId), eq(delivery.issueId, run.issueId),
          isNull(delivery.heldAt), inArray(delivery.status, ["pending", "delivering", "fallback_queued"]),
          inArray(delivery.interactionId, witnessIds),
          eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered")))
        .orderBy(delivery.id).for("update", { of: delivery });
      for (const { row, card } of carried) {
        if (witness[card.id] !== openingAnswerRevision(card, opening.branch === "bootstrap")) continue;
        const [settled] = await tx.update(delivery).set({
          status: "delivered", deliveryMode: "coalesced", targetRunId: event.runId, targetTurnId: turnId,
          acknowledgedAt: now, attemptCount: nextGeneration, updatedAt: now,
        }).where(and(eq(delivery.id, row.id), eq(delivery.companyId, event.companyId), isNull(delivery.heldAt),
          inArray(delivery.status, ["pending", "delivering", "fallback_queued"]))).returning();
        if (settled) {
          await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: event.runId, finishedAt: now, updatedAt: now })
            .where(and(projection(settled), isNull(agentWakeupRequests.runId),
              inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])));
        }
      }
    }
    for (const answer of sealed) {
      if (answer.text && opening.prompt.includes(answer.text)) await settle(tx, event, turnId, answer.interactionId, answer.generation);
    }
  } else if (event.eventType === "runtime_request.resolved") {
    const request = compactLine(body.requestId) ?? compactLine(record(body.request).requestId);
    // A question closed without an answer (cancel, decline) gave the program nothing. Some Runner receipts name no action.
    if (!request || (body.action != null && body.action !== "submit")) return;
    // The program has this answer now, whatever our own note says yet: still being sent, noted as sent, held by a Stop, or
    // waiting in its own wake. One conditional update waits for the other writer and reads its result, so no order loses
    // this fact. An answer already given to another run is that run's.
    const now = new Date();
    const [row] = await tx.update(delivery).set({ status: "delivered", deliveryMode: "steered", targetRunId: event.runId,
      targetTurnId: turnId, authorizingReceiptId: null, acknowledgedAt: now, attemptCount: nextGeneration, updatedAt: now })
      .where(and(eq(delivery.companyId, event.companyId), eq(delivery.sourceRunId, event.runId),
        or(inArray(delivery.status, ["pending", "delivering", "held"]),
          and(eq(delivery.status, "reserved"), eq(delivery.targetRunId, event.runId)),
          and(eq(delivery.status, "fallback_queued"), isNull(delivery.targetRunId))),
        sql`exists (select 1 from ${issueThreadInteractions} where ${cardScope}
          and ${issueThreadInteractions.idempotencyKey} = ${`paperclip-runner-question:${event.runId}:${request}`})`)).returning();
    if (!row) return;
    await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: event.runId, finishedAt: now, updatedAt: now })
      .where(and(projection(row), isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])));
    // The live run took the answer, so what the card's own turn held on it comes back once (recordTerminal finds this row settled).
    await settleHeldOnAnswer(tx as unknown as Db, { companyId: event.companyId, cardId: row.interactionId, runId: event.runId, wakeKey: null, now });
    // The page reads from this record that the answer went into the running reply.
    await logActivityAfterCommit(tx as unknown as Db, { companyId: row.companyId, actorType: "system", actorId: "question-response-delivery",
      runId: event.runId, action: "issue.question_response_delivered", entityType: "issue", entityId: row.issueId,
      details: { deliveryId: row.id, interactionId: row.interactionId, sourceRunId: row.sourceRunId, targetRunId: event.runId, targetTurnId: turnId,
        correlationId: row.correlationId, payloadSha256: row.payloadSha256, deliveryStatus: row.status, deliveryMode: row.deliveryMode } });
  } else await settleSteers(tx, event, turnId);
}

export const answerCustody = { hold, reserve, inherit, seal, settle, release, reproject, queuedSteer, accept, savedAnswer, steer, refuseSteer, resetConversation };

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
    // A coalesced answer stays owed (fallback_queued) until its run's provider accepts the turn (answerCustody.accept).
    and(eq(d.status, "fallback_queued"), inArray(d.deliveryMode, ["wake_fallback", "coalesced"]), target),
    and(eq(d.status, "delivered"), eq(d.deliveryMode, "coalesced"), target)),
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
      ![...ENDED_ANSWER_STATES, ...HELD_ANSWER_STATES].includes(row.status)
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
    status: "delivered" | "fallback_queued" | "failed" | "reserved";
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
    // The receipt of the same answer holds the run and waits for this row, while this can wait for the run: replay as its victim.
    const updated = await retryDeadlockVictim(() => db.transaction(async (tx) => {
      noticePublications.length = 0;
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
          acknowledgedAt: input.status === "failed" || input.status === "reserved" ? null : at,
          answeringUserId: input.interaction.resolvedByUserId,
          lastErrorCode: input.errorCode ?? null,
          ...(input.countError ? { errorCount: sql`${issueQuestionResponseDeliveries.errorCount} + 1` } : {}),
          updatedAt: at,
        })
        .where(
          and(
            eq(issueQuestionResponseDeliveries.id, input.delivery.id),
            eq(issueQuestionResponseDeliveries.companyId, input.delivery.companyId),
            eq(issueQuestionResponseDeliveries.status, "delivering"),
            eq(
              issueQuestionResponseDeliveries.attemptCount,
              input.delivery.attemptCount,
            ),
          ),
        )
        .returning()
        .then((rows) => rows[0] ?? null);
      if (!row) {
        if (input.status === "fallback_queued") {
          const [current] = await tx.select({
            status: delivery.status, targetRunId: delivery.targetRunId,
            companyId: delivery.companyId, issueId: delivery.issueId, interactionId: delivery.interactionId,
          }).from(delivery).where(and(eq(delivery.id, input.delivery.id), eq(delivery.companyId, input.delivery.companyId))).limit(1);
          if (current?.status === "delivered" && current.targetRunId) {
            await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: current.targetRunId, finishedAt: at, updatedAt: at })
              .where(and(projection(current as DeliveryRow), isNull(agentWakeupRequests.runId),
                inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])));
          }
        }
        return null;
      }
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
            : input.status === "reserved" ? "issue.question_response_reserved" : "issue.question_response_delivered",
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
    }));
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
          input.interaction.resolvedByUserId && !input.interaction.resolvedByAgentId && agentId) {
        // Either claimant can commit; the typed head is not eligible until then. With cross-process work,
        // a process that does not own the live run wakes the owner, which steers it.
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
          inArray(agentWakeupRequests.status, [
            ...DURABLE_WAKE_REQUEST_STATUSES,
          ]),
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

    const [issue, agent, sourceRun, externalInteractionPublication] =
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
            status: "reserved",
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
      // Only the run the answer's wake is actually bound to receives it. A wake deferred behind another
      // queued run is owed by its own wake, not delivered to that run.
      const targetRun = wakeRun ?? durableWake?.run ?? null;
      const coalesced = Boolean(
        eligibleQueuedSuccessor && targetRun?.id === eligibleQueuedSuccessor.id,
      );
      return recordTerminal({
        delivery: claimed,
        interaction,
        // Bound to that queued run, but owed until its provider accepts the turn (answerCustody.accept).
        status: "fallback_queued",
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
          const targetRun = durableWake.run ?? null;
          const coalesced = Boolean(
            eligibleQueuedSuccessor &&
            targetRun?.id === eligibleQueuedSuccessor.id,
          );
          return recordTerminal({
            delivery: claimed,
            interaction,
            // Bound to that queued run, but owed until its provider accepts the turn (answerCustody.accept).
            status: "fallback_queued",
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
