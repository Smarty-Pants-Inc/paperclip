import { createHash } from "node:crypto";
import { heldAndNotSettled } from "./question-response-delivery.js";
import { answersOwedToOthers } from "./answers-not-brought.fork.js";
import { answersStartingAfter } from "./fallen-card-answer.fork.js";
import { and, asc, desc, eq, getTableColumns, gt, inArray, isNotNull, isNull, lte, or, sql } from "drizzle-orm";
import { z } from "zod";
import {
  agentWakeupRequests,
  heartbeatRuns,
  heartbeatRunEvents,
  issueComments,
  issueRecoveryActions,
  issueThreadInteractions,
  issues,
  type Db,
} from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { STORAGE_UNAVAILABLE_RETRY } from "../storage/storage-unavailable.js";
import { sanitizeQuarantinedCommentForHigherTrust } from "./source-trust.js";
import { hasConversationContinuationPolicy } from "./conversation-continuation.js";
import { queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { queuedInteractionId } from "./queued-interaction-response.js";
import { childReviewOutcomes } from "./native-runtime/child-review-outcomes.js";
import { isCompletedOnboardingHandoffWake } from "./chat-completion-delivery.js";
import { githubRecoveryReceipts } from "./chat-channels/github/recovery-receipts.js";
import { readTaskRetryIntent } from "./task-retry.js";
import { messagesKeptForTheirOwnRun } from "./heartbeat/waiting-try-person.fork.js";
import { isContextCompactionRun } from "./context-compaction.js";
import { personStopOutcome } from "./person-stop-result.js";
import { recordedUserStop } from "./run-cancellation.js";
import { runOfTaskSql } from "./recovery/task-runs.fork.js";
import { deliveredQueuedCommentIds, readByEarlierTurnCommentIds } from "./queued-comment-delivery.js";
import { historyExclusions, type HistoryExclusions } from "./native-runtime/crash-start-waiting.fork.js";
import { FIRST_TURN_QUEUED_INPUT_KEY, readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { HANDED_ON_FOR, NOT_ON_THEIR_ACCESS } from "../lib/queued-comment-context.js";
import type { NativeContinuationReadState } from "./native-runtime/native-turn-budget.js";
import { continuationResultIdentityKeys } from "./execution-continuation-identity.js";
import { STORED_REVISIONS_KEY, storedRevisionSha256 } from "./withheld-answers.js";
import { ANSWERING_RUNS_LOOKED_AT, answersByRun, isPersonMessage, readOpeningHistory } from "./native-runtime/opening-history-receipt.js";
import { NO_REQUEST_LEFT, takenBackByStop } from "./person-stop-result.js";
import { ownComputerPerson } from "../modules/external-agents/index.js";
export { continuationResultIdentityKeys } from "./execution-continuation-identity.js";

const retryWakeReasons = new Set(["task_retry", "retry_failed_run"]);
const maxRequeueChain = 32;
const MAX_CONTINUATION_RECOVERY_OUTCOMES = 8;
const MAX_CONTINUATION_RECOVERY_OUTCOMES_BYTES = 32 * 1024;
const MAX_COMPACT_RECONSTRUCTION_BYTES = 8 * 1024;

type RecoveryOutcomeEntry = NonNullable<ExecutionContinuationEnvelope["recoveryOutcomes"]>[number];

function compactOversizedRecoveryOutcome(entry: RecoveryOutcomeEntry): RecoveryOutcomeEntry {
  const decision = object(entry.decision);
  const serialized = JSON.stringify(entry.decision);
  const compact: Record<string, unknown> = {};
  for (const key of [
    "runId",
    "actorId",
    "recordedAt",
    "actionOutcome",
    "providerStopped",
    "providerStopProof",
    "controllerStopped",
    "controllerAuthorityDigest",
  ]) {
    const value = decision[key];
    if (
      typeof value === "boolean" ||
      (typeof value === "string" && value.length <= 256) ||
      (typeof value === "number" && Number.isSafeInteger(value))
    ) {
      compact[key] = value;
    }
  }
  if (
    decision.workspaceReconstruction !== undefined &&
    Buffer.byteLength(JSON.stringify(decision.workspaceReconstruction), "utf8") <= MAX_COMPACT_RECONSTRUCTION_BYTES
  ) {
    compact.workspaceReconstruction = decision.workspaceReconstruction;
  }
  compact.outcomeEvidenceOmitted = true;
  compact.decisionSha256 = `sha256:${createHash("sha256").update(serialized).digest("hex")}`;
  return { recoveryActionId: entry.recoveryActionId, decision: compact };
}

function selectBoundedRecoveryOutcomes(
  reconciliations: Array<{ id: string; evidence: Record<string, unknown> }>,
  priorityRunIds: Set<string>,
): RecoveryOutcomeEntry[] {
  const entries: RecoveryOutcomeEntry[] = reconciliations
    .filter((row) => row.evidence.executionReconciliation)
    .map((row) => ({
      recoveryActionId: row.id,
      decision: row.evidence.executionReconciliation,
    }));
  if (entries.length === 0) return [];

  const priorityIndices: number[] = [];
  const otherIndices: number[] = [];
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    const runId = string(object(entries[index]!.decision).runId);
    if (runId && priorityRunIds.has(runId)) {
      priorityIndices.push(index);
    } else {
      otherIndices.push(index);
    }
  }

  const selected = new Map<number, RecoveryOutcomeEntry>();
  let totalBytes = 2;
  for (const index of [...priorityIndices, ...otherIndices]) {
    if (selected.size >= MAX_CONTINUATION_RECOVERY_OUTCOMES) break;
    let candidate = entries[index]!;
    let candidateBytes = Buffer.byteLength(JSON.stringify(candidate), "utf8");
    if (candidateBytes + 2 > MAX_CONTINUATION_RECOVERY_OUTCOMES_BYTES) {
      candidate = compactOversizedRecoveryOutcome(candidate);
      candidateBytes = Buffer.byteLength(JSON.stringify(candidate), "utf8");
    }
    const separatorBytes = selected.size > 0 ? 1 : 0;
    if (totalBytes + separatorBytes + candidateBytes <= MAX_CONTINUATION_RECOVERY_OUTCOMES_BYTES) {
      selected.set(index, candidate);
      totalBytes += separatorBytes + candidateBytes;
    }
  }

  return [...selected.entries()]
    .sort(([a], [b]) => a - b)
    .map(([, entry]) => entry);
}

const savedRecordOperations = new Set([
  "PUT /api/issues/{id}/documents/{key}",
  "POST /api/issues/{id}/comments",
  "PATCH /api/issues/{id}",
]);

/** Project duplicate saved content, never the original execution receipt or user input. */
function continuationApiResult(operationId: string, result: unknown, companyId: string): unknown {
  const response = object(result);
  const data = object(response.data);
  if (!savedRecordOperations.has(operationId) || response.operationId !== operationId
    || response.ok !== true || typeof response.status !== "number" || response.status < 200 || response.status >= 300
    || data.companyId !== companyId || !z.string().uuid().safeParse(data.id).success) return result;
  const serialized = JSON.stringify(data);
  if (Buffer.byteLength(serialized) <= 4 * 1024) return result;
  const reference: Record<string, unknown> = {};
  for (const key of continuationResultIdentityKeys) {
    const value = data[key];
    if (value === null || typeof value === "string" && value.length <= 256
      || typeof value === "number" && Number.isSafeInteger(value)) reference[key] = value;
  }
  return { ...response, data: { ...reference, contentOmitted: true,
    contentSha256: `sha256:${createHash("sha256").update(serialized).digest("hex")}` } };
}

export class StaleExecutionContinuationError extends Error {
  constructor(readonly code: "continuation_task_ownership_changed" | "continuation_provider_changed") {
    super(code);
    this.name = "StaleExecutionContinuationError";
  }
}

const object = (v: unknown): Record<string, unknown> =>
  v && typeof v === "object" && !Array.isArray(v)
    ? (v as Record<string, unknown>)
    : {};
const string = (v: unknown) =>
  typeof v === "string" && v.length > 0 ? v : null;
/** A session control run (Compact now, a goal control or a goal heartbeat) submits that control, never the task's opening. */
export const submitsNoTaskOpening = (context: unknown) => {
  const snapshot = object(context);
  return isContextCompactionRun(snapshot) || !!string(snapshot.goalControlRequestId)?.trim()
    || snapshot.resumeSessionGoalHeartbeat === true;
};
const historyResult = sql<Record<string, unknown> | null>`case
  when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object' then (
    select coalesce(jsonb_object_agg(field.key, case
      when field.key = 'apiToolReceipts' and jsonb_typeof(field.value) = 'object' then (
        select coalesce(jsonb_object_agg(receipt.key, (
          select jsonb_object_agg(detail.key, detail.value)
          from jsonb_each(receipt.value) as detail(key, value)
          where detail.key in ('state', 'operationId', 'result')
        )), '{}'::jsonb)
        from jsonb_each(field.value) as receipt(key, value)
        where receipt.value->'state' = '"completed"'::jsonb
          and jsonb_typeof(receipt.value->'operationId') = 'string'
      )
      when field.key = 'workspaceRestoreRecovery' and jsonb_typeof(field.value) = 'object' then (
        select coalesce(jsonb_object_agg(detail.key, detail.value), '{}'::jsonb)
        from jsonb_each(field.value) as detail(key, value)
        where detail.key = 'schema'
      )
      else field.value end), '{}'::jsonb)
    from jsonb_each(${heartbeatRuns.resultJson}) as field(key, value)
    where field.key in ('apiToolReceipts', 'conversationContinuation', 'workspaceRestoreFailure', 'workspaceRestoreRecovery')
  ) else ${heartbeatRuns.resultJson} end`;
export function continuationOriginCommentIds(context: unknown): string[] {
  const c = object(context);
  const prior = object(c.executionContinuation);
  return [
    ...new Set(
      [
        c.commentId,
        c.latestCommentId,
        ...(Array.isArray(c.commentIds) ? c.commentIds : []),
        ...(Array.isArray(c.wakeCommentIds) ? c.wakeCommentIds : []),
        ...(Array.isArray(prior.originCommentIds)
          ? prior.originCommentIds
          : []),
      ].filter((v): v is string => typeof v === "string" && v.length > 0),
    ),
  ];
}

/**
 * Return the comment IDs explicitly represented in a delivered continuation.
 * An absent list is intentionally different from an empty list: historical or
 * third-party snapshots cannot prove what the provider received.
 */
export function deliveredContinuationCommentIds(context: unknown): {
  known: boolean;
  ids: Set<string>;
} {
  const c = object(context);
  const wake = object(c.paperclipWake);
  const continuation = object(c.executionContinuation);
  const ids = new Set<string>();
  let known = false;
  const collect = (value: unknown) => {
    if (!Array.isArray(value)) return;
    known = true;
    for (const item of value) {
      const id = typeof item === "string" ? item : string(object(item).id);
      if (id) ids.add(id);
    }
  };
  collect(wake.comments);
  collect(continuation.messages);
  return { known, ids };
}

/** Keep service/tool results and generated summaries out of human authority. */
export function projectHumanInteractionResponse(row: {
  id: string; kind: string; status: string; result: unknown;
  resolvedByUserId: string | null; resolvedByAgentId: string | null;
  resolvedByRunId: string | null; resolvedAt: Date | null;
}): NonNullable<ExecutionContinuationEnvelope["humanResponses"]>[number] | null {
  if (!row.resolvedByUserId || row.resolvedByAgentId || row.resolvedByRunId || !row.resolvedAt) return null;
  const result = object(row.result);
  let response: Record<string, unknown>;
  if (row.kind === "ask_user_questions" && row.status === "answered" && Array.isArray(result.answers)) {
    response = { answers: result.answers.map(value => {
      const answer = object(value);
      return { questionId: answer.questionId, optionIds: answer.optionIds, otherText: answer.otherText };
    }) };
  } else if (["request_confirmation", "request_checkbox_confirmation"].includes(row.kind)
    && ["accepted", "rejected"].includes(row.status) && result.outcome === row.status) {
    response = { outcome: result.outcome, reason: result.reason,
      ...(Array.isArray(result.selectedOptionIds) ? { selectedOptionIds: result.selectedOptionIds } : {}) };
  } else return null;
  return { id: row.id, kind: row.kind, status: row.status, resolvedByUserId: row.resolvedByUserId,
    resolvedAt: row.resolvedAt.toISOString(), result: response };
}

/** Also retain user direction delivered after the source run's initial wake. */
export async function currentContinuationOrigins(
  db: Db,
  companyId: string,
  issueId: string,
  context: unknown,
): Promise<string[]> {
  const candidates = continuationOriginCommentIds(context);
  // A run may create an interaction on another task. Its own comments do not
  // become authority on that task. Keep unknown references for dispatch to
  // reject, rather than silently claiming complete context.
  const foreignComments = candidates.length
    ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, companyId),
        sql`${issueComments.issueId} != ${issueId}`,
        inArray(sql<string>`${issueComments.id}::text`, candidates),
      ))
    : [];
  const foreignIds = new Set(foreignComments.map(row => row.id));
  const [latest] = await db
    .select({ id: issueComments.id })
    .from(issueComments)
    .where(
      and(
        eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, issueId),
        isNotNull(issueComments.authorUserId),
        isNull(issueComments.createdByRunId),
        isNull(issueComments.authorAgentId),
        isNull(issueComments.deletedAt),
      ),
    )
    .orderBy(desc(issueComments.createdAt), desc(issueComments.id))
    .limit(1);
  return [
    ...new Set([
      ...candidates.filter(id => !foreignIds.has(id)),
      ...(latest ? [latest.id] : []),
    ]),
  ];
}

/** Re-read task scope at dispatch, including messages already delivered to an earlier provider session. */
function requeueSourceRunId(context: Record<string, unknown>, retryOfRunId: string | null): string | null {
  if (retryOfRunId) return retryOfRunId;
  const retryOf = string(context.retryOfRunId);
  if (retryOf) return retryOf;
  if (!retryWakeReasons.has(string(context.wakeReason) ?? "")) return null;
  return string(object(context.explicitUserContinuation).previousRunId) ?? string(context.previousRunId);
}

async function requeuedWakeReason(db: Db, input: {
  companyId: string; issueId: string; runId?: string; context: Record<string, unknown>;
}): Promise<string | null> {
  const [current] = input.runId ? await db.select({ retryOfRunId: heartbeatRuns.retryOfRunId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))) : [];
  let next = requeueSourceRunId(input.context, current?.retryOfRunId ?? null);
  const visited = new Set<string>();
  while (next && !visited.has(next) && visited.size < maxRequeueChain) {
    visited.add(next);
    const [run] = await db.select({ context: heartbeatRuns.contextSnapshot, retryOfRunId: heartbeatRuns.retryOfRunId })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, next)));
    const context = object(run?.context);
    if (!run || context.issueId !== input.issueId) return null;
    const carried = string(object(object(context.executionContinuation).trigger).retriedReason);
    if (carried) return carried;
    next = requeueSourceRunId(context, run.retryOfRunId);
    if (!next) return string(context.wakeReason);
  }
  return null;
}

/** What a run's result keeps of a Stop. */
const stopEvidence = sql<Record<string, unknown> | null>`jsonb_strip_nulls(jsonb_build_object('cancellation', ${heartbeatRuns.resultJson}->'cancellation',
  'personStop', ${heartbeatRuns.resultJson}->'personStop', 'pauseStop', ${heartbeatRuns.resultJson}->'pauseStop', 'pauseTurnStop', ${heartbeatRuns.resultJson}->'pauseTurnStop'))`;
/** A person pressed Stop on this run. A Pause, and a queued message that interrupts, are no Stop: their work goes on. */
const stoppedByPerson = (run: { status: string; stop: Record<string, unknown> | null }) => !run.stop?.pauseStop && !run.stop?.pauseTurnStop
  && (recordedUserStop({ status: run.status, resultJson: run.stop })?.source === "operator" || personStopOutcome(run.stop) === "confirmed");

export async function buildExecutionContinuation(input: {
  db: Db;
  companyId: string;
  issueId: string;
  agentId: string;
  context: Record<string, unknown>;
  previousContextRunId?: string | null;
  /** Selected native session: omitted revisions never cross a session reset. */
  nativeSessionId?: string | null;
  nativeProviderSessionId?: string | null;
  /** Server-owned current run identity when validating dispatch authority. */
  runId?: string;
  summary: string | null;
  exposeLowTrustRaw: boolean;
  prospectiveTaskStatus?: "todo";
  /** Native-only preparation metadata, never serialized into the model prompt. */
  onNativeReadState?: (state: NativeContinuationReadState) => void;
  onHistoryExclusions?: (ids: ReadonlySet<string>) => void;
}): Promise<ExecutionContinuationEnvelope> {
  const { db, companyId, issueId } = input;
  const [issue] = await db
    .select()
    .from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (
    !issue ||
    issue.assigneeAgentId !== input.agentId ||
    issue.status === "cancelled" ||
    (issue.status === "done" && input.prospectiveTaskStatus !== "todo" && !await isCompletedOnboardingHandoffWake(db, {
      companyId, issueId, agentId: input.agentId,
      reason: string(input.context.wakeReason), contextSnapshot: input.context,
    }))
  )
    throw new StaleExecutionContinuationError("continuation_task_ownership_changed");
  // A check before admission has no run yet. At dispatch use one history boundary for the turn and its hand-over.
  const left: HistoryExclusions = input.runId ? await historyExclusions(db, { companyId, issueId, agentId: input.agentId, runId: input.runId,
    leavesWaitingMessages: input.context.leavesWaitingMessages === true, taken: input.context.parkedInputTaken }) : new Set<string>();
  input.onHistoryExclusions?.(left);
  const allRows = await db
    .select()
    .from(issueComments)
    .where(
      and(
        eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, issueId),
      ),
    )
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
  const rows = left.size ? allRows.filter(row => !left.has(row.id)) : allRows;
  const interactions = await db
    .select({ ...getTableColumns(issueThreadInteractions), withheld: heldAndNotSettled,
      result: sql<typeof issueThreadInteractions.$inferSelect.result>`case when ${heldAndNotSettled}
        then null else ${issueThreadInteractions.result} end` })
    .from(issueThreadInteractions)
    .where(
      and(
        eq(issueThreadInteractions.companyId, companyId),
        eq(issueThreadInteractions.issueId, issueId),
      ),
    )
    .orderBy(
      asc(issueThreadInteractions.createdAt),
      asc(issueThreadInteractions.id),
    );
  // Fork: what a person had said and what came along with the task has a turn of its own, on that person's access. Until then, and if that access
  // didn't carry it, no other turn is given it: the latest message counts as a turn's order, and one in a retry's history counts as delivered.
  const waiting = !rows.length && !interactions.length ? [] : await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId),
      or(eq(agentWakeupRequests.status, "deferred_issue_execution"), and(eq(agentWakeupRequests.status, "cancelled"), eq(agentWakeupRequests.error, NOT_ON_THEIR_ACCESS))),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.payload}->>${HANDED_ON_FOR}::text is not null`));
  const ownIds = new Set(continuationOriginCommentIds(input.context));
  const handedOn = new Set(waiting.flatMap(({ payload }) => queuedCommentIdsFromWakePayload(payload)).filter(id => !ownIds.has(id)));
  // Nor is another person's turn given an answer that starts once more by itself.
  const startsAfter = input.runId && interactions.length ? await answersStartingAfter(db, { companyId, issueId, runId: input.runId }) : new Set<string>();
  // Nor one whose start fell, also of a confirmed card, while it waits for the person who gave it.
  if (input.runId) for (const id of await answersOwedToOthers(db as Db, { companyId, issueId, agentId: input.agentId, runId: input.runId },
    interactions.flatMap(row => row.resolvedByUserId && row.id !== input.context.interactionId ? [row.resolvedByUserId] : []))) startsAfter.add(id);
  const told = interactions.filter(row => !startsAfter.has(row.id) && !waiting.some(({ payload }) => payload?.interactionId === row.id));
  const computerOwnerId = await ownComputerPerson(db, companyId, input.agentId);
  const answeredByOther = (row: { resolvedByUserId: string | null }) => computerOwnerId !== null
    && row.resolvedByUserId !== null && row.resolvedByUserId !== computerOwnerId;
  const triggerInteraction = interactions.find(
    (row) => !row.withheld && row.id === input.context.interactionId,
  );
  const explicitContinuation = object(input.context.explicitUserContinuation);
  const explicitUserSource = string(explicitContinuation.previousRunId);
  const interruptedSource = string(input.context.interruptedRunId);
  const resumeSourceRunId =
    explicitUserSource ??
    string(input.context.retryOfRunId) ??
    string(input.context.previousRunId) ??
    interruptedSource;
  const producerRunId = triggerInteraction?.sourceRunId ?? null;
  const requestedSourceRunId = resumeSourceRunId ?? producerRunId;
  const loadRun = async (id: string) => (await db
    .select({ context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson, status: heartbeatRuns.status, agentId: heartbeatRuns.agentId })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)))
  )[0];
  const candidate = requestedSourceRunId ? await loadRun(requestedSourceRunId) : null;
  // An interaction producer is provenance. Explicit resume history must still
  // belong to this task, and only task-scoped content can enter the envelope.
  const sourceRun = object(candidate?.context).issueId === issueId ? candidate : null;
  // interruptedRunId is a best-effort hint written when a run is interrupted.
  // After a cross-issue reassign it can name another task's run or a deleted
  // row. Unlike an explicit user resume or a retry chain, a hint that does
  // not resolve to this task must not fail the whole wake: degrade to "no
  // resume source" and continue.
  const staleInterruptedSource =
    interruptedSource !== null
    && resumeSourceRunId === interruptedSource
    && explicitUserSource === null
    && string(input.context.retryOfRunId) === null
    && string(input.context.previousRunId) === null
    && sourceRun === null;
  // A degraded hint falls back to the interaction producer so interaction
  // wakes keep their source attribution.
  const sourceRunId = staleInterruptedSource ? (producerRunId ?? null) : requestedSourceRunId;
  if (
    !staleInterruptedSource
    && ((requestedSourceRunId && !candidate) || (resumeSourceRunId && !sourceRun))
  )
    throw new Error(explicitUserSource ? "continuation_user_authorization_missing" : "continuation_source_context_missing");
  const producer = producerRunId === requestedSourceRunId ? candidate
    : producerRunId ? await loadRun(producerRunId) : null;
  if (producerRunId && !producer) throw new Error("continuation_source_context_missing");
  const producerIssueId = string(object(producer?.context).issueId);
  const producerOrigins = new Set(continuationOriginCommentIds(producer?.context));
  const recordedOrigins = triggerInteraction?.originCommentIds ?? [];
  const inheritedOrigins = recordedOrigins.filter(id => producerOrigins.has(id));
  // Older interactions copied the producer's origins without task scope.
  // Ignore only references proven to be comments on that producer's other
  // task. Missing rows, unrelated references, and explicit wake origins keep
  // the existing fail-closed check below.
  const inheritedForeignComments = producerIssueId && producerIssueId !== issueId && inheritedOrigins.length
    ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, companyId),
        sql`${issueComments.issueId}::text = ${producerIssueId}`,
        inArray(sql<string>`${issueComments.id}::text`, inheritedOrigins),
      ))
    : [];
  const inheritedForeignIds = new Set(inheritedForeignComments.map(row => row.id));
  // Fork: a source run can name what waits for its own turn as well: a fallen run that carried the words of several people gave them all back.
  const waits = (id: string) => left.has(id) && allRows.some(row => row.id === id);
  const sourceOrigins = continuationOriginCommentIds(sourceRun?.context);
  // The sweep names a predecessor even on a fresh request. Its source can change when a comment joins.
  // Retain history and explicit origins; only retire inherited requests with delivery proof for this revision.
  const answeredBySweepSource = input.context.assignedWorkViolation && sourceRun?.status === "succeeded"
    && sourceRunId === input.context.previousRunId && !explicitUserSource && !input.context.retryOfRunId
    ? await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: sourceRun.agentId,
        commentIds: sourceOrigins.filter(id => rows.some(row => row.id === id)) })
    : new Set<string>();
  // The storage retry copies its source's origins. A message returned to the queue in between still waits for its own turn.
  // A person's new message can join that retry and give it another reason. What it copied and still waits is left out then too.
  const storageRetry = input.context.wakeReason === STORAGE_UNAVAILABLE_RETRY.wakeReason && sourceRunId === input.context.retryOfRunId;
  const originCommentIds = [
    ...new Set([
      ...continuationOriginCommentIds(input.context).filter(id => !((storageRetry || left.waiting?.has(id)) && waits(id) && sourceOrigins.includes(id))),
      ...sourceOrigins.filter(id => !waits(id) && !answeredBySweepSource.has(id)),
      ...recordedOrigins.filter(id => !inheritedForeignIds.has(id)),
      ...(triggerInteraction?.sourceCommentId
        ? [triggerInteraction.sourceCommentId]
        : []),
    ]),
  ];
  // Missing source rows cannot silently become a claim of complete context.
  if (originCommentIds.some((id) => !rows.some((row) => row.id === id)))
    throw new Error("continuation_source_context_missing");
  // Fork: a retry opens without the messages that wait for a run of their own.
  const keptForTheirOwnRun = input.runId
    ? await messagesKeptForTheirOwnRun(db, { companyId, issueId, agentId: input.agentId, runId: input.runId }) : null;
  const isKept = (id: string) => handedOn.has(id) || (keptForTheirOwnRun?.has(id) && !originCommentIds.includes(id));
  // Fork: a message that a Stop gave back to its sender stays, with a note. The newest other one is the current request.
  const takenBack = await takenBackByStop(db, input);
  const requests = rows.filter((row) => (row.authorType ?? (row.authorUserId ? "user" : "")) === "user" && !row.createdByRunId && !row.deletedAt && row.body.trim() && !isKept(row.id));
  const currentRequest = requests.findLast((row) => !takenBack.has(row.id)) ?? requests.at(-1);
  const noRequestLeft = currentRequest && takenBack.has(currentRequest.id) ? currentRequest.id : null;
  const messages = rows.filter(row => !isKept(row.id)).map((row) => {
    const safe = input.exposeLowTrustRaw
      ? row
      : sanitizeQuarantinedCommentForHigherTrust(row);
    return {
      id: row.id,
      authorType:
        row.authorType ??
        (row.authorUserId ? "user" : row.authorAgentId ? "agent" : "system"),
      authorId: row.authorUserId ?? row.authorAgentId,
      createdByRunId: row.createdByRunId,
      body: row.deletedAt ? "" : (takenBack.get(row.id) ?? "") + (row.id === noRequestLeft ? `[${NO_REQUEST_LEFT}] ` : "") + safe.body,
      createdAt: row.createdAt.toISOString(),
      updatedAt: row.updatedAt.toISOString(),
      deleted: row.deletedAt !== null,
      sourceTrust: row.sourceTrust,
      // The page-only marker written when a native session starts fresh (paperclip-control-plane-port.ts).
      ...(!row.authorUserId && !row.authorAgentId && row.conversationSessionGeneration !== null &&
        row.presentation?.kind === "system_notice" && typeof (row.metadata as { sourceRunId?: unknown } | null)?.sourceRunId === "string"
        ? { freshSessionMarker: true as const } : {}),
    };
  });
  const previousRun = input.previousContextRunId
    ? (
        await db
          .select({ context: heartbeatRuns.contextSnapshot, nativeSessionId: heartbeatRuns.nativeSessionId, profile: heartbeatRuns.runnerProfileJson, createdAt: heartbeatRuns.createdAt,
            status: heartbeatRuns.status, stop: stopEvidence })
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.companyId, companyId),
              eq(heartbeatRuns.agentId, input.agentId),
              eq(heartbeatRuns.id, input.previousContextRunId),
              sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
            ),
          )
      )[0]
    : null;
  const priorEnvelope = object(previousRun?.context?.executionContinuation);
  const deliveredMessages = Array.isArray(priorEnvelope.messages)
    ? priorEnvelope.messages.map(object)
    : null;
  const [accepted] = input.previousContextRunId ? await db.select({ id: heartbeatRunEvents.id, seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, input.previousContextRunId),
    inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.started"]))).orderBy(asc(heartbeatRunEvents.seq)).limit(1) : [];
  const [previousGeneration] = input.previousContextRunId && input.nativeProviderSessionId
    ? await db.select({ payload: heartbeatRunEvents.payload, eventType: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, input.previousContextRunId),
      inArray(heartbeatRunEvents.eventType, ["session.started", "session.resumed", "session.reconciled"]),
      accepted ? sql`${heartbeatRunEvents.seq} <= ${accepted.seq}` : undefined,
    )).orderBy(desc(heartbeatRunEvents.seq)).limit(1) : [];
  // A run attached to the session's live warm process (run.attached for this run, before its turn was accepted)
  // submitted the compact prompt: the Runner sends it to a session it attached to, the bootstrap only to a new one.
  const [warmAttached] = input.previousContextRunId && accepted
    ? await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, input.previousContextRunId),
      eq(heartbeatRunEvents.eventType, "run.attached"), sql`${heartbeatRunEvents.seq} <= ${accepted.seq}`,
      sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'sameSession' = 'true'`,
      sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'runId' = ${input.previousContextRunId}`,
    )).limit(1) : [];
  const priorCoverage = object(priorEnvelope.coverage);
  const savedReadState = object(previousRun?.context?.nativeContinuationReadState);
  const checkpoint = object(object(previousRun?.profile).sessionCheckpoint);
  const savingSessionId = previousRun?.nativeSessionId ?? string(checkpoint.sessionId);
  // Pre-upgrade read states had no generation fields. Infer their authority
  // only from the saving run loaded above, never from caller context or the
  // requested session alone. Explicit null/partial generation is not legacy.
  // A normalized session can survive provider replacement: absence of all
  // provider evidence must never manufacture omission authority.
  const savingEventProviderId = string(object(object(object(previousGeneration?.payload).prpEvent).payload).providerSessionId);
  const savingProviderId = string(checkpoint.providerSessionId) ?? savingEventProviderId;
  const legacySameSession = !!savingProviderId && savingProviderId === input.nativeProviderSessionId
    && !!input.nativeSessionId && !!input.nativeProviderSessionId
    && savingSessionId === input.nativeSessionId
    && (!string(checkpoint.sessionId) || checkpoint.sessionId === input.nativeSessionId)
    && (!string(checkpoint.providerSessionId) || checkpoint.providerSessionId === input.nativeProviderSessionId)
    && (!savingEventProviderId || savingEventProviderId === input.nativeProviderSessionId)
    && !Object.hasOwn(savedReadState, "nativeSessionId") && !Object.hasOwn(savedReadState, "providerSessionId");
  // Only a run that submitted the task's opening delivers anything; a session control run's witnesses prove its
  // session, not delivery, so none of them credits it (its own receipt, its snapshot, its coverage or its reads).
  const taskOpening = !!previousRun && !submitsNoTaskOpening(previousRun.context);
  const legacyReadIds = new Set<string>(legacySameSession && taskOpening && Array.isArray(savedReadState.readCommentIds)
    ? (savedReadState.readCommentIds as unknown[]).filter((id): id is string => typeof id === "string") : []);
  const legacyReadAt = Date.parse(typeof savedReadState.lastRunAt === "string" ? savedReadState.lastRunAt : "");
  const legacyReadRevision = (message: ExecutionContinuationEnvelope["messages"][number]) => legacyReadIds.has(message.id)
    && Number.isFinite(legacyReadAt) && Date.parse(message.createdAt) < legacyReadAt && Date.parse(message.updatedAt) < legacyReadAt;
  // A run whose provider records no session event and no provider id in its coverage (Pi) still records the
  // generation it resumed: its read state names the native and provider session it prepared for. That is the
  // provider at its acceptance unless the provider session was replaced before it, which its checkpoint would show
  // (a different provider id), so the checkpoint must agree when it names one.
  const savedReadProviderId = string(savedReadState.nativeSessionId) === input.nativeSessionId
    && (!string(checkpoint.providerSessionId) || checkpoint.providerSessionId === string(savedReadState.providerSessionId))
    ? string(savedReadState.providerSessionId) : undefined;
  const eventOrCoverageProviderId = savingEventProviderId ?? string(priorCoverage.providerSessionId);
  const sameGeneration = legacySameSession || (!!input.nativeSessionId && input.nativeSessionId === previousRun?.nativeSessionId
    && !!input.nativeProviderSessionId
    && (eventOrCoverageProviderId ?? savedReadProviderId) === input.nativeProviderSessionId);
  // A witness proves the session, not what the run's opening carried: the stored snapshot is not what the run
  // delivered (its opening could clip it). Only revisions its opening carried WHOLE count, from its receipt, in the
  // form the run submitted: a session.started event proves the bootstrap (a fresh session), a resume event or an
  // attachment to the warm process proves the compact prompt when the run had one; with neither (the read state, or the coverage alone) a revision both forms
  // carried. Revisions the run itself already counted as delivered (its snapshot without its own delta) stay delivered.
  // A session control run's receipt was recorded before dispatch and proves nothing: only what it carried forward counts.
  // Under an event or the coverage, a run recorded before receipts existed keeps its snapshot as the witness.
  const readStateWitness = sameGeneration && !legacySameSession && !eventOrCoverageProviderId;
  const previousProfile = object(previousRun?.profile);
  const recordedReceipt = previousProfile.nativeDeliveredContinuationMessages !== null
    && typeof previousProfile.nativeDeliveredContinuationMessages === "object";
  const receiptWitness = readStateWitness || (sameGeneration && !legacySameSession && taskOpening && recordedReceipt);
  // Fork: a message the opening carried cut, or left out and counted in its omission note, is told too, at the revision
  // the run's snapshot holds: its history receipt says which are not (opening-history-receipt.ts). Without this, a long
  // task's old messages, which no bounded opening can carry whole, stayed new for ever. A run of an older server has no
  // such receipt: its conversation gets the long form once more.
  const newestByPerson = new Map<string | null, string>();
  for (const message of messages) if (isPersonMessage(message) && !message.deleted) newestByPerson.set(message.authorId, message.id);
  const newestOfAPerson = new Set(newestByPerson.values());
  // Fork: a run that did not succeed and whose turn the provider never completed was cut in that turn. Nothing shows that
  // the conversation a later run resumes holds what the turn carried, so its opening proves nothing; what the run itself
  // counted as told before stays told. A failed turn's event is no proof: a lost Runner's turn gets one too.
  const cutInTurn = async (run: { id: string; status: string }) => run.status !== "succeeded"
    && !(await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.completed"))).limit(1)).length;
  const previousCut = !!previousRun && !!accepted && await cutInTurn({ id: input.previousContextRunId!, status: previousRun.status });
  let readRunCut = previousCut;
  type LastTurn = { whole: Record<string, unknown>; cut: Record<string, unknown>; delta: Record<string, unknown> };
  /** The revisions a run's opening told its session of (its receipts, in the form it submitted) and those it carried
   * forward, and whether that is every message of its snapshot but the ones it owes. */
  const wholeDelivery = (run: { profile: Record<string, unknown>; envelope: Record<string, unknown>; opening: boolean;
    cut: boolean; generationEvent: string | null; warmAttached: boolean }) => {
    const proven = new Map<string, string>();
    const delivered = run.opening && !run.cut ? object(run.profile.nativeDeliveredContinuationMessages) : {};
    const bootstrap = run.cut ? {} : object(run.profile.nativeBootstrapDeliveredContinuationMessages);
    const compact = typeof object(run.profile.nativeExecutionInput).continuationPrompt === "string";
    const submittedForm = !compact || run.warmAttached ? "delivered" : !run.generationEvent ? "both"
      : run.generationEvent === "session.started" ? "bootstrap" : "delivered";
    const receipt = submittedForm === "bootstrap" ? bootstrap : delivered;
    for (const [id, revision] of Object.entries(receipt)) {
      if (typeof revision === "string" && (submittedForm !== "both" || bootstrap[id] === revision)) proven.set(id, revision);
    }
    const ownDelta = Array.isArray(object(run.envelope.resumeDelta).messages)
      ? new Set((object(run.envelope.resumeDelta).messages as unknown[]).map(owed => object(owed).id)) : null;
    // Fork: a run whose resume failed opened a new thread with the bootstrap. What it had carried forward for the old
    // thread proves nothing about the new one.
    const replacedThread = run.generationEvent === "session.started" && !run.warmAttached;
    const forms = (submittedForm === "both" ? ["delivered", "bootstrap"] as const : [submittedForm] as const)
      .map(form => ({ whole: form === "bootstrap" ? bootstrap : delivered, history: run.opening && !run.cut ? readOpeningHistory(run.profile, form) : null }));
    const told = (id: string, revision: string) => forms.every(({ whole, history }) => whole[id] === revision
      || (!!history && (history.of === "snapshot" || !!ownDelta?.has(id)) && history.owed[id] !== revision
        && !(history.cut[id] === revision && newestOfAPerson.has(id))));
    for (const prior of Array.isArray(run.envelope.messages) ? run.envelope.messages.map(object) : []) {
      if (typeof prior.id !== "string" || typeof prior.updatedAt !== "string") continue;
      if ((ownDelta && !replacedThread && !ownDelta.has(prior.id)) || told(prior.id, prior.updatedAt)) proven.set(prior.id, prior.updatedAt);
    }
    // Fork: what the run's turn showed, whatever became of it, and what its own delta said of the messages before it. With
    // no session event the session this run resumes is the one that run resumed, so it got the prompt for a resume.
    const form = submittedForm === "bootstrap" ? "bootstrap" : "delivered";
    const carried: LastTurn = { whole: run.opening ? object(run.profile[form === "bootstrap" ? "nativeBootstrapDeliveredContinuationMessages" : "nativeDeliveredContinuationMessages"]) : {},
      cut: run.opening ? readOpeningHistory(run.profile, form)?.cut ?? {} : {}, delta: replacedThread ? {} : object(run.envelope.resumeDelta) };
    // A run that says nothing of what it left out (a session control, a chat turn) still leaves an accounted delta as one.
    return { proven, carried, accounted: forms.every(({ history }) => history !== null)
      || (!replacedThread && object(run.envelope.resumeDelta).historyAccounted === true) };
  };
  /** The session events of a run before its first turn was accepted: they tell which form of its opening it submitted. */
  const submittedOpening = async (runId: string) => {
    const opening = await db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload, seq: heartbeatRunEvents.seq })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
        inArray(heartbeatRunEvents.eventType, ["session.started", "session.resumed", "session.reconciled", "run.attached", "turn.accepted", "turn.started"])))
      .orderBy(asc(heartbeatRunEvents.seq));
    const firstAccepted = opening.findIndex(event => event.type === "turn.accepted" || event.type === "turn.started");
    const beforeAcceptance = firstAccepted < 0 ? opening : opening.slice(0, firstAccepted);
    return { generationEvent: beforeAcceptance.filter(event => event.type.startsWith("session.")).at(-1)?.type ?? null,
      warmAttached: beforeAcceptance.some(event => event.type === "run.attached"
        && object(object(object(event.payload).prpEvent).payload).sameSession === true
        && object(object(object(event.payload).prpEvent).payload).runId === runId) };
  };
  let { proven: provenWhole, accounted: historyAccounted, carried: lastTurn } = receiptWitness ? wholeDelivery({ profile: previousProfile, envelope: priorEnvelope, opening: taskOpening, cut: previousCut,
    generationEvent: savingEventProviderId ? previousGeneration?.eventType ?? null : null, warmAttached: !!warmAttached })
    : { proven: new Map<string, string>(), accounted: false, carried: { whole: {}, cut: {}, delta: {} } as LastTurn };
  const omitted = accepted && taskOpening && input.nativeSessionId && savingSessionId === input.nativeSessionId
    && priorCoverage.nativeSessionId === input.nativeSessionId
    && input.nativeProviderSessionId && (priorCoverage.providerSessionId === input.nativeProviderSessionId
      || (!Object.hasOwn(priorCoverage, "providerSessionId") && legacySameSession))
    && Array.isArray(priorCoverage.omitted)
    ? priorCoverage.omitted.map(object) : [];
  const omittedRevision = (message: ExecutionContinuationEnvelope["messages"][number]) => omitted.some(prior => prior.id === message.id && prior.updatedAt === message.updatedAt);
  // Both the native delta and the read set need the same delivery witness,
  // even when the caller does not request read-state budget metadata.
  // A session control run proved by an event or its coverage delivered nothing: the walk-back below finds the last task
  // run instead. Under the read-state witness its carried-forward revisions (above) are what it delivered.
  let readEnvelope = sameGeneration && accepted && (taskOpening || readStateWitness) ? priorEnvelope : null;
  // The run whose accepted turn delivered `readEnvelope`, with its context (its first-turn receipt).
  let readRun: { id: string; context: unknown; status: string; stop: Record<string, unknown> | null } | null = readEnvelope && taskOpening && previousRun && input.previousContextRunId
    ? { id: input.previousContextRunId, context: previousRun.context, status: previousRun.status, stop: previousRun.stop } : null;
  let foundByReceipt = false;
  if (!readEnvelope && previousRun && input.nativeSessionId && input.nativeProviderSessionId
    && (!savingSessionId || savingSessionId === input.nativeSessionId)) {
    // A predecessor that proves no delivery neither delivers its snapshot nor
    // erases earlier delivery: a refused preparation, a failure before the run
    // got a session, or an accepted turn with no provider witness. Only a
    // predecessor that names a DIFFERENT session stops the walk back. Recover
    // the last accepted snapshot even if saved reads have already collapsed.
    // Each candidate must itself prove this generation with the witnesses of
    // the direct path: the provider at that run's FIRST acceptance, not at a
    // later replacement, else the provider sealed into its cut coverage.
    // Never look beyond the predecessor.
    const [lastAccepted] = await db.select({ id: heartbeatRuns.id, envelope: sql<Record<string, unknown>>`${heartbeatRuns.contextSnapshot}->'executionContinuation'`,
      firstTurnQueuedInput: sql<unknown>`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput'`,
      profile: heartbeatRuns.runnerProfileJson, status: heartbeatRuns.status, stop: stopEvidence,
      eventOrCoverage: sql<boolean>`coalesce((select generation.payload->'prpEvent'->'payload'->>'providerSessionId'
          from ${heartbeatRunEvents} generation
          where generation.company_id = ${companyId} and generation.run_id = "heartbeat_runs"."id"
            and generation.event_type in ('session.started', 'session.resumed', 'session.reconciled')
          limit 1), ${heartbeatRuns.contextSnapshot}->'executionContinuation'->'coverage'->>'providerSessionId') is not null` })
      .from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, input.agentId),
        sql`coalesce(${heartbeatRuns.nativeSessionId}::text, ${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'->>'sessionId') = ${input.nativeSessionId}`,
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
        lte(heartbeatRuns.createdAt, previousRun.createdAt),
        // Only a run that submitted the task's opening delivered its snapshot.
        sql`nullif(btrim(coalesce(${heartbeatRuns.contextSnapshot}->>'contextCompactionRequestId', '')), '') is null`,
        sql`nullif(btrim(coalesce(${heartbeatRuns.contextSnapshot}->>'goalControlRequestId', '')), '') is null`,
        sql`coalesce(${heartbeatRuns.contextSnapshot}->'resumeSessionGoalHeartbeat', 'false'::jsonb) <> 'true'::jsonb`,
        input.runId ? sql`${heartbeatRuns.id} <> ${input.runId}` : undefined,
        sql`exists (select 1 from ${heartbeatRunEvents} any_accepted
          where any_accepted.company_id = ${companyId} and any_accepted.run_id = "heartbeat_runs"."id"
            and any_accepted.event_type in ('turn.accepted', 'turn.started'))`,
        sql`coalesce((select generation.payload->'prpEvent'->'payload'->>'providerSessionId'
          from ${heartbeatRunEvents} generation
          where generation.company_id = ${companyId} and generation.run_id = "heartbeat_runs"."id"
            and generation.event_type in ('session.started', 'session.resumed', 'session.reconciled')
            and generation.seq <= (select first_accepted.seq from ${heartbeatRunEvents} first_accepted
              where first_accepted.company_id = ${companyId} and first_accepted.run_id = "heartbeat_runs"."id"
                and first_accepted.event_type in ('turn.accepted', 'turn.started')
              order by first_accepted.seq limit 1)
          order by generation.seq desc limit 1),
          ${heartbeatRuns.contextSnapshot}->'executionContinuation'->'coverage'->>'providerSessionId',
          -- No session event and no provider in the coverage (Pi, a warm attachment): the read state names the session
          -- the run prepared for, which its checkpoint must not contradict.
          case when ${heartbeatRuns.contextSnapshot}->'nativeContinuationReadState'->>'nativeSessionId' = ${input.nativeSessionId}
            and coalesce(${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'->>'providerSessionId',
              ${heartbeatRuns.contextSnapshot}->'nativeContinuationReadState'->>'providerSessionId')
              = ${heartbeatRuns.contextSnapshot}->'nativeContinuationReadState'->>'providerSessionId'
            then ${heartbeatRuns.contextSnapshot}->'nativeContinuationReadState'->>'providerSessionId' end) = ${input.nativeProviderSessionId}`,
      )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    readEnvelope = lastAccepted ? object(lastAccepted.envelope) : null;
    readRun = lastAccepted ? { id: lastAccepted.id, status: lastAccepted.status, stop: lastAccepted.stop, context: { [FIRST_TURN_QUEUED_INPUT_KEY]: lastAccepted.firstTurnQueuedInput } } : null;
    readRunCut = !!lastAccepted && await cutInTurn(lastAccepted);
    // The run found delivered what its own receipt proves, as on the direct path: under its read state always, under an
    // event or its coverage when it recorded one.
    const foundProfile = object(lastAccepted?.profile);
    if (lastAccepted && readEnvelope && (!lastAccepted.eventOrCoverage || (foundProfile.nativeDeliveredContinuationMessages !== null
      && typeof foundProfile.nativeDeliveredContinuationMessages === "object"))) {
      ({ proven: provenWhole, accounted: historyAccounted, carried: lastTurn } = wholeDelivery({ profile: foundProfile, envelope: readEnvelope, opening: true, cut: readRunCut, ...await submittedOpening(lastAccepted.id) }));
      foundByReceipt = true;
    }
  }
  const readMessages = readEnvelope && Array.isArray(readEnvelope.messages) ? readEnvelope.messages.map(object) : null;
  // Messages that arrived while that run was starting joined its first turn, appended after the opening it carried
  // (first-turn-queued-input.ts): its accepted turn delivered them at the revision its receipt sealed, when it carried
  // them whole. A later edit, or a message cut at the first turn's limits, is still owed. Same evidence as firstTurnDeliveredSql (queued-comment-delivery.ts).
  const firstTurnReceipt = readRun ? readFirstTurnQueuedInputReceipt({ id: readRun.id, contextSnapshot: readRun.context }) : null;
  const firstTurnSealedAt = firstTurnReceipt ? Date.parse(firstTurnReceipt.claimedAt) : Number.NaN;
  const inFirstTurn = (message: ExecutionContinuationEnvelope["messages"][number]) => !!firstTurnReceipt
    && Number.isFinite(firstTurnSealedAt) && firstTurnReceipt.commentIds.includes(message.id)
    && Date.parse(message.updatedAt) <= firstTurnSealedAt;
  // Only a message the first turn carried whole: a cut one still owes its rest.
  const joinedFirstTurn = (message: ExecutionContinuationEnvelope["messages"][number]) => inFirstTurn(message) && !readRunCut
    && !!firstTurnReceipt?.wholeCommentIds?.includes(message.id);
  const deliveredById = new Map(readMessages?.map(prior => [prior.id, prior]) ?? []);
  const readCoverage = object(readEnvelope?.coverage);
  const readOmitted = readEnvelope === priorEnvelope ? omitted
    : readCoverage.nativeSessionId === input.nativeSessionId && readCoverage.providerSessionId === input.nativeProviderSessionId
      && Array.isArray(readCoverage.omitted) ? readCoverage.omitted.map(object) : [];
  // Ours: a saved snapshot keeps its messages masked (withheld-answers.ts storedContinuationProjection), with the digest of
  // each stored body beside them: an unchanged message is recognised by that digest, never by the text.
  const sameStoredBody = (envelope: Record<string, unknown> | null, prior: Record<string, unknown>,
    message: ExecutionContinuationEnvelope["messages"][number]) => prior.body === message.body
    || object(object(envelope?.[STORED_REVISIONS_KEY]).messages)[message.id] === storedRevisionSha256(message.body);
  const acceptedSnapshotRevision = (message: ExecutionContinuationEnvelope["messages"][number]) => {
    if (!readMessages) return false;
    if (joinedFirstTurn(message)) return true;
    if ((receiptWitness && readEnvelope === priorEnvelope) || foundByReceipt) {
      // Fork: a text that changed without a new revision is new too.
      const saved = deliveredById.get(message.id);
      return provenWhole.get(message.id) === message.updatedAt && (!saved || sameStoredBody(readEnvelope, saved, message));
    }
    const prior = deliveredById.get(message.id);
    return readOmitted.some(prior => prior.id === message.id && prior.updatedAt === message.updatedAt)
      || !!(prior && prior.updatedAt === message.updatedAt && sameStoredBody(readEnvelope, prior, message)
      && prior.deleted === message.deleted && prior.authorId === message.authorId
      && (prior.createdByRunId ?? null) === message.createdByRunId && JSON.stringify(prior.sourceTrust) === JSON.stringify(message.sourceTrust));
  };
  // Fork: the session wrote this comment itself, in the last run it accepted a turn of: it knows the text while no one
  // edited it. Only a run that ended well counts, since a failed one can be resumed from a state before the comment.
  const ownComment = (message: ExecutionContinuationEnvelope["messages"][number]) => !!readEnvelope && readRun?.status === "succeeded"
    && message.createdByRunId === readRun.id && message.authorType === "agent" && message.authorId === input.agentId
    && !message.deleted && message.updatedAt === message.createdAt;
  const byOthers = (message: ExecutionContinuationEnvelope["messages"][number]) => message.authorType !== "system"
    && !(message.authorType === "agent" && message.authorId === input.agentId);
  // Fork: a conversation that goes on may have such a message without its note. The message itself didn't change, so say it once.
  const owesNote = (message: ExecutionContinuationEnvelope["messages"][number]) => takenBack.has(message.id)
    && !(readMessages ?? deliveredMessages)?.some(prior => prior.id === message.id && sameStoredBody(readEnvelope ?? priorEnvelope, prior, message));
  const resumeDelta: ExecutionContinuationEnvelope["resumeDelta"] =
    deliveredMessages && input.previousContextRunId
      ? {
          baseRunId: input.previousContextRunId,
          messages: messages.filter(
            (message) =>
              originCommentIds.includes(message.id) || owesNote(message) ||
              // A saved snapshot without provider evidence is not authority
              // to hide a body from a selected native generation, either.
              !(omittedRevision(message) || legacyReadRevision(message) || ownComment(message) || acceptedSnapshotRevision(message) || (!input.nativeSessionId && deliveredMessages.some(
                (prior) =>
                  prior.id === message.id &&
                  prior.updatedAt === message.updatedAt &&
                  sameStoredBody(priorEnvelope, prior, message) &&
                  prior.deleted === message.deleted &&
                  prior.authorId === message.authorId &&
                  (prior.createdByRunId ?? null) === message.createdByRunId &&
                  JSON.stringify(prior.sourceTrust) ===
                    JSON.stringify(message.sourceTrust),
              ))),
          ),
        }
      : undefined;
  if (resumeDelta && readMessages) {
    // Fork: which of these the session was never told of, whatever an opening of this run does with them. After an older
    // server's receipt the delta also holds old messages nothing proves: only those that came since then are owed.
    const arrived = (message: ExecutionContinuationEnvelope["messages"][number]) => deliveredById.get(message.id)?.updatedAt !== message.updatedAt;
    const accounted = (((receiptWitness && readEnvelope === priorEnvelope) || foundByReceipt) && historyAccounted)
      || resumeDelta.messages.every(message => arrived(message) || originCommentIds.includes(message.id));
    const earlierOwed = object(readEnvelope?.resumeDelta).owedMessageIds;
    const owedMessageIds = resumeDelta.messages.filter(message => byOthers(message) && !message.deleted
      && (accounted || arrived(message) || (Array.isArray(earlierOwed) && earlierOwed.includes(message.id)))).map(message => message.id);
    if (owedMessageIds.length) resumeDelta.owedMessageIds = owedMessageIds;
    if (accounted) resumeDelta.historyAccounted = true;
    // Fork: what the turn must say beside a message it carries again. One that an earlier turn showed cut comes whole after
    // messages that were written later, and one that a cut turn carried may have been acted on. Both hold for this
    // revision only: an edited message is new.
    const unchanged = (message: ExecutionContinuationEnvelope["messages"][number]) => {
      const saved = deliveredById.get(message.id);
      return !saved || (saved.updatedAt === message.updatedAt && sameStoredBody(readEnvelope, saved, message));
    };
    const toldWhole = (message: ExecutionContinuationEnvelope["messages"][number]) => !readRunCut
      && (joinedFirstTurn(message) || lastTurn.whole[message.id] === message.updatedAt);
    const shownCut: Record<string, boolean> = {}, cutTurnMessageIds: string[] = [], stoppedTurnMessageIds: string[] = [];
    const newIn = (envelope: Record<string, unknown>) => new Set<unknown>([...(Array.isArray(envelope.originCommentIds) ? envelope.originCommentIds : []),
      ...(Array.isArray(object(envelope.resumeDelta).messages) ? (object(envelope.resumeDelta).messages as unknown[]).map(message => object(message).id) : [])]);
    // Fork: a turn that a person stopped can have ended its run well: the messages it showed cut still follow whole.
    const lastTurnStopped = !!readRun && stoppedByPerson(readRun), earlierStopped = lastTurn.delta.stoppedTurnMessageIds;
    // Fork: turns of this session that ended without becoming the task session's last run, as a stopped one can.
    const sinceBase = previousRun && input.nativeSessionId ? await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, stop: stopEvidence,
      profile: heartbeatRuns.runnerProfileJson, envelope: sql<Record<string, unknown>>`${heartbeatRuns.contextSnapshot}->'executionContinuation'`,
      firstTurnQueuedInput: sql<unknown>`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, input.agentId),
        eq(heartbeatRuns.nativeSessionId, input.nativeSessionId), runOfTaskSql(companyId, issueId, previousRun.createdAt),
        gt(heartbeatRuns.createdAt, previousRun.createdAt), input.runId ? sql`${heartbeatRuns.id} <> ${input.runId}` : undefined,
        sql`exists (select 1 from ${heartbeatRunEvents} any_accepted where any_accepted.company_id = ${companyId}
          and any_accepted.run_id = "heartbeat_runs"."id" and any_accepted.event_type in ('turn.accepted', 'turn.started'))`,
      )).orderBy(desc(heartbeatRuns.createdAt)).limit(5) : [];
    const carriedSince = new Map<string, "cut" | "stopped">();
    for (const run of sinceBase) {
      const submitted = await submittedOpening(run.id), envelope = object(run.envelope);
      if (submitted.generationEvent === "session.started" || !await cutInTurn(run)) continue;
      const { carried } = wholeDelivery({ profile: object(run.profile), envelope, opening: true, cut: true, ...submitted });
      const joined = readFirstTurnQueuedInputReceipt({ id: run.id, contextSnapshot: { [FIRST_TURN_QUEUED_INPUT_KEY]: run.firstTurnQueuedInput } });
      const newThere = newIn(envelope);
      for (const message of resumeDelta.messages) {
        if (carriedSince.get(message.id) === "stopped" || !((joined?.commentIds.includes(message.id) && Date.parse(message.updatedAt) <= Date.parse(joined.claimedAt)) || (newThere.has(message.id)
          && (carried.whole[message.id] === message.updatedAt || carried.cut[message.id] === message.updatedAt)))) continue;
        // A person's Stop holds, whatever became of the turns after it that carried the message at this revision.
        const stoppedThere = stoppedByPerson(run) || (Array.isArray(carried.delta.stoppedTurnMessageIds) && carried.delta.stoppedTurnMessageIds.includes(message.id));
        if (stoppedThere || !carriedSince.has(message.id)) carriedSince.set(message.id, stoppedThere ? "stopped" : "cut");
      }
    }
    const earlierCut = object(lastTurn.delta.shownCut), earlierCutTurn = lastTurn.delta.cutTurnMessageIds;
    // Of all that a cut turn carried, only what was new in it can have been acted on there.
    const newInLastTurn = newIn(object(readEnvelope));
    for (const message of resumeDelta.messages) {
      if (message.deleted || !unchanged(message) || toldWhole(message)) continue;
      const inLastTurn = lastTurn.whole[message.id] === message.updatedAt || lastTurn.cut[message.id] === message.updatedAt
        || (inFirstTurn(message) && !!firstTurnReceipt?.wholeCommentIds);
      const newThere = inLastTurn && byOthers(message) && (newInLastTurn.has(message.id) || inFirstTurn(message));
      const since = byOthers(message) ? carriedSince.get(message.id) : undefined;
      const stopped = since === "stopped" || (lastTurnStopped && newThere) || (Array.isArray(earlierStopped) && earlierStopped.includes(message.id));
      if (since || stopped || (readRunCut && newThere) || (Array.isArray(earlierCutTurn) && earlierCutTurn.includes(message.id))) cutTurnMessageIds.push(message.id);
      if (stopped) stoppedTurnMessageIds.push(message.id);
      if (Object.hasOwn(earlierCut, message.id) || (!readRunCut && inLastTurn)) {
        shownCut[message.id] = earlierCut[message.id] === true
          || messages.slice(messages.findIndex(({ id }) => id === message.id) + 1).some(later => toldWhole(later) && !later.deleted && byOthers(later));
      }
    }
    if (Object.keys(shownCut).length) resumeDelta.shownCut = shownCut;
    if (cutTurnMessageIds.length) resumeDelta.cutTurnMessageIds = cutTurnMessageIds;
    if (stoppedTurnMessageIds.length) resumeDelta.stoppedTurnMessageIds = stoppedTurnMessageIds;
  }
  // Fork: what a new conversation of this agent counts as answered (opening-history-receipt.ts): the last answer that a
  // turn of its own that ended well wrote, and what that turn had shown the agent by then. Another agent's note is no
  // answer, nor is what this agent wrote in a turn that was cut, or what names no run. It asks from the newest answer
  // back, ten runs at a time, and stops at the first that counts: a task can have hundreds of runs with a large saved
  // context each, and some callers hold the task's row. So the runs' own columns decide, and only a run that can be the
  // one has its context opened. After ANSWERING_RUNS_LOOKED_AT runs it knows of no answer: nothing then counts as
  // answered, and the opening says only that it may not have been (answerUnknown).
  const lastAnswer = async (): Promise<{ lastAnswerId?: string; notShownIds?: string[] }> => {
    const candidates = [...answersByRun(messages, input.agentId)].filter(([runId]) => runId !== input.runId).slice(0, ANSWERING_RUNS_LOOKED_AT);
    const runs = new Map<string, { id: string; status: string }>();
    for (const [index, [runId, answer]] of candidates.entries()) {
      if (index % 10 === 0) {
        for (const run of await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, input.agentId),
          inArray(heartbeatRuns.id, candidates.slice(index, index + 10).map(([id]) => id)), runOfTaskSql(companyId, issueId)))) runs.set(run.id, run);
      }
      const run = runs.get(runId);
      if (!run || await cutInTurn(run)) continue;
      const [saved] = runId === input.previousContextRunId && previousRun ? [{ envelope: priorEnvelope, profile: previousRun.profile, taskOpening }]
        : (await db.select({ envelope: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionContinuation'`, profile: heartbeatRuns.runnerProfileJson,
          compaction: sql<unknown>`${heartbeatRuns.contextSnapshot}->'contextCompactionRequestId'`, goalControl: sql<unknown>`${heartbeatRuns.contextSnapshot}->'goalControlRequestId'`,
          goalHeartbeat: sql<unknown>`${heartbeatRuns.contextSnapshot}->'resumeSessionGoalHeartbeat'` })
          .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)))).map(run => ({ ...run,
          taskOpening: !submitsNoTaskOpening({ contextCompactionRequestId: run.compaction, goalControlRequestId: run.goalControl, resumeSessionGoalHeartbeat: run.goalHeartbeat }) }));
      if (!saved?.taskOpening) continue;
      const envelope = object(saved.envelope), profile = object(saved.profile);
      if (!Array.isArray(envelope.messages)) return { lastAnswerId: answer.id };
      const inSnapshot = new Map(envelope.messages.map(object).map(message => [message.id, message.updatedAt]));
      // A run of an older server, or of another runtime, keeps no receipt: what its snapshot holds counts as shown.
      const { proven, accounted } = wholeDelivery({ profile, envelope, opening: true, cut: false, ...await submittedOpening(runId) });
      const unproven = messages.slice(0, messages.indexOf(answer)).filter(message => byOthers(message) && !message.deleted
        && (accounted ? proven : inSnapshot).get(message.id) !== message.updatedAt);
      const joined = await deliveredQueuedCommentIds(db, { companyId, issueId, agentId: input.agentId,
        commentIds: unproven.filter(message => !inSnapshot.has(message.id)).map(message => message.id) });
      const notShownIds = unproven.filter(message => !joined.has(message.id)).map(message => message.id);
      return { lastAnswerId: answer.id, ...(notShownIds.length ? { notShownIds } : {}) };
    }
    return {};
  };
  const answered = await lastAnswer();
  // Without an answer the field only tells another agent's messages from this agent's own.
  const answeredBy = answered.lastAnswerId || messages.some(message => message.authorType === "agent" && message.authorId !== input.agentId)
    ? { agentId: input.agentId, ...answered } : undefined;
  const latestRequest = messages.find((row) => row.id === currentRequest?.id);
  const hashObjectiveSource = (value: string) => createHash("sha256").update(value.trim()).digest("hex");
  const objectiveSource = latestRequest
    ? { kind: "comment" as const, id: latestRequest.id, revision: latestRequest.updatedAt }
    : issue.description !== null && issue.description !== undefined
      ? { kind: "description" as const, id: issue.id, revision: hashObjectiveSource(issue.description) }
      : { kind: "title" as const, id: issue.id, revision: hashObjectiveSource(issue.title) };
  const priorRuns = await db
    .select({ id: heartbeatRuns.id, result: historyResult, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, runtimeMode: heartbeatRuns.runtimeMode, retryOfRunId: heartbeatRuns.retryOfRunId,
      createdAt: heartbeatRuns.createdAt, startedAt: heartbeatRuns.startedAt })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, companyId),
        or(eq(heartbeatRuns.agentId, input.agentId),
          sourceRunId ? eq(heartbeatRuns.id, sourceRunId) : undefined),
        sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`,
      ),
    )
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  if (input.onNativeReadState) {
    const generation = { nativeSessionId: input.nativeSessionId ?? null, providerSessionId: input.nativeProviderSessionId ?? null };
    const read = new Set<string>();
    // Carry old saved reads forward only while the same native session is
    // retained. The budgeter's explicit fresh target still drops all reads.
    for (const message of messages) if (legacyReadRevision(message)) read.add(message.id);
    // A stored snapshot alone is not delivery proof: size refusal can precede
    // acceptance. Only a prior accepted turn can make its exact revisions read.
    for (const message of messages) if (acceptedSnapshotRevision(message)) read.add(message.id);
    // Earlier-turn reads only need to resolve revisions not already proven read.
    const unmarkedIds = messages.filter(message => !read.has(message.id)).map(message => message.id);
    if (unmarkedIds.length) {
      const earlierReads = await readByEarlierTurnCommentIds(db, { companyId, issueId, agentId: input.agentId,
        commentIds: unmarkedIds, currentRunId: input.runId, retainedGeneration: generation });
      for (const id of earlierReads) read.add(id);
    }
    for (const message of messages) if (owesNote(message)) read.delete(message.id);
    const lastRun = priorRuns.findLast(run => run.id !== input.runId);
    input.onNativeReadState({ ...generation, lastRunAt: (lastRun?.startedAt ?? lastRun?.createdAt)?.toISOString() ?? null, readCommentIds: [...read] });
  }
  const completedActions = priorRuns.flatMap((run) =>
    Object.entries(object(object(run.result).apiToolReceipts)).flatMap(
      ([receiptId, receipt]) => {
        const value = object(receipt);
        return value.state === "completed" &&
          typeof value.operationId === "string"
          ? [
              {
                runId: run.id,
                receiptId,
                operationId: value.operationId,
                result: continuationApiResult(value.operationId, value.result, companyId),
              },
            ]
          : [];
      },
    ),
  );
  completedActions.push(...await githubRecoveryReceipts(db, companyId, issueId));
  const reconciliations = await db
    .select({
      id: issueRecoveryActions.id,
      evidence: issueRecoveryActions.evidence,
    })
    .from(issueRecoveryActions)
    .where(
      and(
        eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.status, "resolved"),
      ),
    )
    .orderBy(
      asc(sql`coalesce(${issueRecoveryActions.resolvedAt}, ${issueRecoveryActions.createdAt})`),
      asc(issueRecoveryActions.createdAt),
      asc(issueRecoveryActions.id),
    );
  const lastTerminal = priorRuns.findLast((run) =>
    ["succeeded", "failed", "timed_out", "interrupted", "cancelled"].includes(run.status) &&
    !(run.status === "cancelled" && run.errorCode === "execution_reconciliation_required"),
  );
  if (explicitUserSource) {
    const predecessor = priorRuns.find(run => run.id === explicitUserSource &&
      ["failed", "timed_out", "interrupted", "cancelled"].includes(run.status));
    const failedRunId = string(explicitContinuation.failedRunId);
    const retryWakes = failedRunId ? await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.reason, "retry_failed_run"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )) : [];
    // Admission records the board operator's authority separately from the
    // message author. At dispatch, prove that exact queue was adopted by this
    // run; caller-supplied continuation context cannot grant this authority.
    const queueIntentId = z.string().guid().safeParse(explicitContinuation.queuedCommentInterruptId);
    const nativeQueuedContinuation = predecessor?.runtimeMode === "native" && ["cancelled", "failed"].includes(predecessor.status);
    const [recordedQueue] = nativeQueuedContinuation && input.runId && queueIntentId.success ? await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, queueIntentId.data), eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.status, "coalesced"),
      eq(agentWakeupRequests.runId, input.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )) : [];
    const taskRetryId = string(explicitContinuation.taskRetryRequestId);
    const [taskRetryWake] = taskRetryId && z.string().guid().safeParse(taskRetryId).success
      ? await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, taskRetryId),
        eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.reason, "task_retry"),
        eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "coalesced"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      )) : [];
    const taskRetry = readTaskRetryIntent(taskRetryWake?.payload);
    const retryAuthorization = taskRetry && taskRetry.generationId === taskRetryWake?.id
      && taskRetry.actorId === taskRetryWake.requestedByActorId
      ? object(object(taskRetryWake.payload?.taskRetry).continuation) : {};
    const continuationAuthorizations = [...reconciliations.map(row => object(row.evidence.explicitUserContinuation)),
      ...(recordedQueue ? [object(object(recordedQueue.payload?.queuedCommentInterrupt).continuation)] : []),
      retryAuthorization]
      .filter(value => value.previousRunId === explicitUserSource &&
        (!input.runId || value.runId === input.runId) &&
        value.commentId === explicitContinuation.commentId &&
        priorRuns.some(run => run.id === value.runId));
    const interruptQueueIds = [...new Set(continuationAuthorizations.flatMap(value => {
      const parsed = z.string().guid().safeParse(value.queuedCommentInterruptId);
      return parsed.success ? [parsed.data] : [];
    }))];
    const interruptQueues = interruptQueueIds.length
      ? await db.select().from(agentWakeupRequests).where(and(
        inArray(agentWakeupRequests.id, interruptQueueIds),
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, input.agentId),
        eq(agentWakeupRequests.status, "coalesced"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
        sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is not null`,
        input.runId ? eq(agentWakeupRequests.runId, input.runId) : undefined,
      )) : [];
    const authorization = continuationAuthorizations.find(value => object(value.automaticRetry).unreadStart === true
          // Fork: the next try of a start that could not read the saved conversation. That start's own request was proven here for it, and admission
          // took its record over (admitExplicitContinuationRetry). Its message must be the same still.
          ? object(value.automaticRetry).sourceRunId === explicitUserSource && issue.executionRunId === input.runId &&
            priorRuns.some(run => run.id === value.runId && run.retryOfRunId === explicitUserSource) &&
            (!value.commentId || rows.some(comment => comment.id === value.commentId && !comment.deletedAt &&
              value.commentUpdatedAt === comment.updatedAt.toISOString() && value.commentBodyHash === createHash("sha256").update(comment.body).digest("hex")))
          : taskRetryId
          ? value.taskRetryRequestId === taskRetryId && taskRetryWake?.requestedByActorId === value.actorId && (
              // The Retry receipt stays bound to the run it admitted. A bounded
              // automatic retry of that run carries its own admission receipt.
              value.automaticRetry
                ? taskRetry?.generationId === taskRetryWake.id && taskRetry.actorId === value.actorId &&
                  object(value.automaticRetry).sourceRunId === explicitUserSource && issue.executionRunId === input.runId &&
                  priorRuns.some(run => run.id === value.runId && run.retryOfRunId === explicitUserSource)
                : taskRetryWake.runId === value.runId &&
                  object(taskRetryWake.payload?.taskRetry).sourceRunId === value.previousRunId)
          : failedRunId
          ? value.failedRunId === failedRunId && retryWakes.some(wake =>
              wake.runId === value.runId && wake.requestedByActorId === value.actorId &&
              priorRuns.some(run => run.id === wake.runId && run.retryOfRunId === failedRunId))
          : value.interactionId && value.queuedCommentInterruptId
          ? interactions.some(interaction => interaction.id === value.interactionId && interaction.id === triggerInteraction?.id &&
              ["accepted", "answered", "rejected"].includes(interaction.status) &&
              interruptQueues.some(queue => queue.id === value.queuedCommentInterruptId && queue.runId === value.runId &&
                object(queue.payload?.queuedCommentInterrupt).actorId === value.actorId &&
                queuedInteractionId(queue.payload) === interaction.id && queue.payload?.interactionStatus === interaction.status))
          : value.interactionId
          ? (!input.runId || value.runId === input.runId) && priorRuns.some(run => run.id === value.runId) &&
            interactions.some(interaction => interaction.id === value.interactionId &&
              ["accepted", "answered", "rejected"].includes(interaction.status) &&
              interaction.resolvedByUserId === value.actorId && !interaction.resolvedByAgentId)
          // Fork: the comment by which another agent broke the last turn off. Admission proved that and recorded its author.
          : value.actorType === "agent"
          ? rows.some(comment => comment.id === value.commentId && comment.authorType === "agent" && comment.authorAgentId === value.actorId && !comment.deletedAt &&
              value.commentUpdatedAt === comment.updatedAt.toISOString() && value.commentBodyHash === createHash("sha256").update(comment.body).digest("hex"))
          : rows.some(comment => comment.id === value.commentId &&
              comment.authorType === "user" &&
              (!("commentUpdatedAt" in value || "commentBodyHash" in value || value.automaticRetry) || (
                value.commentUpdatedAt === comment.updatedAt.toISOString() &&
                value.commentBodyHash === createHash("sha256").update(comment.body).digest("hex")
              )) &&
              (!value.automaticRetry || (
                object(value.automaticRetry).sourceRunId === explicitUserSource &&
                comment.body.trim().length > 0 && issue.executionRunId === input.runId &&
                priorRuns.some(run => run.id === value.runId && run.retryOfRunId === explicitUserSource)
              )) &&
              (value.queuedCommentInterruptId
                ? interruptQueues.some(queue => queue.id === value.queuedCommentInterruptId &&
                    queue.runId === value.runId &&
                    object(object(queue.payload).queuedCommentInterrupt).actorId === value.actorId &&
                    queuedCommentIdsFromWakePayload(queue.payload).includes(comment.id))
                : comment.authorUserId === value.actorId) &&
              !comment.createdByRunId && !comment.deletedAt));
    if (!predecessor || !authorization || explicitUserSource !== sourceRunId)
      throw new Error("continuation_user_authorization_missing");
  }
  const interruptedRunId = explicitUserSource ?? (staleInterruptedSource ? undefined : interruptedSource) ?? (lastTerminal && lastTerminal.status !== "succeeded" &&
    (hasConversationContinuationPolicy(lastTerminal.result) ||
      lastTerminal.status === "interrupted" || lastTerminal.errorCode === "process_lost")
    ? lastTerminal.id : undefined);
  const triggerReason = string(input.context.wakeReason) ?? "task_execution";
  const retriedCandidate = await requeuedWakeReason(db, { companyId, issueId, runId: input.runId, context: input.context });
  const retriedReason = retriedCandidate && retriedCandidate !== triggerReason && !retryWakeReasons.has(retriedCandidate)
    ? retriedCandidate : null;
  const priorityRecoveryRunIds = new Set(
    [sourceRunId, interruptedRunId, explicitUserSource].filter((id): id is string => Boolean(id)),
  );
  // A card can be answered already but still have its own turn waiting behind this start. Leave it out
  // of both accounts of the history, not out of the checks on the trigger and its authority above.
  let visibleInteractions = told;
  if (input.context.leavesWaitingMessages === true && interactions.length) {
    const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`));
    const waitingCards = new Set(waiting.map(wake => queuedInteractionId(wake.payload)));
    visibleInteractions = told.filter(row => row === triggerInteraction || !waitingCards.has(row.id));
  }
  return {
    ...(interruptedRunId ? { interruptedRunId } : {}),
    ...(resumeDelta ? { resumeDelta } : {}),
    ...(answeredBy ? { answeredBy } : {}),
    recoveryOutcomes: selectBoundedRecoveryOutcomes(reconciliations, priorityRecoveryRunIds),
    version: 1,
    companyId,
    issueId,
    trigger: {
      reason: triggerReason,
      interactionId: triggerInteraction?.id ?? null,
      sourceRunId,
      ...(retriedReason ? { retriedReason } : {}),
    },
    originCommentIds: originCommentIds.filter(id => !handedOn.has(id)),
    objective: noRequestLeft ? NO_REQUEST_LEFT : latestRequest?.body ?? issue.description ?? issue.title,
    objectiveSource,
    messages,
    // On a person's own computer only that person decides. Somebody else's answer, such as one from before the computer
    // was connected, is not handed over as a decision.
    humanResponses: visibleInteractions.flatMap(row => {
      const response = answeredByOther(row) ? null : projectHumanInteractionResponse(row);
      return response ? [response] : [];
    }),
    interactionOutcomes: [...visibleInteractions
      .filter((row) => row.status !== "pending")
      .map((row) => ({
        id: row.id,
        kind: row.kind,
        status: row.status,
        result: row.withheld ? { summaryMarkdown: "Answered; arrives with the person’s next message." }
          : answeredByOther(row) ? { summaryMarkdown: "Answered by somebody else. Ask again if you need a decision." } : row.result,
      })), ...await childReviewOutcomes(db, companyId, issueId, { type: "agent", agentId: input.agentId, companyId, onBehalfOfUserId: issue.responsibleUserId })],
    // Low-trust evidence only: renderPaperclipWakePrompt removes completedWork
    // from requestContext and encodes it in the fenced, non-authoritative
    // continuation-evidence section. It cannot supply objective or authority.
    completedWork: input.summary ??
      string(object(object(sourceRun?.result).nativeResult).summary)?.slice(0, 32_000) ??
      string(object(sourceRun?.result).summary)?.slice(0, 32_000) ?? null,
    completedActions,
    unresolvedInteractionIds: interactions
      .filter((row) => row.status === "pending")
      .map((row) => row.id),
    coverage: {
      kind: "full_task_history",
      throughCommentId: messages.at(-1)?.id ?? null,
      summaryThroughCommentId: null,
    },
  };
}
