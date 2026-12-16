import { isUuidLike } from "@paperclipai/shared";
import {
  DEFERRED_WAKE_CONTEXT_KEY,
  queuedCommentIdsFromRunContext,
  queuedCommentIdsFromWakePayload,
  withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload,
} from "../../../lib/queued-comment-context.js";
import { isPersonStopHeldAnswer, usersWithStopHeldAnswers } from "../../../lib/person-stop-answer-hold.js";
import { hasInteractionContinuationWakeContext, isInteractionResolutionWakePayload } from "../domain/context.js";
import { parseObject, readNonEmptyString } from "../domain/values.js";
import type { DurableWakeAdmissionReceipt, WakeReceiptSeed } from "./ports.js";

type QueuedRunSeed = {
  id?: string;
  agentId: string;
  scopeKind: "issue" | "company";
  issueId: string | null;
  invocationSource: string;
  triggerDetail: string | null;
  responsibleUserId: string;
  wakeupRequestId: string;
  retryOfRunId: string | null;
  contextSnapshot: Record<string, unknown>;
  sessionIdBefore: string | null;
  continuationAttempt: number;
  scheduledRetryAttempt?: number;
  scheduledRetryReason?: "transient_failure";
};

type SaveWakeReceipt =
  | { kind: "insert"; seed: WakeReceiptSeed & Partial<DurableWakeAdmissionReceipt> }
  | { kind: "promote"; wakeId: string; agentId: string; payload: WakeReceiptSeed["payload"] };

type DeferredCommentCandidate = {
  id: string;
  requestedByActorId: string | null;
  reason: string | null;
  idempotencyKey: string | null;
  payload: Record<string, unknown> | null;
};

export type AnswerContinuation = { userId: string; commentId?: string; retryId?: string };

export type FreshIssueRunStore<Run> = {
  saveReceipt(input: SaveWakeReceipt): Promise<{ id: string } | undefined>;
  readCommentCandidates(input: {
    issueId: string;
    agentId: string;
    handoffRunId: string | null;
    receiptScope: { kind: "all" } | { kind: "exact"; wakeId: string } | null;
    checkExecutionBlocker: boolean;
    conversationResetCommentId?: string | null;
  }): Promise<{ handoffAgentId: string | null; candidates: DeferredCommentCandidate[] }>;
  readUndeliveredLegacyCommentIds(issueId: string, agentId: string, commentIds: string[]): Promise<string[]>;
  notifyRunMilestones(issueId: string): Promise<void>;
  insertQueuedRun(seed: QueuedRunSeed, continuation?: AnswerContinuation): Promise<Run>;
  bindReceipts(input: {
    wakeId: string;
    runId: string;
    failedChatRetryReceiptId?: string;
    adopted?: { wakeIds: string[]; payload: Record<string, unknown> };
  }): Promise<void>;
  bindCarriedReceipt?(wakeId: string, runId: string): Promise<void>;
  orderCommentIds?(issueId: string, commentIds: string[]): Promise<string[]>;
};

type FreshIssueRunInput = {
  receipt: WakeReceiptSeed;
  issue: { id: string; assigneeAgentId: string | null; isConversation: boolean };
  durableReceipt?: DurableWakeAdmissionReceipt;
  durableChatReceiptId?: string;
  allowRunCoalescing?: boolean;
  executionWaitRequestId?: string;
  queuedCommentInterruptId?: string;
  queuedCommentRequestId?: string;
  boardRetryReceiptId?: string;
  /** Server-validated source questions still owed by this person's Retry, not undelivered legacy input. */
  retryQuestionCommentIds?: string[];
  /** The new comment that won admission over an interrupted, ordered batch. */
  interruptedFollowupCommentId?: string;
  failedChatRetryReceiptId?: string;
  ownsReconstructionContinuation: boolean;
  conversationResetCommentId?: string | null;
  contextSnapshot: Record<string, unknown>;
  resolveSessionIdBefore(): Promise<string | null>;
  continuationAttempt: number;
  /** A model correction repeats the saved turn, not newly queued input. */
  retryOnlySource?: boolean;
  explicitContinuationRunId: string | null;
  retryOfRunId: string | null;
  reconciledSourceRunId: string | null;
  reconciledRestoreRetryCount: number | null;
  resolveResponsibleUserId(): Promise<string>;
  recordContinuationDelivery(runId: string): Promise<void>;
};

/** Use the initiating receipt, not the responsible user or a merged run context.
 * The store checks the author's saved message before adopting their answers. */
export function answerContinuation(
  receipt: Pick<WakeReceiptSeed, "requestedByActorType" | "requestedByActorId" | "payload" | "reason">,
  context: Record<string, unknown>, retryId?: string,
): AnswerContinuation | undefined {
  const { requestedByActorId: userId, payload } = receipt;
  if (receipt.requestedByActorType !== "user" || !userId || isInteractionResolutionWakePayload(payload)) return;
  if (retryId) return { userId, retryId };
  if (payload?.manualUserWake === true && !payload.mutation && receipt.reason !== "context_compaction") return { userId };
  const commentId = readNonEmptyString(context.wakeCommentId);
  if (commentId && isUuidLike(commentId)) return { userId, commentId };
}

function isOrdinaryBoardComment(wake: DeferredCommentCandidate): boolean {
  const payload = parseObject(wake.payload);
  const context = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  // Durable chat and interaction wakes carry their own actor, source, and session.
  return !wake.idempotencyKey?.startsWith("chat-inbound:") &&
    !isInteractionResolutionWakePayload(payload) &&
    !hasInteractionContinuationWakeContext(context) &&
    ["issue_commented", "issue_reopened_via_comment"].includes(String(context.wakeReason ?? wake.reason)) &&
    payload.preDispatchInputOnly !== true &&
    queuedCommentIdsFromWakePayload(payload).length > 0;
}

/** Admit one new run and its saved inputs under the issue admission lock. */
export function createFreshIssueRunAdmission<Run extends { id: string }>(store: FreshIssueRunStore<Run>) {
  return async function admitFreshIssueRun(input: FreshIssueRunInput): Promise<Run | undefined> {
    const { receipt, durableReceipt, durableChatReceiptId, executionWaitRequestId, issue, contextSnapshot } = input;
    const { agentId, source, triggerDetail, reason, payload } = receipt;

    // Only a verified reassignment can bring a previous executor's saved comments.
    const interruptedRunId = readNonEmptyString(contextSnapshot.interruptedRunId);
    const handoffRunId = source === "assignment" && reason === "issue_assigned" &&
      issue.assigneeAgentId === agentId && interruptedRunId && isUuidLike(interruptedRunId)
      ? interruptedRunId : null;

    // Chat keeps separate batches, but an exact resumed receipt must be consumed with its successor.
    const canCoalesceComments = !durableChatReceiptId && !issue.isConversation && input.allowRunCoalescing !== false;
    const isPromotedDurableChat = Boolean(durableChatReceiptId && durableChatReceiptId === executionWaitRequestId);
    const rawRequiredReceiptId = input.queuedCommentInterruptId ?? input.queuedCommentRequestId ?? input.boardRetryReceiptId ?? null;
    if (isPromotedDurableChat && rawRequiredReceiptId && rawRequiredReceiptId !== durableChatReceiptId) {
      throw new Error("wake-queue: promoted durable chat wake cannot require a separate resumed receipt");
    }
    const requiredReceiptId = isPromotedDurableChat ? null : rawRequiredReceiptId;
    const exactWakeId = executionWaitRequestId ?? requiredReceiptId;
    // A model correction repeats the saved turn, so it reads no newly queued input.
    const commentScope = !input.retryOnlySource && (canCoalesceComments || (executionWaitRequestId && input.boardRetryReceiptId))
      ? { kind: "all" as const }
      : exactWakeId ? { kind: "exact" as const, wakeId: exactWakeId } : null;
    const readCandidates = () => store.readCommentCandidates({
      issueId: issue.id,
      agentId,
      handoffRunId,
      receiptScope: commentScope,
      checkExecutionBlocker: !input.ownsReconstructionContinuation,
      ...(input.conversationResetCommentId ? { conversationResetCommentId: input.conversationResetCommentId } : {}),
    });

    // A deferred durable chat wake keeps its original identity and source, so it
    // must be promoted off `deferred_issue_execution` before reading secondary
    // candidates. Every other fresh run reads candidates first so a missing or
    // blocked required receipt aborts before writing a wake or doomed run.
    const promotedPrimary = isPromotedDurableChat
      ? await store.saveReceipt({ kind: "promote", wakeId: durableChatReceiptId!, agentId, payload })
      : undefined;
    if (isPromotedDurableChat && !promotedPrimary) return undefined;

    const { handoffAgentId, candidates } = await readCandidates();
    const continuation = answerContinuation(receipt, contextSnapshot, input.boardRetryReceiptId ?? input.failedChatRetryReceiptId);
    const awaitingAdoption = usersWithStopHeldAnswers(candidates);
    const adopted = candidates.filter(wake => {
      if (isPersonStopHeldAnswer(wake.payload)) return false;
      if (wake.id === executionWaitRequestId || wake.id === input.queuedCommentInterruptId ||
          wake.id === input.queuedCommentRequestId || wake.id === input.boardRetryReceiptId) return true;
      if (wake.requestedByActorId && awaitingAdoption.has(wake.requestedByActorId) &&
          (wake.requestedByActorId !== continuation?.userId || continuation.retryId)) return false;
      return !input.retryOnlySource && commentScope !== null && isOrdinaryBoardComment(wake);
    });
    const adoptedWakeIds = adopted.map(wake => wake.id);
    if (requiredReceiptId && !adoptedWakeIds.includes(requiredReceiptId)) return undefined;

    const primary = promotedPrimary ?? await store.saveReceipt({
      kind: "insert",
      seed: durableReceipt ? { ...receipt, id: durableReceipt.id, requestedAt: durableReceipt.requestedAt } : receipt,
    });
    if (!primary) return undefined;
    const adoptedCommentIds = adopted.flatMap((wake) => queuedCommentIdsFromWakePayload(wake.payload));
    let commentIds = [...new Set([...adoptedCommentIds, ...queuedCommentIdsFromRunContext(contextSnapshot)])];
    if (input.queuedCommentRequestId || input.boardRetryReceiptId || handoffAgentId) {
      commentIds = await store.readUndeliveredLegacyCommentIds(issue.id, agentId, commentIds);
    }
    // Delivery to a failed attempt is not an answer. Preserve the Retry's
    // independently validated owed-question attribution after legacy filtering.
    const carried = input.retryQuestionCommentIds ?? [];
    if (carried.length) {
      const current = input.interruptedFollowupCommentId;
      if (current) {
        // Resume can enter through the oldest saved receipt. Its trigger is
        // already in dispatch order; only a new arrival goes to the end.
        const merged = new Set([...carried, ...commentIds]);
        if (!adoptedCommentIds.includes(current) && merged.delete(current)) merged.add(current);
        commentIds = [...merged];
      } else {
        commentIds = await store.orderCommentIds?.(issue.id, [...carried, ...commentIds]) ?? [...new Set([...carried, ...commentIds])];
      }
      Object.assign(contextSnapshot, adopted.length ? {} : withQueuedCommentIdsInRunContext(contextSnapshot, commentIds), { carriedQuestionCommentIds: carried });
    }

    await store.notifyRunMilestones(issue.id);
    const responsibleUserId = await input.resolveResponsibleUserId();
    const scopedIssueId = readNonEmptyString(contextSnapshot.issueId);
    const run = await store.insertQueuedRun({
      ...(input.explicitContinuationRunId ? { id: input.explicitContinuationRunId } : {}),
      agentId,
      scopeKind: scopedIssueId ? "issue" : "company",
      issueId: scopedIssueId,
      invocationSource: source,
      triggerDetail,
      responsibleUserId,
      wakeupRequestId: primary.id,
      retryOfRunId: input.reconciledSourceRunId || input.retryOfRunId,
      contextSnapshot: adoptedWakeIds.length ? withQueuedCommentIdsInRunContext(contextSnapshot, commentIds, adoptedWakeIds) : contextSnapshot,
      sessionIdBefore: input.explicitContinuationRunId ? null : await input.resolveSessionIdBefore(),
      continuationAttempt: input.continuationAttempt,
      ...(input.reconciledRestoreRetryCount !== null ? {
        scheduledRetryAttempt: input.reconciledRestoreRetryCount,
        scheduledRetryReason: "transient_failure",
      } : {}),
    }, continuation);
    await input.recordContinuationDelivery(run.id);
    await store.bindReceipts({
      wakeId: primary.id,
      runId: run.id,
      failedChatRetryReceiptId: input.failedChatRetryReceiptId,
      adopted: adoptedWakeIds.length ? {
        wakeIds: adoptedWakeIds,
        payload: withQueuedCommentIdsInWakePayload(payload, commentIds),
      } : undefined,
    });
    await store.bindCarriedReceipt?.(primary.id, run.id);
    return run;
  };
}
