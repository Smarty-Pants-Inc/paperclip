import { isUuidLike } from "@paperclipai/shared";
import {
  DEFERRED_WAKE_CONTEXT_KEY,
  isParkedBlockedChatPeerCommentPayload,
  queuedCommentIdsFromRunContext,
  queuedCommentIdsFromWakePayload,
  withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload,
} from "../../../lib/queued-comment-context.js";
import { hasInteractionContinuationWakeContext, isInteractionResolutionWakePayload } from "../domain/context.js";
import { parseObject, readNonEmptyString } from "../domain/values.js";
import type { DurableWakeAdmissionReceipt, WakeReceiptSeed } from "./ports.js";
import { parkedBlockedChatPeerAdoptable } from "../domain/parked-chat-peer.js";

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
  runnerProfileJson?: Record<string, unknown>;
  scheduledRetryAttempt?: number;
  scheduledRetryReason?: "transient_failure";
};

type SaveWakeReceipt =
  | { kind: "insert"; seed: WakeReceiptSeed & Partial<DurableWakeAdmissionReceipt> }
  | { kind: "promote"; wakeId: string; agentId: string; payload: WakeReceiptSeed["payload"] };

type DeferredCommentCandidate = {
  id: string;
  reason: string | null;
  idempotencyKey: string | null;
  payload: unknown;
};

export type FreshIssueRunStore<Run> = {
  refuseAutomaticSuccessor(issueId: string, runId: string, reconciliationActionId?: string | null): Promise<boolean>;
  saveReceipt(input: SaveWakeReceipt): Promise<{ id: string } | undefined>;
  readCommentCandidates(input: {
    issueId: string;
    agentId: string;
    handoffRunId: string | null;
    receiptScope: { kind: "all" } | { kind: "exact"; wakeId: string } | null;
    checkExecutionBlocker: boolean;
    includeParkedBlockedChatPeerComments?: boolean;
    conversationResetCommentId?: string | null;
  }): Promise<{ handoffAgentId: string | null; candidates: DeferredCommentCandidate[] }>;
  readUndeliveredLegacyCommentIds(issueId: string, agentId: string, commentIds: string[]): Promise<string[]>;
  notifyRunMilestones(issueId: string): Promise<void>;
  insertQueuedRun(seed: QueuedRunSeed): Promise<Run>;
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
  issue: { id: string; assigneeAgentId: string | null; isConversation: boolean; allowParkedBlockedChatPeerComments?: boolean;
    conversationSessionGeneration?: number };
  durableReceipt?: DurableWakeAdmissionReceipt;
  durableChatReceiptId?: string;
  /** Keep the person's original request as the run's only primary receipt. */
  savedPersonId?: string;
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
  reconciledActionId?: string | null;
  /** Only the exact failed-run or failed-chat Retry validated by admission. */
  authorizedRetryRunId?: string | null;
  reconciledRestoreRetryCount: number | null;
  initialRunnerProfileJson?: Record<string, unknown>;
  resolveResponsibleUserId(): Promise<string>;
  recordContinuationDelivery(runId: string): Promise<void>;
};

function isOrdinaryBoardComment(wake: DeferredCommentCandidate): boolean {
  const payload = parseObject(wake.payload);
  const context = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  // Durable chat and interaction wakes carry their own actor, source, and session.
  return !wake.idempotencyKey?.startsWith("chat-inbound:") &&
    !isInteractionResolutionWakePayload(payload) &&
    !hasInteractionContinuationWakeContext(context) &&
    ["issue_commented", "issue_reopened_via_comment"].includes(String(context.wakeReason ?? wake.reason)) &&
    !isParkedBlockedChatPeerCommentPayload(payload) &&
    payload.preDispatchInputOnly !== true &&
    queuedCommentIdsFromWakePayload(payload).length > 0;
}

/** Admit one new run and its saved inputs under the issue admission lock. */
export function createFreshIssueRunAdmission<Run extends { id: string }>(store: FreshIssueRunStore<Run>) {
  return async function admitFreshIssueRun(input: FreshIssueRunInput): Promise<Run | undefined> {
    const { receipt, durableReceipt, durableChatReceiptId, executionWaitRequestId, issue, contextSnapshot } = input;
    const { agentId, source, triggerDetail, reason, payload } = receipt;
    // The assigned-work sweep names its source without inserting a retry
    // link. Check it under the admission lock before saving or adopting
    // receipts. A person's input can name a previous run independently.
    const retryOfRunId = input.reconciledSourceRunId || input.retryOfRunId;
    const automaticSource = source === "automation" && triggerDetail === "system" && receipt.requestedByActorType === "system"
      ? readNonEmptyString(contextSnapshot.replacesStalledRunId) ?? readNonEmptyString(contextSnapshot.previousRunId) : null;
    const predecessor = retryOfRunId ?? (isUuidLike(automaticSource) ? automaticSource : null);
    const explicitRetry = !input.reconciledSourceRunId && input.authorizedRetryRunId === predecessor;
    if (predecessor && !explicitRetry &&
        await store.refuseAutomaticSuccessor(issue.id, predecessor, input.reconciledActionId)) return undefined;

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
    const readCandidates = () => store.readCommentCandidates({
      issueId: issue.id,
      agentId,
      handoffRunId,
      receiptScope: !input.retryOnlySource && (canCoalesceComments || (executionWaitRequestId && input.boardRetryReceiptId))
        ? { kind: "all" }
        : exactWakeId ? { kind: "exact", wakeId: exactWakeId } : null,
      checkExecutionBlocker: !input.ownsReconstructionContinuation,
      includeParkedBlockedChatPeerComments: issue.allowParkedBlockedChatPeerComments === true,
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
    const savedId = input.savedPersonId;
    if (savedId && (savedId !== requiredReceiptId || savedId !== executionWaitRequestId)) return undefined;
    if (requiredReceiptId && !candidates.some(wake => wake.id === requiredReceiptId)) return undefined;
    const adoptableParkedPeer = (wake: DeferredCommentCandidate) => parkedBlockedChatPeerAdoptable({
      payload: wake.payload,
      isConversation: issue.isConversation,
      allowParkedBlockedChatPeerComments: issue.allowParkedBlockedChatPeerComments === true,
      conversationSessionGeneration: issue.conversationSessionGeneration ?? 0,
    });
    const adopted = candidates.filter((wake) => {
      const parkedChatPeer = adoptableParkedPeer(wake);
      const required = wake.id === executionWaitRequestId ||
        wake.id === input.queuedCommentInterruptId || wake.id === input.queuedCommentRequestId ||
        wake.id === input.boardRetryReceiptId;
      return wake.id !== savedId && (required || parkedChatPeer ||
        (!input.retryOnlySource && isOrdinaryBoardComment(wake)));
    });

    const primary = promotedPrimary ?? await store.saveReceipt(savedId
      ? { kind: "promote", wakeId: savedId, agentId, payload }
      : { kind: "insert", seed: durableReceipt ? { ...receipt, id: durableReceipt.id, requestedAt: durableReceipt.requestedAt } : receipt });
    if (!primary) return undefined;
    let adoptedCommentIds = adopted.flatMap((wake) => queuedCommentIdsFromWakePayload(wake.payload));
    // Stop handback saves one receipt per author. When Resume joins them, A, B, A must
    // not become A, A, B: the last instruction selects the active user. Leave other
    // receipts in their dispatch slots, including a person's reordered chat queue.
    if (!issue.isConversation && adopted.length > 1 && store.orderCommentIds) {
      const handbacks = adopted.filter(wake => wake.idempotencyKey?.startsWith("continuous-unanswered:") &&
        parseObject(parseObject(wake.payload).executionWait).savedAtPauseStop === true);
      if (handbacks.length > 1) {
        const ids = new Set(handbacks.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
        const ordered = await store.orderCommentIds(issue.id, [...ids]);
        let index = 0;
        adoptedCommentIds = [...new Set(adoptedCommentIds)].map(id => ids.has(id) ? ordered[index++]! : id);
      }
    }
    const parkedCommentIds = new Set(adopted
      .filter(adoptableParkedPeer)
      .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
    let commentIds = [...new Set([...adoptedCommentIds, ...queuedCommentIdsFromRunContext(contextSnapshot)])];
    if (input.queuedCommentRequestId || input.boardRetryReceiptId || handoffAgentId) {
      const undelivered = new Set(await store.readUndeliveredLegacyCommentIds(issue.id, agentId, commentIds));
      commentIds = commentIds.filter(id => parkedCommentIds.has(id) || undelivered.has(id));
    }
    // Bind only the receipts whose input this run actually carries.
    const carriedCommentIds = new Set(commentIds);
    const adoptedCarried = adopted.filter(wake => {
      const ids = queuedCommentIdsFromWakePayload(wake.payload);
      return ids.length === 0 || ids.every(id => carriedCommentIds.has(id));
    });
    const adoptedWakeIds = adoptedCarried.map((wake) => wake.id);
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
    const [responsibleUserId, sessionIdBefore] = await Promise.all([
      input.resolveResponsibleUserId(),
      input.explicitContinuationRunId ? Promise.resolve(null) : input.resolveSessionIdBefore(),
    ]);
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
      retryOfRunId,
      contextSnapshot: adoptedCarried.length ? withQueuedCommentIdsInRunContext(contextSnapshot, commentIds, adoptedWakeIds) : contextSnapshot,
      sessionIdBefore,
      continuationAttempt: input.continuationAttempt,
      ...(input.initialRunnerProfileJson ? { runnerProfileJson: input.initialRunnerProfileJson } : {}),
      ...(input.reconciledRestoreRetryCount !== null ? {
        scheduledRetryAttempt: input.reconciledRestoreRetryCount,
        scheduledRetryReason: "transient_failure",
      } : {}),
    });
    await input.recordContinuationDelivery(run.id);
    await store.bindReceipts({
      wakeId: primary.id,
      runId: run.id,
      failedChatRetryReceiptId: input.failedChatRetryReceiptId,
      adopted: adoptedCarried.length ? {
        wakeIds: adoptedWakeIds,
        payload: withQueuedCommentIdsInWakePayload(payload, commentIds),
      } : undefined,
    });
    await store.bindCarriedReceipt?.(primary.id, run.id);
    return run;
  };
}
