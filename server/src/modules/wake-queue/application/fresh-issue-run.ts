import { isUuidLike } from "@paperclipai/shared";
import {
  CRASH_START_WAIT,
  DEFERRED_WAKE_CONTEXT_KEY,
  givenToRun,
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
  runnerProfileJson?: Record<string, unknown>;
  scheduledRetryAttempt?: number;
  scheduledRetryReason?: "transient_failure";
  /** The server-owned held-input marker; see heldInputAuthorId. */
  resultJson?: { quotaInputHeld: true };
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
  requestedByActorType?: string | null;
};

export type AnswerContinuation = { userId: string; commentId?: string; retryId?: string };

export type FreshIssueRunStore<Run> = {
  refuseAutomaticSuccessor(issueId: string, runId: string, reconciliationActionId?: string | null): Promise<boolean>;
  saveReceipt(input: SaveWakeReceipt): Promise<{ id: string } | undefined>;
  readCommentCandidates(input: {
    issueId: string;
    agentId: string;
    handoffRunId: string | null;
    receiptScope: { kind: "all" } | { kind: "exact"; wakeId: string } | null;
    checkExecutionBlocker: boolean;
    conversationResetCommentId?: string | null;
    /** Fork: leave out the messages from before the task was set aside. */
    leaveHeldMessages?: boolean;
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
  /** Keep the person's original request as the run's only primary receipt. */
  savedPersonId?: string;
  allowRunCoalescing?: boolean;
  executionWaitRequestId?: string;
  queuedCommentInterruptId?: string;
  queuedCommentRequestId?: string;
  boardRetryReceiptId?: string;
  /** Server-validated source questions still owed by this person's Retry, not undelivered legacy input. */
  retryQuestionCommentIds?: string[];
  /** The run carries this person's input from a run stopped before provider work. It takes no other person's saved
   * comment (that comment keeps its own turn) and is marked as holding input, so later admission keeps it to one person. */
  heldInputAuthorId?: string;
  /** The agent keeps each run's input to one person (a Google Antigravity agent with the quota fallback set). The run
   * adopts only saved comments by its own person: the held-input author, else the requesting person, else the author of
   * the first saved comment. Another person's saved comment stays saved for its own turn. */
  oneAuthorInput?: boolean;
  /** Fork: the server's own start after a crash. It leaves the persons' messages that wait where they are: they are saved until
   * a turn takes them, so none is lost when this start falls too. */
  leavesWaitingMessages?: boolean;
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
  /** Fork: the task is set aside, and no person asked for this run. */
  leaveHeldMessages?: boolean;
  /** Admission already changed the task for this run: without a run, nothing of it stays. */
  rollBackWithoutRun?: boolean;
  retryOfRunId: string | null;
  reconciledSourceRunId: string | null;
  reconciledActionId?: string | null;
  // Fork: only admission under the issue lock supplies this decision.
  recordedDecision?: { status: string; statusVersion: number; lastStatusDecisionId: string | null };
  /** Only the exact failed-run or failed-chat Retry validated by admission. */
  authorizedRetryRunId?: string | null;
  reconciledRestoreRetryCount: number | null;
  initialRunnerProfileJson?: Record<string, unknown>;
  resolveResponsibleUserId(): Promise<string>;
  authorizeAdoption?(adopted: readonly DeferredCommentCandidate[]): Promise<boolean>;
  /** Fork: this run takes the saved reports of children that are done with it, because nothing else delivers them. Asked only when one is saved. */
  takesChildReports?(): Promise<boolean>;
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

/** Fork: the context of a saved wake that carries the report of a child that is done, alone or together with a message. */
function childReportOf(wake: DeferredCommentCandidate): Record<string, unknown> | null {
  const context = parseObject(parseObject(wake.payload)[DEFERRED_WAKE_CONTEXT_KEY]);
  return !wake.idempotencyKey?.startsWith("chat-inbound:") && readNonEmptyString(context.nativeChildCompletionDecisionId) ? context : null;
}

/** Fork: the run's context with these reports, each child once, as its last report has it. */
function withChildReports(context: Record<string, unknown>, reports: readonly Record<string, unknown>[]): Record<string, unknown> {
  if (!reports.length) return context;
  const all = [context, ...reports], list = (value: unknown): unknown[] => Array.isArray(value) ? value : [];
  const last = reports[reports.length - 1]!;
  return { ...context, completedChildIssueId: last.completedChildIssueId, nativeChildCompletionDecisionId: last.nativeChildCompletionDecisionId,
    childIssueIds: [...new Set(all.flatMap(one => list(one.childIssueIds)))],
    childIssueSummaries: [...new Map(all.flatMap(one => list(one.childIssueSummaries)).map(summary => [parseObject(summary).id ?? summary, summary])).values()],
    childIssueSummaryTruncated: all.some(one => one.childIssueSummaryTruncated === true) };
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
      ...(input.leaveHeldMessages ? { leaveHeldMessages: true } : {}),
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
    const savedId = input.savedPersonId;
    if (savedId && (savedId !== requiredReceiptId || savedId !== executionWaitRequestId)) return undefined;
    if (requiredReceiptId && !candidates.some(wake => wake.id === requiredReceiptId && !isPersonStopHeldAnswer(wake.payload))) return undefined;
    // One person's input per run: the held-input author, else the person whose saved message this run was asked to send
    // (the required receipt), else the requesting person, else the author of the first saved comment.
    const userOf = (wake: DeferredCommentCandidate | undefined) =>
      wake?.requestedByActorType === "user" ? readNonEmptyString(wake.requestedByActorId) : null;
    // Fork: also while somebody waits for the start the server owes after a crash, or came back from it (services/native-runtime/crash-start-*.fork.ts).
    const afterCrash = !input.leavesWaitingMessages && candidates.some(wake => wake.requestedByActorType === "user" &&
      (parseObject(parseObject(wake.payload).executionWait).reason === CRASH_START_WAIT || parseObject(wake.payload).crashStartReturned != null));
    const onlyAuthorId = input.heldInputAuthorId ?? (input.oneAuthorInput || afterCrash
      ? userOf(candidates.find(wake => wake.id === requiredReceiptId))
        ?? (receipt.requestedByActorType === "user" ? readNonEmptyString(receipt.requestedByActorId) : null)
        ?? userOf(candidates.find(wake => wake.id !== savedId && isOrdinaryBoardComment(wake) && wake.requestedByActorType === "user"))
      : null);
    // A Stop-held answer is never adopted as a comment: its custody is separate. A message whose author has one waits for that
    // author's own Send or Continue, which brings the answer too.
    const bringsNoHeldAnswer = (wake: DeferredCommentCandidate) => !wake.requestedByActorId || !awaitingAdoption.has(wake.requestedByActorId) ||
      (wake.requestedByActorId === continuation?.userId && !continuation.retryId);
    const adopted = candidates.filter((wake) => wake.id !== savedId && !isPersonStopHeldAnswer(wake.payload) && (wake.id === executionWaitRequestId ||
      wake.id === input.queuedCommentInterruptId || wake.id === input.queuedCommentRequestId ||
      wake.id === input.boardRetryReceiptId || (!input.retryOnlySource && isOrdinaryBoardComment(wake) && bringsNoHeldAnswer(wake) &&
        !(input.leavesWaitingMessages && wake.requestedByActorType === "user") &&
        (!onlyAuthorId || afterCrash && wake.requestedByActorType !== "user" || (wake.requestedByActorType === "user" && wake.requestedByActorId === onlyAuthorId)))))
      // Every adopted person's wake, a by-id one included, is that one person's; another person's stays saved for its
      // own turn. System and agent wakes are unchanged.
      .filter(wake => !onlyAuthorId || wake.requestedByActorType !== "user" || wake.requestedByActorId === onlyAuthorId);
    // Validate precisely the receipts that will be consumed, under the same
    // issue lock and before saving the new run's primary receipt.
    if (adopted.length && input.authorizeAdoption && !await input.authorizeAdoption(adopted)) return undefined;
    const adoptedWakeIds = adopted.map((wake) => wake.id);
    // Fork: a report that waited alone. One that waited together with an adopted message goes with it.
    const waitingReports = canCoalesceComments && !input.retryOnlySource ? candidates.filter(wake => !adopted.includes(wake) && wake.id !== savedId && childReportOf(wake)
      && parseObject(parseObject(wake.payload)[DEFERRED_WAKE_CONTEXT_KEY]).wakeReason === "issue_children_completed") : [];
    const takenReports = waitingReports.length && await input.takesChildReports?.() ? waitingReports : [];
    const childReports = candidates.filter(wake => adopted.includes(wake) || takenReports.includes(wake)).map(childReportOf).filter(report => report !== null);
    // What waits for its own turn is no history of this one yet (execution-continuation.ts).
    if (afterCrash) Object.assign(contextSnapshot, { leavesWaitingMessages: true });
    // Fork: a message can come back from a run that was refused before it started, with what that run had been given
    // (person-set-aside.fork.ts). The run that takes it along goes on the same way.
    const given = contextSnapshot.explicitUserContinuation ? undefined : adopted
      .map(wake => parseObject(wake.payload)).map(payload => ({ held: payload.heldByPerson === true, context: parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]) }))
      .find(({ held, context }) => context.explicitUserContinuation || held && context.previousRunId)?.context;
    if (given) Object.assign(contextSnapshot, givenToRun(given));

    const needsLegacyCommentFilter = Boolean(input.queuedCommentRequestId || input.boardRetryReceiptId || handoffAgentId);
    const canOverlapMilestoneNotify = !promotedPrimary && !savedId && !durableReceipt && !needsLegacyCommentFilter;
    const [primaryRes, milestoneRes, responsibleUserRes, sessionBeforeRes] = await Promise.allSettled([
      promotedPrimary ? Promise.resolve(promotedPrimary) : store.saveReceipt(savedId
        ? { kind: "promote", wakeId: savedId, agentId, payload }
        : { kind: "insert", seed: durableReceipt ? { ...receipt, id: durableReceipt.id, requestedAt: durableReceipt.requestedAt } : receipt }),
      canOverlapMilestoneNotify ? store.notifyRunMilestones(issue.id) : Promise.resolve(),
      input.resolveResponsibleUserId(),
      input.explicitContinuationRunId || given ? Promise.resolve(null) : input.resolveSessionIdBefore(),
    ]);
    if (primaryRes.status === "rejected") throw primaryRes.reason;
    const primary = primaryRes.value;
    if (!primary) return undefined;
    if (milestoneRes.status === "rejected") throw milestoneRes.reason;
    if (responsibleUserRes.status === "rejected") throw responsibleUserRes.reason;
    if (sessionBeforeRes.status === "rejected") throw sessionBeforeRes.reason;
    // A saved request promoted in place keeps its own dispatch slot among the adopted requests, so the
    // latest message stays last.
    const slotted = savedId && adopted.length
      ? candidates.filter((wake) => wake.id === savedId || adoptedWakeIds.includes(wake.id)) : adopted;
    let adoptedCommentIds = slotted.flatMap((wake) => queuedCommentIdsFromWakePayload(wake.payload));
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
    let commentIds = [...new Set([...adoptedCommentIds, ...queuedCommentIdsFromRunContext(contextSnapshot)])];
    if (needsLegacyCommentFilter) {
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

    if (!canOverlapMilestoneNotify) await store.notifyRunMilestones(issue.id);
    const responsibleUserId = responsibleUserRes.value;
    const sessionIdBefore = sessionBeforeRes.value;
    const scopedIssueId = readNonEmptyString(contextSnapshot.issueId);
    // Fork: bind to the actual receipt. A later wake copying context has no such authority.
    if (input.recordedDecision) contextSnapshot.recordedContinuationDecision = {
      ...input.recordedDecision, wakeId: primary.id, sourceRunId: input.reconciledSourceRunId, kind: "recorded",
      wait: { reason: "execution_recovery", recoveryActionId: input.reconciledActionId, message: "Your message is saved." },
    };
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
      contextSnapshot: withChildReports(adopted.length ? withQueuedCommentIdsInRunContext(contextSnapshot, commentIds, adoptedWakeIds) : contextSnapshot, childReports),
      sessionIdBefore,
      continuationAttempt: input.continuationAttempt,
      ...(input.initialRunnerProfileJson ? { runnerProfileJson: input.initialRunnerProfileJson } : {}),
      ...(input.reconciledRestoreRetryCount !== null ? {
        scheduledRetryAttempt: input.reconciledRestoreRetryCount,
        scheduledRetryReason: "transient_failure",
      } : {}),
      ...(input.heldInputAuthorId ? { resultJson: { quotaInputHeld: true } as const } : {}),
    }, continuation);
    await input.recordContinuationDelivery(run.id);
    await store.bindReceipts({
      wakeId: primary.id,
      runId: run.id,
      failedChatRetryReceiptId: input.failedChatRetryReceiptId,
      adopted: adoptedWakeIds.length || takenReports.length ? {
        wakeIds: [...adoptedWakeIds, ...takenReports.map(wake => wake.id)],
        payload: adoptedWakeIds.length ? withQueuedCommentIdsInWakePayload(payload, commentIds) : parseObject(payload),
      } : undefined,
    });
    await store.bindCarriedReceipt?.(primary.id, run.id);
    return run;
  };
}
