export const DEFERRED_WAKE_CONTEXT_KEY = "_paperclipWakeContext";
export const WAKE_COMMENT_IDS_KEY = "wakeCommentIds";
/** Fork: why a message waits while the server still owes the task a start after a crash (native-runtime/crash-start-owed.fork.ts). */
export const CRASH_START_WAIT = "crash_continuation_pending";
/** The external chat conversation a wake answers. An issue can have several
 * conversations, but a batch must answer only one of them. */
export const CHAT_CONVERSATION_ID_KEY = "chatConversationId";
/** Fork: marks a request that came along with its task from a former holder: whose words it carries. They get a turn of their own, on that
 * person's access: no other start takes them in, and they join none. */
export const HANDED_ON_FOR = "handedOnFor";
/** The error a saved wake records when a completed run already received all of its messages. */
export const QUEUED_MESSAGES_DELIVERED_REASON = "Queued messages were already delivered to a completed run";
/** Cancellation reasons that still carry a person's words, not discarded input. */
export const KEPT_FOR_NEXT_HOLDER = "The task was handed on before this start began. What a person had written waits for the next agent.";
export const NOT_ON_THEIR_ACCESS = "The new holder can't work on this person's access: they are no longer a member, or a key of theirs is missing. Their words stay on the task.";

function parseObject(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

export function readWakeChatConversationId(contextSnapshot: unknown): string | null {
  const id = parseObject(contextSnapshot)[CHAT_CONVERSATION_ID_KEY];
  return typeof id === "string" && id.trim().length > 0 ? id : null;
}

function uniqueIds(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  const seen = new Set<string>();
  return value.flatMap((candidate) => {
    if (typeof candidate !== "string" || !candidate || seen.has(candidate)) return [];
    seen.add(candidate);
    return [candidate];
  });
}

export function queuedCommentIdsFromWakePayload(payloadValue: unknown): string[] {
  const payload = parseObject(payloadValue);
  const context = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  return uniqueIds(context[WAKE_COMMENT_IDS_KEY]);
}

/**
 * The card's close that a returned wake carries: the wake that gave a person's held messages back after their card was cancelled or withdrawn
 * (`restoredFromCard`, the same card, 'cancelled'), marked as a close's own wake (`mutation: "interaction"`). Its close is not one of its
 * messages: a path that moves or drops the messages keeps it. Returns the close's context fields (a question card's marked as run preparation
 * marks it), or null.
 */
export function returnedWakeCardClose(payloadValue: unknown): Record<string, unknown> | null {
  const payload = parseObject(payloadValue);
  const card = typeof payload.restoredFromCard === "string" && payload.restoredFromCard.trim().length > 0 ? payload.restoredFromCard : null;
  if (!card || typeof payload.mutation !== "string" || payload.mutation.trim() !== "interaction" || payload.interactionId !== card ||
    payload.interactionStatus !== "cancelled") return null;
  return { interactionId: card, interactionKind: payload.interactionKind ?? null, interactionStatus: "cancelled",
    sourceCommentId: payload.sourceCommentId ?? null, sourceRunId: payload.sourceRunId ?? null,
    ...(payload.interactionKind === "ask_user_questions" ? { mutation: "interaction" } : {}) };
}

/**
 * Fork: whether what this wake brings needs a turn of its own, and so is never given to the turn that runs. That is one
 * mark, and whether the turn opens a new conversation (`forceFreshSession`) is another: a native Pi task works on its
 * approved plan in the conversation that made it, but the turn that made it may only plan, so it can't start the work.
 */
export function wakeNeedsOwnTurn(contextValue: unknown): boolean {
  const context = parseObject(contextValue);
  return context.forceFreshSession === true || context.workspaceRefreshReason === "accepted_plan_confirmation";
}

export function queuedCommentIdsFromRunContext(contextValue: unknown): string[] {
  return uniqueIds(parseObject(contextValue)[WAKE_COMMENT_IDS_KEY]);
}

export function withQueuedCommentIdsInWakePayload(
  payloadValue: unknown,
  ids: string[],
  options: { preserveSource?: boolean } = {},
): Record<string, unknown> {
  const payload = { ...parseObject(payloadValue) };
  const context = { ...parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]) };
  if (ids.length > 0) {
    const latestId = ids[ids.length - 1]!;
    context[WAKE_COMMENT_IDS_KEY] = ids;
    if (!options.preserveSource) {
      context.wakeCommentId = latestId;
      context.commentId = latestId;
      payload.commentId = latestId;
    }
  } else {
    delete context[WAKE_COMMENT_IDS_KEY];
    delete context.wakeCommentId;
    delete context.commentId;
    delete payload.commentId;
  }
  payload[DEFERRED_WAKE_CONTEXT_KEY] = context;
  return payload;
}

export function withQueuedCommentIdsInRunContext(
  contextValue: unknown,
  ids: string[],
  sourceWakeIds?: string[],
): Record<string, unknown> {
  const context = { ...parseObject(contextValue) };
  if (sourceWakeIds) {
    context.queuedCommentSourceWakeIds = uniqueIds([
      ...uniqueIds(context.queuedCommentSourceWakeIds),
      ...sourceWakeIds,
    ]);
  }
  if (ids.length > 0) {
    const latestId = ids[ids.length - 1]!;
    context[WAKE_COMMENT_IDS_KEY] = ids;
    context.wakeCommentId = latestId;
    context.commentId = latestId;
  } else {
    delete context[WAKE_COMMENT_IDS_KEY];
    delete context.wakeCommentId;
    delete context.commentId;
  }

  // These projections are generated immediately before dispatch. Any queue
  // mutation must force them to be rebuilt from the canonical comment ids.
  delete context.paperclipWake;
  delete context.paperclipWakeComment;
  delete context.paperclipTaskMarkdown;
  delete context.paperclipTaskMarkdownCompact;
  delete context.paperclipTaskMarkdownAssignment;
  delete context.paperclipTaskMarkdownAssignmentCompact;
  delete context.paperclipTaskBriefSha256;
  delete context.paperclipTurnContext;
  return context;
}

/** Ours: a live run whose rendered wake is cleared gets it rebuilt from its comments when it recovers. The GitHub review
 * opening cannot be rebuilt (it is read once, when the run is admitted, and its submitted turn holds it), so that one
 * field stays in the run's record. A run that is prepared without a saved native input drops it and reads its own. */
export function keepAdmittedReviewOpening(context: Record<string, unknown>, savedContext: unknown): void {
  const saved = parseObject(parseObject(savedContext).paperclipWake);
  if (Object.hasOwn(saved, "githubReviewOpening")) context.paperclipWake = { githubReviewOpening: saved.githubReviewOpening };
}
