export const DEFERRED_WAKE_CONTEXT_KEY = "_paperclipWakeContext";
export const WAKE_COMMENT_IDS_KEY = "wakeCommentIds";
/** The external chat conversation a wake answers. An issue can have several
 * conversations, but a batch must answer only one of them. */
export const CHAT_CONVERSATION_ID_KEY = "chatConversationId";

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
 * Fork: a person gave the agent the task, or set its status so that the agent starts. That starts the agent by itself: when the messages
 * that go with it are all deleted before it begins, it still begins. A request that waits behind a run loses its own reason to the word for
 * that wait, and one that joined a waiting request never had the row: the saved context names every reason that went in.
 */
export function startsWithoutMessages(wake: { reason?: string | null; payload: unknown }): boolean {
  const context = parseObject(parseObject(wake.payload)[DEFERRED_WAKE_CONTEXT_KEY]);
  return [wake.reason, context.wakeReason, ...(Array.isArray(context.wakeReasons) ? context.wakeReasons : [])]
    .some(reason => reason === "issue_assigned" || reason === "issue_status_changed");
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
