import { asString, isPaperclipExternalChatContractTurn, normalizePaperclipWakePayload, PAPERCLIP_EARLIER_READ_COMMENT_NOTE, parseObject } from "@paperclipai/adapter-utils/server-utils";
import { withoutModelHiddenRunIds } from "@paperclipai/adapter-utils/model-facing-history";

/** Only new, authorized events belong in an already retained provider conversation.
 * Full bootstrap input is kept separately for an actual provider resume failure.
 */
/** Above this size a resumed turn falls back to the bounded bootstrap prompt. */
export const NATIVE_CONTINUATION_PROMPT_MAX_BYTES = 256_000;

/** Wakes whose event is the wake itself, taken by a kept session as a compact turn framed by the wake's reason. */
export const KEPT_SESSION_FRAMED_WAKE_REASONS = [
  "issue_monitor_due", "issue_blockers_resolved", "issue_reopened_via_comment", "issue_continuation_needed",
] as const;

export function buildNativeContinuationPrompt(input: {
  wakePayload: unknown;
  previousRunId: string;
  confirmationNote?: string;
  /** The accepted confirmations this turn brings, whatever woke it. */
  confirmationIds?: readonly string[];
  issue: { title: string; description: string | null; notice?: string | null };
  /** The brief the session last received; null when unknown (its last run submitted none), so the turn carries it. */
  previousIssue: { title: string; description: string | null } | null;
  /** The constructor opts complete plain-text chat batches into the resume protocol. */
  allowExternalChat?: boolean;
  previousGitHubReviewConfigurationKeys?: readonly string[];
}): string | null {
  const wake = normalizePaperclipWakePayload(input.wakePayload);
  const continuation = wake?.executionContinuation;
  const delta = continuation?.resumeDelta;
  if (!wake || !delta || delta.baseRunId !== input.previousRunId) return null;
  const rawWake = input.wakePayload && typeof input.wakePayload === "object"
    ? input.wakePayload as Record<string, unknown> : {};
  // A kept session whose agent instructions changed takes the full turn framing:
  // only it carries the one-time instructions notice, and the compact delta would
  // leave the conversation on its earlier copy for good.
  if (typeof rawWake.agentInstructionsUpdate === "string" && rawWake.agentInstructionsUpdate.trim()) return null;
  // The same for the one-time notice that the agent's own agent-file change was refused and put back.
  if (typeof rawWake.agentFilesNotice === "string" && rawWake.agentFilesNotice.trim()) return null;
  // Fork: answers to several cards wait for one turn after a refusal. Only the full framing carries every card's outcome.
  if (Array.isArray(rawWake.savedInteractionIds) && rawWake.savedInteractionIds.length > 0) return null;
  // Attachment descriptors are intentionally omitted by the generic normalizer.
  // Retain the complete bootstrap framing whenever current input needs them or
  // an omission notice. The compact path never guesses an unavailable file.
  const hasAttachmentContext =
    (rawWake.attachmentOmissions != null &&
      (!Array.isArray(rawWake.attachmentOmissions) || rawWake.attachmentOmissions.length > 0)) ||
    (Array.isArray(rawWake.comments) && rawWake.comments.some((comment) =>
      comment && typeof comment === "object" &&
      (comment as Record<string, unknown>).attachments != null &&
      (!Array.isArray((comment as Record<string, unknown>).attachments) ||
        ((comment as Record<string, unknown>).attachments as unknown[]).length > 0))) ||
    Number(parseObject(rawWake.commentWindow).cutAttachmentCount ?? 0) > 0;
  // The compact turn carries no file and no omitted-file notice.
  if (hasAttachmentContext) return null;
  const externalChat = input.allowExternalChat === true &&
    (wake.externalChatProvider === "slack" || wake.externalChatProvider === "github") &&
    isPaperclipExternalChatContractTurn(input.wakePayload) &&
    !hasAttachmentContext && wake.commentIds.length > 0 &&
    wake.latestCommentId === wake.commentIds.at(-1) &&
    new Set(wake.commentIds).size === wake.commentIds.length &&
    wake.commentIds.every((id) => {
      const comments = wake.comments.filter((entry) => entry.id === id);
      const messages = delta.messages.filter((entry) => entry.id === id);
      return comments.length === 1 && messages.length === 1 &&
        messages[0]!.body === comments[0]!.body &&
        messages[0]!.authorType === comments[0]!.authorType &&
        messages[0]!.authorId === comments[0]!.authorId;
    });
  // A wake the kept session takes as a compact turn whose event is the wake itself: its reason is the framing the full
  // wake gives it (a monitor came due, blockers resolved, the task reopened by a comment, more work needed).
  const framedWake = (KEPT_SESSION_FRAMED_WAKE_REASONS as readonly string[]).includes(wake.reason ?? "");
  // Other provider, attachment, question, approval, and recovery paths keep
  // their specialized framing. A matching prior run still gates every delta.
  // A wake input that only clipped comment bodies keeps the compact turn, which carries each clipped comment's own row
  // whole. Any other cut (a comment left out of the batch, a missing comment, a clipped description) keeps the full
  // framing, which names what to fetch: the wake input never looked up a cut comment's files.
  const clippedBodies = wake.comments.filter((comment) => comment.bodyTruncated);
  const onlyClippedBodies = wake.cutCount === 0 && wake.missingCount === 0 && !wake.issue?.descriptionTruncated &&
    clippedBodies.length > 0 && clippedBodies.every((comment) => delta.messages.some((message) => message.id === comment.id));
  if ((wake.fallbackFetchNeeded || wake.truncated) && !onlyClippedBodies) return null;
  // A comment wake includes the Plan even with no feedback. Other documents only appear for open threads.
  const plan = wake.planReviewContext;
  if (plan && (plan.threads.length || plan.totals.openThreadCount || plan.interaction || plan.truncated)) return null;
  if (rawWake.chatCompletionUpdates || (wake.externalChatProvider && !externalChat) ||
    (!['issue_commented', 'issue_children_completed'].includes(wake.reason ?? '') && !framedWake &&
      !(externalChat && wake.reason === "External chat message received")) ||
    wake.recovery || continuation?.interruptedRunId ||
    (wake.externalChatExecutionBound && !externalChat) || wake.externalChatQuestionResponse ||
    wake.taskWatchdog || wake.livenessContinuation || wake.activeTreeHold ||
    wake.skillTest || wake.executionStage || wake.agentMessage ||
    wake.documentReviewContext || wake.annotationDeltas.length > 0
  ) return null;
  const taskChanges = Object.fromEntries(
    (["title", "description"] as const)
      .filter((key) => !input.previousIssue || input.issue[key] !== input.previousIssue[key])
      .map((key) => [key, input.issue[key]]),
  );
  const humanResponses = (continuation?.humanResponses ?? []).filter((answer) => answer.id === wake.interactionId || input.confirmationIds?.includes(answer.id));
  // Do not substitute an unverified interaction outcome for an authorized answer.
  if (wake.interactionId && !humanResponses.some((answer) => answer.id === wake.interactionId)) return null;
  // Compact resumes bypass the full wake renderer. The native wake carries
  // only this turn's connection notices, never the standing instructions.
  const connectionNotices = asString(parseObject(rawWake.connectionInstructions).text, "").trim();
  const held = rawWake.tasksHeldByOtherRuns;
  // Fork: what changed in the settings since the session's last turn, said once. It never costs the compact turn: the
  // full framing would give the session its whole history, messages it has already answered among them.
  const settingsChangeNotice = asString(rawWake.settingsChangeNotice, "").trim();
  const answersOnTheWay = asString(rawWake.answersOnTheWay, "").trim();
  const events = {
    ...(settingsChangeNotice ? { settingsChangeNotice } : {}),
    // Fork: cards that a person has answered while this turn waited, or while the turn that asked was at work (answers-not-brought.fork.ts).
    ...(answersOnTheWay ? { answersOnTheWay } : {}),
    ...(wake.monitorEvent ? { monitorEvent: wake.monitorEvent } : {}),
    ...(wake.runnerLost ? { previousTurnFailed: wake.runnerLost } : {}),
    ...(connectionNotices ? { connectionNotices } : {}),
    ...(input.issue.notice ? { taskNotice: input.issue.notice } : {}),
    // The live task list replaces the previous one. A missing read is not evidence that all holds ended.
    ...(typeof held === "string" ? { tasksHeldByOtherRuns: { state: "active", advisory: held } }
      : held === null ? { tasksHeldByOtherRuns: { state: "cleared" } } : {}),
    // Resolving the last thread need not change the Plan revision or the assignment digest.
    ...(plan ? { reviewState: { plan: {
      latestRevisionId: plan.latestRevisionId, latestRevisionNumber: plan.latestRevisionNumber,
      openThreadCount: plan.totals.openThreadCount,
    } } } : {}),
    ...(wake.githubReviewConfigurations.some((config) => !input.previousGitHubReviewConfigurationKeys?.includes(config.key))
      ? { reviewConfigurations: wake.githubReviewConfigurations.filter((config) => !input.previousGitHubReviewConfigurationKeys?.includes(config.key)) }
      : {}),
    // Only the current authenticated chat delivery belongs to this turn.
    // The generic delta can also include edited historical comments or an old
    // agent response; neither becomes a new provider instruction.
    messages: externalChat
      ? wake.commentIds.map((id) => delta.messages.find((message) => message.id === id)!)
      : delta.messages,
    ...(humanResponses.length ? { humanResponses } : {}),
    ...(input.confirmationNote ? { confirmationNote: input.confirmationNote } : {}),
    ...(Object.keys(taskChanges).length ? { taskChanges } : {}),
    ...(wake.childIssueSummaries.length ? { childResults: wake.childIssueSummaries } : {}),
    ...(wake.childIssueSummaryTruncated ? { childResultsTruncated: true } : {}),
    ...(wake.unresolvedBlockerIssueIds.length ? { unresolvedBlockerIssueIds: wake.unresolvedBlockerIssueIds } : {}),
    // The same reply-only scope the full wake prompt gives a dependency-blocked wake.
    ...(wake.dependencyBlockedInteraction ? { executionScope: "dependency-blocked interaction: respond or triage the human comment; do not treat blocker-dependent deliverable work as unblocked" } : {}),
    // Server-rendered "App context (untrusted)" from the task's MCP Apps widgets:
    // a resumed turn sees the current selection as well as the new comment.
    ...(typeof rawWake.mcpAppContext === "string" && rawWake.mcpAppContext.trim() ? { appContext: rawWake.mcpAppContext.trim() } : {}),
  };
  const carried = new Set(events.messages.map((message) => message.id));
  const earlierRead = new Set(wake.comments.filter(comment => comment.readByEarlierTurn && comment.id
    && carried.has(comment.id)).map(comment => comment.id!));
  // Steers read during the previous turn are in the delta, not the new wake's comment batch.
  for (const id of delta.readByEarlierTurnIds ?? []) if (carried.has(id) && !wake.commentIds.includes(id)) earlierRead.add(id);
  if (earlierRead.size) Object.assign(events, { readByEarlierTurn: { messageIds: [...earlierRead], note: PAPERCLIP_EARLIER_READ_COMMENT_NOTE } });
  // Wake comments this turn does not carry (cut from the wake's batch, or no longer found): the session reads them.
  const notCarried = [...new Set([...wake.cutCommentIds, ...wake.commentIds])].filter((id) => !carried.has(id));
  if (notCarried.length > 0 || wake.missingCount > 0) {
    Object.assign(events, { commentsNotInThisTurn: {
      ...(notCarried.length ? { messageIds: notCarried } : {}),
      ...(wake.cutCount > notCarried.length ? { moreCut: wake.cutCount - notCarried.length } : {}),
      ...(wake.missingCount > 0 ? { missing: wake.missingCount } : {}),
      note: "Comments of this wake that are not in this turn: read them with get_task_history before acting on the wake.",
    } });
  }
  if (framedWake) {
    Object.assign(events, { wake: { reason: wake.reason,
      ...(continuation?.trigger?.retriedReason ? { retriedReason: continuation.trigger.retriedReason } : {}) } });
  }
  if (!framedWake && !events.messages.length && !humanResponses.length && !wake.childIssueSummaries.length && !Object.keys(taskChanges).length) return null;
  // Model-facing, as the full framing's history is: an agent comment's internal run id is hidden (a person's comment
  // shows only that it came from a run). A message from no run is sent as it is.
  const compact = JSON.stringify({ ...events, messages: events.messages.map((message) =>
    message.createdByRunId == null ? message : withoutModelHiddenRunIds(message)) });
  // One turn travels in a ~510 KiB PRP command. A delta too large for it uses
  // the bootstrap prompt instead, whose continuation history is bounded. The
  // delta is serialized twice more (model envelope, then the PRP command), and
  // each layer escapes quotes and backslashes again, so measure that form.
  if (Buffer.byteLength(JSON.stringify(JSON.stringify(compact)), "utf8") > NATIVE_CONTINUATION_PROMPT_MAX_BYTES) return null;
  return compact;
}
