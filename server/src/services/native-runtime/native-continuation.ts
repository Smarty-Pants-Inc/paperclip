import { asString, isPaperclipAssignmentRefusal, isPaperclipExternalChatContractTurn, normalizePaperclipWakePayload, PAPERCLIP_EARLIER_READ_COMMENT_NOTE,
  PAPERCLIP_UNTRUSTED_EVIDENCE_WARNING, paperclipContinuationJson, PAPERCLIP_HARNESS_CHECKOUT_LINE, PAPERCLIP_RECOVERY_RESTORED_INSTRUCTION, paperclipBlockerLabel, paperclipStalledDependencyLines, parseObject } from "@paperclipai/adapter-utils/server-utils";
import { withoutModelHiddenRunIds } from "@paperclipai/adapter-utils/model-facing-history";
import { CONTINUATION_PROMPT_MESSAGE_BODY_MAX_CHARS, cutTurnNotes, shownCutNote } from "@paperclipai/adapter-utils/execution-continuation-bounds";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import type { RecoveryPlan } from "./native-wake-receipt.fork.js";
import { answerUnknown, isHeldBack, isPersonMessage, isTakenBack, leftOutUnanswered, messagesOwedWhole } from "./opening-history-receipt.js";

/** Only new, authorized events belong in an already retained provider conversation.
 * Full bootstrap input is kept separately for an actual provider resume failure.
 */
/** Above this size a resumed turn falls back to the bounded bootstrap prompt. */
export const NATIVE_CONTINUATION_PROMPT_MAX_BYTES = 256_000;

type DeltaMessage = NonNullable<ExecutionContinuationEnvelope["resumeDelta"]>["messages"][number] & {
  /** Fork: what the turn says beside a message it carries whole (shownCutNote). */
  note?: string;
};

// Fork: the size of a turn's events as the runner command carries them. It adds up over the parts of the events.
const commandBytes = (events: string) => Buffer.byteLength(JSON.stringify(JSON.stringify(events)), "utf8");
/** What the shortest turn holds beside one long message: its frame with a word from the person (about 440 bytes), and the sentence
 * that the long one was shown shortened before (about 155). A message that leaves this room follows whole. */
const SHORT_TURN_RESERVE_BYTES = 600;
/** Room for more: a message that leaves less comes whole in a turn that brings nothing else of size. */
const SHORT_TURN_COMPANY_BYTES = 16_000;
/** Fork: whether a short turn can carry this message whole. */
export const fitsShortTurn = (message: DeltaMessage) =>
  commandBytes(JSON.stringify(message)) <= NATIVE_CONTINUATION_PROMPT_MAX_BYTES - SHORT_TURN_RESERVE_BYTES;

/** Fork: a long message's start and end, with the call that reads all of it. */
function cutMessage(message: DeltaMessage, maxChars: number, issueId: string): DeltaMessage {
  if (message.body.length <= maxChars) return message;
  const head = Math.floor(maxChars * 0.7);
  const { note: _whole, ...cut } = message;
  return { ...cut, bodyTruncated: true, body: `${message.body.slice(0, head)}\n[content omitted: this message has ${
    message.body.length} characters. Read all of it with call_api, operationId "GET /api/issues/{id}/comments/{commentId}" and pathParams ${
    JSON.stringify({ id: issueId, commentId: message.id })}, before you act on it.]\n${message.body.slice(head - maxChars)}` };
}

/** Fork: a long message is cut to this many characters, and to the second number when that leaves no room. */
const DELTA_CUT_MAX_CHARS = [CONTINUATION_PROMPT_MESSAGE_BODY_MAX_CHARS, 2_000] as const;

/** Fork: the newest of these messages that short turns can bring whole, one after the other: one turn shows them all cut
 * beside any of them whole, and half of it stays free for what is written until then. */
export function newestInShortTurn(messages: DeltaMessage[]): DeltaMessage[] {
  let cuts = 0, largest = 0;
  const tooOld = messages.findLastIndex((message) => {
    cuts += commandBytes(JSON.stringify(cutMessage(message, DELTA_CUT_MAX_CHARS[1], "")));
    const whole = commandBytes(JSON.stringify(message));
    if (whole <= NATIVE_CONTINUATION_PROMPT_MAX_BYTES - SHORT_TURN_COMPANY_BYTES) largest = Math.max(largest, whole);
    return cuts > NATIVE_CONTINUATION_PROMPT_MAX_BYTES / 2 || cuts + largest > NATIVE_CONTINUATION_PROMPT_MAX_BYTES - 4_000;
  });
  return messages.slice(tooOld + 1);
}

/** At most this many messages in one page of the call below. */
const LEFT_OUT_PAGE = 20;
/** At most this many calls, when messages that no call may read stand between the others. */
const LEFT_OUT_RANGES = 5;
/** Fork: what an opening says of the others' messages it leaves out when no later turn brings them: how many there are,
 * and the call that reads them, oldest first. The call returns every message of its range as it was written, also one that
 * the history leaves out. So a range ends before such a one (keptOut), before one that is held back from this agent, and
 * before one whose sender took it back: the call would show a request without the note that it is none any more. Null when
 * every one of them follows whole. */
export function leftOutMessagesNote(continuation: ExecutionContinuationEnvelope, shown: DeltaMessage[]): string | null {
  const { follow, toRead } = leftOutUnanswered(continuation, shown, newestInShortTurn);
  if (!toRead.length) return null;
  const { messages } = continuation, wanted = new Set(toRead.map(({ id }) => id));
  const ranges: Array<{ first: number; last: number; end: number; holds: number }> = [];
  const keptOut = new Map(continuation.answeredBy?.keptOut?.map(({ id, before }) => [before, id]));
  for (let index = 0, open = false; index <= messages.length; index += 1) {
    const unreadable = index < messages.length && (isHeldBack(messages[index]!) || isTakenBack(messages[index]!));
    if (unreadable || keptOut.has(messages[index]?.id ?? null)) {
      if (open) ranges.at(-1)!.end = index;
      open = false;
    }
    if (index < messages.length && !unreadable && wanted.has(messages[index]!.id)) {
      if (!open) ranges.push({ first: index, last: index, end: Number.POSITIVE_INFINITY, holds: 0 });
      open = true;
      Object.assign(ranges.at(-1)!, { last: index, holds: ranges.at(-1)!.holds + 1 });
    }
  }
  const call = ({ first, last, end }: (typeof ranges)[number]) => {
    const count = last - first + 1, pages = Math.ceil(count / LEFT_OUT_PAGE), lastPage = count - (pages - 1) * LEFT_OUT_PAGE;
    // Full pages may read on behind the last one, but never as far as the end of the range.
    const shorter = first + pages * LEFT_OUT_PAGE > end ? `, for the last of the ${pages} pages also "limit" to ${lastPage}` : "";
    const after = keptOut.get(messages[first]!.id) ?? messages[first - 1]?.id;
    return `query ${JSON.stringify({ order: "asc", ...(after ? { after } : {}), limit: Math.min(count, LEFT_OUT_PAGE) })}${
      pages > 1 ? `. For the next page, set "after" to the last id you got${shorter}, until you have message ${messages[last]!.id}` : ""}`;
  };
  const named = ranges.slice(0, LEFT_OUT_RANGES), unnamed = ranges.slice(LEFT_OUT_RANGES).reduce((sum, { holds }) => sum + holds, 0);
  const many = toRead.length > 1, unknown = answerUnknown(continuation);
  return `${toRead.length} of the older messages omitted here ${many ? "are" : "is"} from a person or another agent, and ${
    unknown ? "may not have been answered" : `you have not answered ${many ? "them" : "it"}`}. No later turn brings ${
    many ? "them" : "it"}. Read ${many ? "them, oldest first," : "it"} with call_api, operationId "GET /api/issues/{id}/comments", pathParams ${
    JSON.stringify({ id: continuation.issueId })} and ${named.map(call).join(". Then, with the same operationId and pathParams, ")}.${
    unnamed ? ` ${unnamed} more of them ${unnamed > 1 ? "stand" : "stands"} among messages that this call is not for: read them in the executionContinuation field of get_task_context with view=full.` : ""}${
    follow.length ? ` ${follow.length} more that ${unknown ? "may not have been answered" : "you have not answered"} ${follow.length > 1 ? "follow" : "follows"} whole in your next turns.` : ""}`;
}

/**
 * Fork: the new messages of a kept conversation when they are over the short turn's limit. Every one stays in the turn:
 * in the order of writing: the wake's own and then the newest go whole while there is room, the others are cut. The turn
 * says how many of those follow whole in a later one. When the long cuts leave no room for any that waited before this
 * wake, the short cuts make room, so that the turns come to an end: a person's messages first, another agent's only when
 * that is not enough. When even that is too large, the turn carries some of them and says how many wait (groupOfMessages).
 */
function boundDeltaMessages(messages: DeltaMessage[], input: { issueId: string; wakeCommentIds: ReadonlySet<string>; requestIds: ReadonlySet<string>;
  followsWhole: (message: DeltaMessage) => boolean; makesRoom: (message: DeltaMessage) => boolean;
  render: (messages: DeltaMessage[], shortened: number, waiting?: DeltaMessage[]) => string }): string | null {
  const follows = messages.map(input.followsWhole);
  let best: { messages: DeltaMessage[]; shortened: number } | null = null;
  const [long, short] = DELTA_CUT_MAX_CHARS;
  for (const [first, others] of [[long, long], [short, long], [short, short]] as const) {
    // The short cuts that make room are for the messages that follow whole: any other is shown only now.
    const bounded = messages.map((message, index) =>
      cutMessage(message, best && !follows[index] ? long : input.makesRoom(message) ? first : others, input.issueId));
    let room = NATIVE_CONTINUATION_PROMPT_MAX_BYTES - commandBytes(input.render(bounded, messages.length));
    if (room < 0) continue;
    const cut = messages.flatMap((message, index) => follows[index] && bounded[index] !== message ? [index] : []);
    const newestFirst = messages.map((_message, index) => index).reverse();
    for (const index of [...newestFirst.filter((at) => input.wakeCommentIds.has(messages[at]!.id)),
      ...newestFirst.filter((at) => !input.wakeCommentIds.has(messages[at]!.id))]) {
      const extra = commandBytes(JSON.stringify(messages[index])) - commandBytes(JSON.stringify(bounded[index]));
      if (extra > room) continue;
      bounded[index] = messages[index]!;
      room -= extra;
    }
    const isWhole = (index: number) => bounded[index] === messages[index];
    const shortened = cut.filter((index) => !isWhole(index)).length;
    if (!best || shortened < best.shortened) best = { messages: bounded, shortened };
    if (!shortened || cut.some((index) => isWhole(index) && !input.wakeCommentIds.has(messages[index]!.id))) break;
  }
  return best ? input.render(best.messages, best.shortened) : groupOfMessages(messages, input);
}

/**
 * Fork: the messages of one turn when there are more new ones than a turn can even show cut. The long form would leave the
 * same ones out at every wake. First what this turn is for: the wake's own messages and the current request; then those that
 * their sender took back, cut, because their note is what counts; then the others whole, the oldest first. What has no room
 * waits for a later turn, and the turn says so. Every turn brings some of those that wait, so they come to an end: when a
 * long message of the wake leaves no room for any, it is cut. Null when the turn has no room for a message at all.
 */
function groupOfMessages(messages: DeltaMessage[], input: Parameters<typeof boundDeltaMessages>[1]): string | null {
  const [long, short] = DELTA_CUT_MAX_CHARS;
  const cut = (message: DeltaMessage, maxChars: number) => cutMessage(message, maxChars, input.issueId);
  const isOwn = (message: DeltaMessage) => input.wakeCommentIds.has(message.id) || input.requestIds.has(message.id);
  const own = messages.filter(isOwn).reverse(), waited = messages.filter((message) => !isOwn(message));
  const inOrder = [...waited.filter(isTakenBack), ...waited.filter((message) => !isTakenBack(message))];
  let carried = new Map<string, DeltaMessage>();
  for (const ownMaxChars of [Number.POSITIVE_INFINITY, short]) {
    carried = new Map();
    let room = NATIVE_CONTINUATION_PROMPT_MAX_BYTES - SHORT_TURN_RESERVE_BYTES - commandBytes(input.render([], messages.length, messages));
    const carry = (message: DeltaMessage) => {
      // With its id in what the turn says of messages that a cut turn carried; the sentence itself is in the reserve.
      const bytes = commandBytes(JSON.stringify(message)) + 64;
      if (bytes <= room) { carried.set(message.id, message); room -= bytes; }
    };
    for (const message of own) carry(cut(message, ownMaxChars));
    const ownCarried = carried.size;
    for (const message of inOrder) carry(isTakenBack(message) ? cut(message, short) : input.followsWhole(message) ? message : cut(message, long));
    if (carried.size > ownCarried && ownCarried === own.length) break;
  }
  if (!carried.size) return null;
  const shown = messages.flatMap((message) => carried.get(message.id) ?? []);
  return input.render(shown, messages.filter((message) => input.followsWhole(message) && carried.get(message.id)?.bodyTruncated).length,
    messages.filter((message) => !carried.has(message.id)));
}

/** Fork: what a turn says of new messages that it has no room for. */
function waitingNote(waiting: DeltaMessage[]): string {
  const many = waiting.length > 1, back = waiting.filter(isTakenBack).length;
  return `${waiting.length} more new ${many ? "messages do" : "message does"} not fit in this turn. ${many ? "They follow" : "It follows"} in your next turns.${
    back ? ` The sender of ${back} of them took ${back > 1 ? "them" : "it"} back: do not act on an older request that you have not looked up again.` : ""} To read ${
    many ? "them" : "it"} now, open the executionContinuation field of get_task_context with view=full.`;
}

/** Wakes whose event is the wake itself, taken by a kept session as a compact turn framed by the wake's reason. */
export const KEPT_SESSION_FRAMED_WAKE_REASONS = [
  "issue_monitor_due", "issue_blockers_resolved", "issue_reopened_via_comment", "issue_continuation_needed",
  // Fork: the compact turn carries what the full framing says of these two (the restored task's instruction, the stall's text).
  "issue_recovery_action_restored", "issue_blocker_stalled",
] as const;

export function buildNativeContinuationPrompt(input: {
  wakePayload: unknown;
  previousRunId: string;
  issue: { title: string; description: string | null; notice?: string | null };
  /** The brief the session last received; null when unknown (its last run submitted none), so the turn carries it. */
  previousIssue: { title: string; description: string | null } | null;
  /** The constructor opts complete plain-text chat batches into the resume protocol. */
  allowExternalChat?: boolean;
  previousGitHubReviewConfigurationKeys?: readonly string[];
  /** Fork: hears why the session gets the full framing. */
  onLong?: (reason: string) => void;
  recoveries?: RecoveryPlan;
  onRecoveries?: (shown: NonNullable<ExecutionContinuationEnvelope["recoveryOutcomes"]>) => void;
}): string | null {
  const long = (reason: string) => { input.onLong?.(reason); return null; };
  const wake = normalizePaperclipWakePayload(input.wakePayload);
  const continuation = wake?.executionContinuation;
  const delta = continuation?.resumeDelta;
  if (!wake || !continuation || !delta || delta.baseRunId !== input.previousRunId) return long(delta ? "delta_of_another_run" : "no_delta");
  const rawWake = input.wakePayload && typeof input.wakePayload === "object"
    ? input.wakePayload as Record<string, unknown> : {};
  // Fork: the one-time notice that holds the agent's whole instructions as they are now. Without it the conversation
  // would stay on its earlier copy for good, so the compact turn carries it as it is.
  const agentInstructionsUpdate = asString(rawWake.agentInstructionsUpdate, "").trim();
  // The one-time notice that the agent's own agent-file change was refused and put back takes the full framing.
  if (typeof rawWake.agentFilesNotice === "string" && rawWake.agentFilesNotice.trim()) return long("agent_files_notice");
  // Fork: answers to several cards wait for one turn after a refusal. Only the full framing carries every card's outcome.
  if (Array.isArray(rawWake.savedInteractionIds) && rawWake.savedInteractionIds.length > 0) return long("several_answers");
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
  if (hasAttachmentContext) return long("attachments");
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
  // Fork: a wake that goes on after a run's limit or blocker carries its instruction itself, under its own reason.
  const continues = wake.livenessContinuation?.instruction && wake.livenessContinuation.reason === wake.reason ? wake.livenessContinuation : null;
  const framedWake = (KEPT_SESSION_FRAMED_WAKE_REASONS as readonly string[]).includes(wake.reason ?? "") || continues !== null;
  // Other provider, attachment, question, approval, and recovery paths keep
  // their specialized framing. A matching prior run still gates every delta.
  // A wake input that only clipped comment bodies keeps the compact turn, which carries each clipped comment's own row
  // whole. Any other cut (a comment left out of the batch, a missing comment) keeps the full
  // framing, which names what to fetch: the wake input never looked up a cut comment's files.
  // Fork: a clipped description is no cut here. The session holds the whole one, a changed one gives another assignment
  // digest, and `taskChanges` compares and carries the uncut text.
  const clippedBodies = wake.comments.filter((comment) => comment.bodyTruncated);
  const onlyClippedBodies = wake.cutCount === 0 && wake.missingCount === 0 && (clippedBodies.length > 0 || wake.issue?.descriptionTruncated) &&
    clippedBodies.every((comment) => delta.messages.some((message) => message.id === comment.id));
  if ((wake.fallbackFetchNeeded || wake.truncated) && !onlyClippedBodies) return long("comments_left_out");
  // A comment wake includes the Plan even with no feedback. Other documents only appear for open threads.
  const plan = wake.planReviewContext;
  if (plan && (plan.threads.length || plan.totals.openThreadCount || plan.interaction || plan.truncated)) return long("plan_feedback");
  // Fork: each by its name, for the run's own record.
  const fullFramingOnly = Object.entries({
    chat_updates: rawWake.chatCompletionUpdates, external_chat: wake.externalChatProvider && !externalChat,
    unknown: !['issue_commented', 'issue_children_completed'].includes(wake.reason ?? '') && !framedWake &&
      !(externalChat && wake.reason === "External chat message received"),
    recovery: wake.recovery, interrupted_run: continuation?.interruptedRunId,
    external_chat_binding: wake.externalChatExecutionBound && !externalChat, external_chat_answer: wake.externalChatQuestionResponse,
    task_watchdog: wake.taskWatchdog, liveness_continuation: wake.livenessContinuation && !continues, tree_hold: wake.activeTreeHold,
    skill_test: wake.skillTest, execution_stage: wake.executionStage, agent_message: wake.agentMessage,
    document_feedback: wake.documentReviewContext || wake.annotationDeltas.length > 0,
    // A refused assignment is no stall, and a stall's wake without its text has nothing to say in short.
    stall: wake.blockerStall ? isPaperclipAssignmentRefusal(wake.blockerStall) : wake.reason === "issue_blocker_stalled",
  }).find(([, applies]) => applies);
  if (fullFramingOnly) return long(fullFramingOnly[0]);
  const taskChanges = Object.fromEntries(
    (["title", "description"] as const)
      .filter((key) => !input.previousIssue || input.issue[key] !== input.previousIssue[key])
      .map((key) => [key, input.issue[key]]),
  );
  const humanResponses = (continuation?.humanResponses ?? []).filter((answer) => answer.id === wake.interactionId);
  // Do not substitute an unverified interaction outcome for an authorized answer.
  if (wake.interactionId && humanResponses.length === 0) return long("answer_not_verified");
  // Compact resumes bypass the full wake renderer. The native wake carries
  // only this turn's connection notices, never the standing instructions.
  const connectionNotices = asString(parseObject(rawWake.connectionInstructions).text, "").trim();
  const held = rawWake.tasksHeldByOtherRuns;
  // Fork: what changed in the settings since the session's last turn, said once. It never costs the compact turn: the
  // full framing would give the session its whole history, messages it has already answered among them.
  const settingsChangeNotice = asString(rawWake.settingsChangeNotice, "").trim();
  const answersOnTheWay = asString(rawWake.answersOnTheWay, "").trim();
  // These used to get the full wake. Keep its one-off directions when the new
  // short form would lose them. Standing instructions do not change the choice.
  const newlyShort = !!agentInstructionsUpdate || continues !== null || !!wake.issue?.descriptionTruncated
    || wake.reason === "issue_recovery_action_restored" || wake.reason === "issue_blocker_stalled";
  if (newlyShort && (continuation.withheldAnswers || wake.checkboxSelection || wake.dispositionRepair
    || continuation.priorWorkspace || continuation.recoveredFiles?.length || wake.treeHoldInteraction
    || wake.carriedCommentIds?.length)) return long("wake_details");

  if (input.recoveries?.reason) return long(input.recoveries.reason);
  if (!input.recoveries && continuation.recoveryOutcomes?.length) return long("recovery_unproven");
  const { required = [], waiting = [] } = input.recoveries ?? {};
  const evidence = (shown: typeof required) => ({
    untrustedEvidence: {
      warning: PAPERCLIP_UNTRUSTED_EVIDENCE_WARNING,
      recoveryOutcomes: JSON.parse(paperclipContinuationJson(shown)),
    },
  });
  const events = {
    ...(continuation.unresolvedInteractionIds?.length ? { unresolvedInteractionIds: continuation.unresolvedInteractionIds } : {}),
    ...(required.length ? evidence(required) : {}),
    ...(agentInstructionsUpdate ? { agentInstructionsUpdate } : {}),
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
    messages: (externalChat
      ? wake.commentIds.map((id) => delta.messages.find((message) => message.id === id)!)
      : delta.messages).map((message): DeltaMessage => {
      // Fork: a message that an earlier turn showed cut comes after messages that were written later.
      const note = shownCutNote(delta, message);
      return note ? { ...message, note } : message;
    }),
    ...(humanResponses.length ? { humanResponses } : {}),
    ...(Object.keys(taskChanges).length ? { taskChanges } : {}),
    ...(continues ? { livenessContinuation: Object.fromEntries(Object.entries(continues).filter(([, value]) => value !== null)) } : {}),
    ...(wake.blockerStall ? { stalledDependency: paperclipStalledDependencyLines(wake.blockerStall).join("\n") } : {}),
    ...(wake.childIssueSummaries.length ? { childResults: wake.childIssueSummaries } : {}),
    ...(wake.childIssueSummaryTruncated ? { childResultsTruncated: true } : {}),
    ...(wake.unresolvedBlockerIssueIds.length ? { unresolvedBlockerIssueIds: wake.unresolvedBlockerIssueIds } : {}),
    // The same reply-only scope the full wake prompt gives a dependency-blocked wake.
    ...(wake.dependencyBlockedInteraction ? { executionScope: "dependency-blocked interaction: respond or triage the human comment; do not treat blocker-dependent deliverable work as unblocked" } : {}),
    // Server-rendered "App context (untrusted)" from the task's MCP Apps widgets:
    // a resumed turn sees the current selection as well as the new comment.
    ...(typeof rawWake.mcpAppContext === "string" && rawWake.mcpAppContext.trim() ? { appContext: rawWake.mcpAppContext.trim() } : {}),
  };
  const earlierRead = wake.comments.filter((comment) => comment.readByEarlierTurn && comment.id
    && events.messages.some((message) => message.id === comment.id)).map((comment) => comment.id!);
  if (earlierRead.length > 0) Object.assign(events, { readByEarlierTurn: { messageIds: earlierRead, note: PAPERCLIP_EARLIER_READ_COMMENT_NOTE } });
  // Fork: messages that a cut or stopped turn of this conversation already carried.
  Object.assign(events, cutTurnNotes(delta, events.messages));
  // Wake comments this turn does not carry (cut from the wake's batch, or no longer found): the session reads them.
  const carried = new Set(events.messages.map((message) => message.id));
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
      ...(wake.reason === "issue_recovery_action_restored" ? { instruction: PAPERCLIP_RECOVERY_RESTORED_INSTRUCTION } : {}),
      ...(continuation?.trigger?.retriedReason ? { retriedReason: continuation.trigger.retriedReason } : {}) } });
  }
  // Fork: what only the full framing told before. Beside it nothing is cut or left out. A long description is not told here:
  // the session holds it. Its task would get the long form at every wake while its new messages are too much for one turn.
  const tellsMore = !!agentInstructionsUpdate || continues !== null || !!wake.blockerStall || wake.reason === "issue_recovery_action_restored" || required.length > 0;
  if (!framedWake && !events.messages.length && !humanResponses.length && !wake.childIssueSummaries.length && !Object.keys(taskChanges).length) return long("nothing_new");
  // Model-facing, as the full framing's history is: an agent comment's internal run id is hidden (a person's comment
  // shows only that it came from a run). A message from no run is sent as it is.
  const render = (messages: DeltaMessage[], shortened = 0, waiting: DeltaMessage[] = [], beside = {}) => {
    // Fork: what the turn does with new messages that don't fit in it together (boundDeltaMessages).
    const notes = [...(shortened ? [shortened === 1 ? "1 earlier message is shortened here; it follows whole."
      : `${shortened} earlier messages are shortened here; they follow whole.`] : []), ...(waiting.length ? [waitingNote(waiting)] : [])];
    return JSON.stringify({ ...events, ...beside, messages: messages.map((message) =>
      message.createdByRunId == null ? message : withoutModelHiddenRunIds(message)),
      ...(notes.length ? { messagesNote: notes.join(" ") } : {}),
      // What the turn says of its messages is said of those it carries.
      ...(waiting.length ? { messagesWaiting: waiting.length, sentInCutTurn: undefined, sentInStoppedTurn: undefined, ...cutTurnNotes(delta, messages) } : {}) });
  };
  // Pack settled-but-unseen entries only after fixing the rest of the turn,
  // including any message cuts. They can never displace news or force a long
  // prompt. Record only the entries in the final text, not the attempts.
  const finish = (prompt: string) => {
    const shown = [...required];
    if (waiting.length) {
      const base = JSON.parse(prompt);
      for (const entry of waiting) {
        const candidate = JSON.stringify({ ...base, ...evidence([...shown, entry]) });
        if (commandBytes(candidate) > NATIVE_CONTINUATION_PROMPT_MAX_BYTES) continue;
        prompt = candidate;
        shown.push(entry);
      }
    }
    input.onRecoveries?.(shown);
    return prompt;
  };
  const compact = render(events.messages);
  // One turn travels in a ~510 KiB PRP command. A delta too large for it uses
  // the bootstrap prompt instead, whose continuation history is bounded. The
  // delta is serialized twice more (model envelope, then the PRP command), and
  // each layer escapes quotes and backslashes again, so measure that form.
  if (commandBytes(compact) <= NATIVE_CONTINUATION_PROMPT_MAX_BYTES) {
    // Fork: what the full framing also says of the wake: the names, titles and statuses of the tasks that this one waits for,
    // and that the task is checked out already. Both give way in a turn that a long message fills: it comes whole without them.
    // That holds for a turn with nothing but messages. One that names a change says all of it, or is the full framing.
    const said = render(events.messages, 0, [], {
      ...(wake.unresolvedBlockerSummaries.length ? { unresolvedBlockers: wake.unresolvedBlockerSummaries.map(paperclipBlockerLabel) } : {}),
      ...(wake.checkedOutByHarness && !externalChat ? { checkout: PAPERCLIP_HARNESS_CHECKOUT_LINE } : {}),
    });
    if (commandBytes(said) <= NATIVE_CONTINUATION_PROMPT_MAX_BYTES) return finish(said);
    return tellsMore ? long("too_large") : finish(compact);
  }
  // Fork: when the conversation knows of everything else, the long form would only tell it the same history again, and
  // cut these same messages. The short turn cuts them instead. A delta that still holds history it was never told of
  // (an older server's receipt) takes the long form, once.
  if (!delta.historyAccounted || externalChat || tellsMore) return long(externalChat || tellsMore ? "too_large" : "history_not_accounted");
  const owedWhole = messagesOwedWhole(continuation!);
  const bounded = boundDeltaMessages(events.messages, { render, wakeCommentIds: new Set(wake.commentIds),
    requestIds: new Set([...(continuation?.originCommentIds ?? []), ...(continuation?.objectiveSource?.kind === "comment" ? [continuation.objectiveSource.id] : [])]),
    makesRoom: (message) => isPersonMessage(message) || !!continuation?.originCommentIds?.includes(message.id),
    followsWhole: (message) => owedWhole(message) && fitsShortTurn(message), issueId: continuation?.issueId ?? wake.issue?.id ?? "" });
  return bounded ? finish(bounded) : long("too_large");
}
