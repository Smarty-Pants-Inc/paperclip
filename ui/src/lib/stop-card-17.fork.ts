import { readProviderFailure, type IssueStatus, type TaskInterruptionPresentation } from "@paperclipai/shared";

/** FORK, BUILD 17 ONLY. THIS FILE MUST NOT GO INTO BUILD 18: there Retry keeps the conversation, and these words would be wrong.
 * What the page says after a stop, where the server's own sentence is wrong on build 17. The one place to change the words. */
export const WAIT_BEFORE_WRITING = "Your agent is starting again by itself. Please wait for that before you write.";
export const WRITE_INSTEAD = "Please don't press Retry. Write a message instead, and say briefly what it's about. Your agent starts a new conversation; the old one stays saved.";
export const WRITE_TO_GO_ON = "Your agent can't go on by itself. Write a message, and say briefly what it's about. Your agent starts a new conversation; the old one stays saved.";
export const DECLINED = "The AI provider declined this request, so it isn't sent again. You can write about something else; this conversation is kept.";

/** wait: stands above the message box (WaitBeforeWriting17), not on the card. */
export type StopCard = { kind: "wait" | "retry" | "no retry"; words: string; /** The server doesn't take a Retry yet: the button is grey. */ notYet?: boolean };

export function stopCard17({ taskStatus, presentation, errorCode, resultJson }: { taskStatus?: IssueStatus | string; presentation?: TaskInterruptionPresentation | null; errorCode?: string | null; resultJson?: Record<string, unknown> | null }): StopCard | null {
  if (presentation?.responsibility !== "system") return null;
  const { state, canRetry } = presentation;
  // A refusal comes first: after two of them the server hands the task over with the same sentence as after two broken turns.
  if (state === "failed" && (presentation.providerFailure ?? readProviderFailure(resultJson?.providerFailure))?.providerCode === "provider_policy_refusal")
    return { kind: "no retry", words: DECLINED };
  const openingFell = errorCode === "native_provider_process_crashed";
  // The opening has just fallen, or the server's own restart is on record. A message written now begins a new conversation, and in a
  // chat it can take the place of the one that fell. The server offers a Retry too in most of these 15 seconds, as when it has given
  // up: only the task's status tells the two apart. While the sandbox's stop stays unconfirmed (retry_scheduled) nothing is promised.
  if (openingFell && taskStatus === "in_progress") return ["working", "failed"].includes(state) ? { kind: "wait", words: WAIT_BEFORE_WRITING } : null;
  // The server has given up. A Retry of a task isn't answered here, and elsewhere it begins a new conversation, as a message does.
  // Blocked says so at once; the rest of the answer follows a second later, and the page hears of that only at its next look.
  const openingEnded = openingFell || errorCode === "native_checkpoint_resume_refused";
  if (openingEnded && taskStatus === "blocked" && ["working", "failed"].includes(state) && !presentation.setupFailure) return { kind: "retry", words: WRITE_INSTEAD, notYet: !canRetry };
  if (state === "failed" && canRetry && !presentation.setupFailure && (openingEnded || errorCode === "native_continuation_requires_reconciliation"))
    return { kind: "retry", words: WRITE_INSTEAD };
  // The next try in an hour meets the same refusal again.
  if (state === "retry_scheduled" && presentation.retryScheduledReason === "hourly_backoff" && errorCode === "native_continuation_requires_reconciliation")
    return { kind: "no retry", words: WRITE_TO_GO_ON };
  return null;
}
