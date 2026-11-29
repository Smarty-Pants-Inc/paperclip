import type { TaskChatItem, TaskChatMessageItem } from "./task-chat-model";
import { isTerminalRunStatus } from "./transcript-adapter";

/** Whitespace and invisible lifecycle deltas must not reveal an empty reply. */
export function hasVisibleReplyText(text: string | null | undefined): boolean {
  return Boolean(text?.replace(/[\s\p{Default_Ignorable_Code_Point}]/gu, ""));
}

/** Presentation metadata only. Never use this predicate to filter the transcript,
 * saved comments, cards, resources, diagnostics, or human messages. */
export function hasReplyContent(items: readonly TaskChatItem[]): boolean {
  return items.some((item) => {
    switch (item.kind) {
      case "message": return item.author === "agent" && hasVisibleReplyText(item.text);
      case "thinking": return item.lines.some(hasVisibleReplyText);
      case "tool": return true;
      case "activity_phase": return hasReplyContent([
        ...(item.interstitial ? [item.interstitial] : []), ...item.items,
      ]);
      case "turn": return hasReplyContent([
        ...(item.finalResponse ? [item.finalResponse] : []), ...item.items,
      ]);
      default: return false;
    }
  });
}

/** Compact reply-footer duration; the pinned clock keeps its existing format. */
function footerDuration(ms: number | null | undefined): string | null {
  if (ms == null || !Number.isFinite(ms)) return null;
  const seconds = Math.max(0, Math.floor(ms / 1_000));
  const hours = Math.floor(seconds / 3_600);
  const minutes = Math.floor(seconds % 3_600 / 60);
  return hours ? `${hours}h ${minutes}m` : minutes
    ? `${minutes}m${seconds % 60 ? ` ${seconds % 60}s` : ""}` : `${seconds}s`;
}

export interface ReplyPresentationInput {
  items: readonly TaskChatItem[];
  /** Use the renderer's already-selected/latching final, never reselect it here. */
  finalResponse?: TaskChatMessageItem | null;
  status: string;
  personStopped?: boolean;
  startedAtMs?: number | null;
  finishedAtMs?: number | null;
  /** Saved turns may only carry a duration string. */
  durationLabel?: string | null;
  /** Existing wording, supplied only for an accepted wait on a person.
   * Queue, workspace, and provider holds are NOT reply end states. */
  waitingForPersonLabel?: string | null;
  failureLabel?: string | null;
  /** Existing retry permission. This helper never grants retry authority. */
  retryAvailable?: boolean;
}

/** One decision for live/native and saved/legacy reply chrome. No wall clock,
 * transcript mutation, final-response selection, or execution authority here. */
export function replyPresentation({
  items, finalResponse, status, personStopped = false, startedAtMs, finishedAtMs,
  durationLabel, waitingForPersonLabel, failureLabel, retryAvailable = false,
}: ReplyPresentationInput) {
  const hasContent = hasReplyContent(items) || Boolean(
    finalResponse && hasVisibleReplyText(finalResponse.text),
  );
  const terminal = isTerminalRunStatus(status);
  const failed = terminal && status !== "succeeded" && !personStopped;
  // A missing timestamp stays unknown: mounting history cannot increase duration.
  const duration = durationLabel ?? footerDuration(
    startedAtMs != null && finishedAtMs != null ? finishedAtMs - startedAtMs : null,
  );
  const waiting = hasVisibleReplyText(waitingForPersonLabel);
  const footerLabel = waiting ? waitingForPersonLabel! : !terminal ? null
    : failed ? failureLabel ?? `Couldn't finish${duration ? ` after ${duration}` : ""}`
    : personStopped ? `Stopped${duration ? ` after ${duration}` : ""}`
    : `Worked${duration ? ` for ${duration}` : ""}`;
  return {
    hasContent,
    // Terminal empty turns still leave an identity and end state, exactly once.
    showHeader: hasContent || terminal || waiting,
    footerLabel,
    showFooter: footerLabel != null,
    showCopy: hasVisibleReplyText(finalResponse?.text),
    showRetry: failed && !waiting && retryAvailable,
  };
}
