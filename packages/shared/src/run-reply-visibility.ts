/**
 * A run's reply on a task thread: an agent comment that the run wrote and that
 * the thread draws. The server's progress classification and the thread use
 * this one definition, so they cannot disagree about which reply is the last.
 */
export const RUN_REPLY_HIDDEN_PRESENTATION_KINDS = ["system_notice"] as const;

export interface RunReplyVisibilityComment {
  authorType?: string | null;
  deletedAt?: unknown;
  presentation?: { kind?: unknown } | null;
}

export function isVisibleRunReplyComment(comment: RunReplyVisibilityComment): boolean {
  if (comment.deletedAt || comment.authorType !== "agent") return false;
  const kind = comment.presentation?.kind;
  return !(RUN_REPLY_HIDDEN_PRESENTATION_KINDS as readonly unknown[]).includes(kind);
}
