export function shouldWakeAssigneeForIssueComment(input: {
  selfComment: boolean;
  resumeRequested: boolean;
  commentCreatedByRunId?: string | null;
  issueAtCommentStart: {
    checkoutRunId?: string | null;
    executionRunId?: string | null;
  };
  reopened: boolean;
  currentStatus: string | null | undefined;
}) {
  const sourceRunId = input.commentCreatedByRunId;
  const commentIsFromCurrentIssueRun = Boolean(
    sourceRunId &&
    (sourceRunId === input.issueAtCommentStart.checkoutRunId ||
      sourceRunId === input.issueAtCommentStart.executionRunId),
  );
  if (
    input.selfComment &&
    (!input.resumeRequested || commentIsFromCurrentIssueRun)
  ) {
    return false;
  }
  return (
    input.reopened ||
    (input.currentStatus !== "done" && input.currentStatus !== "cancelled")
  );
}

// Fork: the sender needs to distinguish a saved note from a request delivered to the assignee.
// Return this on the write only; a later read cannot reconstruct the wake decision.
export function withClosedTaskNoteReceipt<T>(comment: T, status: string | null, canResume: boolean) {
  if (status !== "done" && status !== "cancelled") return comment;
  const next = status === "cancelled" ? "Ask the task owner to restore it if work should continue."
    : canResume ? "Only if the owner must act or answer: if authorized, send a follow-up with resume: true to reopen the task, or ask the task owner."
    : "Ask the task owner to reopen it if work should continue.";
  // First, because a long tool result is cut at its end.
  return { delivery: { woken: false, reason: `issue_${status}`,
    message: `Saved as a note. The task is ${status}, so nobody was woken. ${next}` }, ...comment };
}
