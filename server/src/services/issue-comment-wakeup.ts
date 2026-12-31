import type { Db, issues } from "@paperclipai/db";
import { refusedTextStandsForAgents } from "./native-runtime/refused-conversation.fork.js";

// Fork: no agent's comment starts a refused conversation again, whoever holds the task now and why: that hold can change, and the
// refused text still stands. A person's comment does, and so does an agent's after a turn that worked or for another model.
export async function policyRefusalBlocksAgentComment(db: unknown, issue: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "lastStatusDecisionId" | "assigneeAgentId" | "conversationAgentId"> & Partial<Pick<typeof issues.$inferSelect, "assigneeAdapterOverrides">>) {
  // A task without a status decision has had no refused turn.
  if (issue.status === "todo" || issue.status === "in_progress" || !issue.lastStatusDecisionId) return false;
  return refusedTextStandsForAgents(db as Db, issue);
}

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
    : canResume ? "If authorized, send a follow-up with resume: true to reopen the task, or ask the task owner."
    : "Ask the task owner to reopen it if work should continue.";
  return { ...comment, delivery: { woken: false, reason: `issue_${status}`,
    message: `Saved as a note. The task is ${status}, so nobody was woken. ${next}` } };
}
