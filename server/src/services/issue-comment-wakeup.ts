import type { Db, issues } from "@paperclipai/db";
import { refusedTextStandsForAgents } from "./native-runtime/refused-conversation.fork.js";

// Fork: no agent's comment starts a refused conversation again, whoever holds the task now and why: that hold can change, and the
// refused text still stands in the conversation. A person's comment does, and so does an agent's after a turn that worked or for another model.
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
