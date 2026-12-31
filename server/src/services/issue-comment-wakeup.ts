import { activityLog, type Db, type issues } from "@paperclipai/db";
import { and, desc, eq, sql } from "drizzle-orm";
import { refusedTextStandsForAgents } from "./native-runtime/refused-conversation.fork.js";

// Fork: no agent's comment starts a refused conversation again, whoever holds the task now and why: that hold can change, and the
// refused text still stands. A person's comment does, and so does an agent's after a turn that worked or for another model.
export async function policyRefusalBlocksAgentComment(db: unknown, issue: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "lastStatusDecisionId" | "assigneeAgentId" | "conversationAgentId"> & Partial<Pick<typeof issues.$inferSelect, "assigneeAdapterOverrides">>) {
  // A task without a status decision has had no refused turn.
  if (issue.status === "todo" || issue.status === "in_progress" || !issue.lastStatusDecisionId) return false;
  return refusedTextStandsForAgents(db as Db, issue);
}

// Attribute only an actual cancellation of this task. Don't quote the private text in the activity.
export async function describeTaskCancellation(db: Db, task: Pick<typeof issues.$inferSelect, "id" | "companyId" | "cancelledAt">) {
  if (!task.cancelledAt) return;
  const [event] = await db.select({ type: activityLog.actorType, id: activityLog.actorId }).from(activityLog)
    .where(and(eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, task.id),
      sql`(${activityLog.action} = 'issue.cancelled' or (${activityLog.action} = 'issue.updated'
        and ${activityLog.details}->>'status' = 'cancelled'
        and ${activityLog.details}->>'previousStatus' is distinct from 'cancelled'))`,
      sql`${activityLog.createdAt} >= ${task.cancelledAt.toISOString()}::timestamptz - interval '1 second'`))
    .orderBy(desc(activityLog.createdAt)).limit(1);
  if (event) return `The task was cancelled by ${event.type} ${event.id}.`;
}

export function closedTaskNoteDelivery(status: "done" | "cancelled", canResume: boolean, cancellation?: string) {
  const next = status === "cancelled" ? "Ask the task's human owner or another authorized board user to restore it if work should continue."
    : canResume ? "Only if the owner must act or answer: if authorized, send a follow-up with resume: true to reopen the task, or ask the task owner."
    : "Ask the task owner to reopen it if work should continue.";
  return { woken: false, reason: `issue_${status}`,
    message: cancellation ? `Saved as a note, not delivered: nobody was woken. ${cancellation} ${next}`
      : `Saved as a note. The task is ${status}, so nobody was woken. ${next}` };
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
