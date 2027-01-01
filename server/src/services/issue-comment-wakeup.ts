import { and, desc, eq, sql } from "drizzle-orm";
import { activityLog, type Db, type issues } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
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

// Read the cancellation, not the latest edit or the author of the note. A tree
// cancellation records the affected tasks on the root's activity instead.
async function cancellationEvent(db: Pick<Db, "select">, issue: Pick<typeof issues.$inferSelect, "id" | "companyId">) {
  const details = activityLog.details;
  const [event] = await db.select({ type: activityLog.actorType, id: activityLog.actorId, at: activityLog.createdAt })
    .from(activityLog).where(and(
      eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"),
      sql`((${activityLog.entityId} = ${issue.id} and (
        ${activityLog.action} = 'issue.cancelled' or
        (${activityLog.action} = 'issue.updated' and
          coalesce(${details} #>> '{changes,status,to}', ${details}->>'toStatus', ${details}->>'status', ${details} #>> '{patch,status}') = 'cancelled' and
          coalesce(${details} #>> '{changes,status,from}', ${details}->>'fromStatus', ${details} #>> '{_previous,status}') is distinct from 'cancelled')
      )) or (${activityLog.action} = 'issue.tree_cancel_status_updated' and ${details}->'cancelledIssueIds' ? ${issue.id}))`,
    )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  return event;
}

export async function describeTaskCancellation(db: Pick<Db, "select">,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "cancelledAt">) {
  // The note is already committed. Missing history must not invite a duplicate write.
  const event = await cancellationEvent(db, issue).catch(err => {
    logger.warn({ err, issueId: issue.id }, "could not read task cancellation for comment receipt");
    return null;
  });
  const by = event ? `${event.type} ${event.id}` : "an unknown actor";
  const at = issue.cancelledAt ?? event?.at;
  return `The task was cancelled by ${by} at ${at ? at.toISOString() : "an unknown time"}.`;
}

// Only the receipt can time out. The wake decision must still run to completion.
export async function waitForClosedTaskNote(status: Promise<string | null>, cancellation?: Promise<string>) {
  let timer!: ReturnType<typeof setTimeout>;
  try {
    return await Promise.race([
      Promise.all([status, cancellation]),
      new Promise<null>(resolve => {
        timer = setTimeout(() => resolve(null), 2_000);
      }),
    ]);
  } catch (err) {
    logger.warn({ err }, "could not prepare closed task note receipt");
    return null;
  } finally {
    clearTimeout(timer);
  }
}

// Fork: the sender needs to distinguish a saved note from a request delivered to the assignee.
// Return this on the write only; a later read cannot reconstruct the wake decision.
export function withClosedTaskNoteReceipt<T>(comment: T, status: string | null, canResume: boolean, cancellation?: string) {
  if (status !== "done" && status !== "cancelled") return comment;
  const next = status === "cancelled" ? "Ask the task's human owner or another authorized board user to restore it if work should continue."
    : canResume ? "Only if the owner must act or answer: if authorized, send a follow-up with resume: true to reopen the task, or ask the task owner."
    : "Ask the task owner to reopen it if work should continue.";
  // First, because a long tool result is cut at its end.
  return { delivery: { woken: false, reason: `issue_${status}`,
    message: cancellation ? `Saved as a note, not delivered: nobody was woken. ${cancellation} ${next}`
      : `Saved as a note. The task is ${status}, so nobody was woken. ${next}` }, ...comment };
}
