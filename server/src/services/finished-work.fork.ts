import { and, desc, eq, gte, isNull, notInArray, or, sql, type SQL } from "drizzle-orm";
import { alias, union } from "drizzle-orm/pg-core";
import { chatTaskHandoffs, issueInboxArchives, issueReadStates, issues, type Db } from "@paperclipai/db";
import { humanCreatedIssueCondition } from "./issue-participation.js";

/** The answer of GET …/attention/finished; the page's side is FinishedTask in ui/src/api/attention.ts. */
export interface FinishedTask {
  id: string; identifier: string | null; title: string; finishedAt: string; agentId: string | null; projectId: string | null;
}

/** Work that finished before this feature came in stays out, or a person's first look would be a pile of old tasks. */
const SINCE = new Date(process.env.PAPERCLIP_FINISHED_WORK_SINCE ?? "2027-01-04T05:00:00Z");
const LIMIT = 100;

/**
 * Fork: finished tasks that this person asked for and has not looked at since. Asked for means: they made the task, or
 * it was made in their own chat with an agent. Nothing is stored for it. Opening or archiving the task takes it out, and
 * finishing it again brings it back. A task the person finishes themselves never shows: Paperclip archives it for them.
 */
export async function finishedWork(db: Db, companyId: string, userId: string, readCondition: SQL): Promise<FinishedTask[]> {
  const chat = alias(issues, "asking_chat");
  const made = () => db.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.createdByUserId, userId), humanCreatedIssueCondition()));
  const fromChat = () => db.select({ id: chatTaskHandoffs.taskId }).from(chatTaskHandoffs)
    .innerJoin(chat, and(eq(chat.id, chatTaskHandoffs.conversationId), eq(chat.companyId, companyId)))
    .where(and(eq(chatTaskHandoffs.companyId, companyId), eq(chat.conversationUserId, userId)));
  const asked = union(made(), fromChat()).as("asked");
  const rows = await db.select({
    id: issues.id, identifier: issues.identifier, title: issues.title, finishedAt: issues.completedAt,
    agentId: issues.assigneeAgentId, projectId: issues.projectId,
  }).from(asked).innerJoin(issues, eq(issues.id, asked.id))
    .leftJoin(issueReadStates, and(eq(issueReadStates.companyId, companyId), eq(issueReadStates.issueId, issues.id), eq(issueReadStates.userId, userId)))
    .leftJoin(issueInboxArchives, and(eq(issueInboxArchives.companyId, companyId), eq(issueInboxArchives.issueId, issues.id), eq(issueInboxArchives.userId, userId)))
    .where(and(
      eq(issues.companyId, companyId), eq(issues.status, "done"), gte(issues.completedAt, SINCE),
      isNull(issues.hiddenAt), isNull(issues.conversationAgentId), readCondition,
      // A piece of a task they asked for is told by that task, unless they made the piece themselves.
      or(eq(issues.createdByUserId, userId), isNull(issues.parentId), and(notInArray(issues.parentId, made()), notInArray(issues.parentId, fromChat()))),
      sql`coalesce(${issueReadStates.lastReadAt}, '-infinity') < ${issues.completedAt}`,
      sql`coalesce(${issueInboxArchives.archivedAt}, '-infinity') < ${issues.completedAt}`,
    )).orderBy(desc(issues.completedAt), desc(issues.id)).limit(LIMIT);
  return rows.map(row => ({ ...row, finishedAt: row.finishedAt!.toISOString() }));
}
