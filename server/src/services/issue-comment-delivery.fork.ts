import { and, eq, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, type Db } from "@paperclipai/db";

type CommentRef = { companyId: string; issueId: string; commentId: string };

/** Whether any wake of this task, in any state, names the comment: as its own, or among the comments it carries. */
export async function commentWakeRecorded(db: Pick<Db, "select">, input: CommentRef): Promise<boolean> {
  const rows = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload}::text like ${`%${input.commentId}%`}`,
  )).limit(1);
  return rows.length > 0;
}

/**
 * Whether an agent's comment has reached whom it wakes, so that a repeat of its request wakes nobody again. A wake names
 * the comment. What reaches the agent without such a wake is written on the comment's activity as `commentDelivery`:
 * steering a running goal, or the wake of a new assignee or review stage that stands in for it.
 */
export async function commentDelivered(db: Pick<Db, "select">, input: CommentRef): Promise<boolean> {
  if (await commentWakeRecorded(db, input)) return true;
  const carried = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
    eq(activityLog.action, "issue.comment_added"), sql`${activityLog.details}->>'commentId' = ${input.commentId}`,
    sql`${activityLog.details}->>'commentDelivery' is not null`,
  )).limit(1);
  return carried.length > 0;
}
