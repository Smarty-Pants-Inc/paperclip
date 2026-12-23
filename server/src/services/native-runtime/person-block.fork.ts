import { and, eq, sql } from "drizzle-orm";
import { activityLog, type Db, type heartbeatRuns, type issues } from "@paperclipai/db";

/** Saved with a person's block, in the same transaction (issues.ts `update`), and tied to that block by its time. */
export const PERSON_BLOCKED_ACTION = "issue.blocked_by_person";

/** The decision's reason when a run ends on a task that a person blocked while the run worked. */
export const PERSON_BLOCK_PRESERVED_REASON = "person_block_preserved";

/**
 * The task's current block is a person's, set since this run started. Every new block has a new time, so a block that
 * the server set later does not match the person's row and still yields to the run.
 */
export async function personBlockedTaskDuringRun(
  db: Pick<Db, "select">,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "startedAt" | "createdAt">,
): Promise<boolean> {
  if (issue.status !== "blocked" || !issue.blockedTransitionAt || issue.blockedTransitionAt < (run.startedAt ?? run.createdAt)) return false;
  const [mark] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), eq(activityLog.action, PERSON_BLOCKED_ACTION),
    sql`${activityLog.details}->>'blockedAt' = ${issue.blockedTransitionAt.toISOString()}`)).limit(1);
  return Boolean(mark);
}
