import { and, desc, eq, gte, sql } from "drizzle-orm";
import { activityLog, type Db, type heartbeatRuns, type issues } from "@paperclipai/db";

/** The decision's reason when a run ends on a task that a person blocked while the run worked. */
export const PERSON_BLOCK_PRESERVED_REASON = "person_block_preserved";

/**
 * The task is blocked, and the last status change since this run started is a person's. Agents cannot make that
 * change under a live run, and the server's own blocks are logged as the system's, so those still yield to the run.
 */
export async function personBlockedTaskDuringRun(
  db: Pick<Db, "select">,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "startedAt" | "createdAt">,
): Promise<boolean> {
  if (issue.status !== "blocked") return false;
  const [last] = await db.select({ actorType: activityLog.actorType,
    to: sql<string | null>`coalesce(${activityLog.details} #>> '{changes,status,to}', ${activityLog.details}->>'status')` })
    .from(activityLog).where(and(eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, issue.id), eq(activityLog.action, "issue.updated"),
      gte(activityLog.createdAt, run.startedAt ?? run.createdAt),
      sql`${activityLog.details} #>> '{_previous,status}' is not null`))
    .orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  return last?.actorType === "user" && last.to === "blocked";
}
