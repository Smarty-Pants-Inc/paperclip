import { and, eq, gte, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";

/**
 * Fork: this run is one of the task's. The task's runs are looked up first, each way a run can name its task over that way's own
 * index, and everything else is asked of those runs only. Written as one condition with "or", the planner can instead walk all runs
 * of the company by date and open each saved context until one fits, which never comes on a task that has none.
 * `since`: only runs created then or later.
 */
export function runOfTaskSql(companyId: string, issueId: string, since?: Date): SQL {
  const named = (task: SQL | undefined) => sql`select ${heartbeatRuns.id} from ${heartbeatRuns} where ${and(eq(heartbeatRuns.companyId, companyId), task,
    since ? gte(heartbeatRuns.createdAt, since) : undefined)}`;
  return sql`${heartbeatRuns.id} = any(array(${named(eq(heartbeatRuns.nativeIssueId, issueId))} union ${named(eq(heartbeatRuns.issueId, issueId))}
    union ${named(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)}))`;
}
