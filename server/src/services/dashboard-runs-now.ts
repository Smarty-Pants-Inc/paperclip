// Fork: the runs going now and waiting, for the dashboard. They are counted from run rows and never from agent
// statuses, inside one company only, although the limit is for the whole server. A run can belong to no task
// (a heartbeat that nothing assigned): it counts as a run going now, never as a task.
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { DashboardSummary } from "@paperclipai/shared";
import { retryIdempotentDatabaseOperation } from "../database-retry.js";
import { serverRunLimit } from "./heartbeat/server-run-limit.js";

export async function dashboardRunsNow(db: Db, companyId: string): Promise<NonNullable<DashboardSummary["runs"]>> {
  // The same places a run can name its task as elsewhere: the run's own columns, then its wake context.
  const onTask = sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.nativeIssueId}::text,
    nullif(${heartbeatRuns.contextSnapshot} ->> 'issueId', ''), nullif(${heartbeatRuns.contextSnapshot} ->> 'taskId', '')) is not null`;
  const [counts] = await retryIdempotentDatabaseOperation(() => db
    .select({
      running: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'running')::int`,
      runningOnTasks: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'running' and ${onTask})::int`,
      agentsRunning: sql<number>`count(distinct ${heartbeatRuns.agentId}) filter (where ${heartbeatRuns.status} = 'running')::int`,
      waiting: sql<number>`count(*) filter (where ${heartbeatRuns.status} = 'queued' and ${onTask})::int`,
    })
    .from(heartbeatRuns)
    // The status list is a literal so that the partial index on live runs serves it.
    .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.status} in ('queued', 'running')`)));
  return { ...counts!, limit: serverRunLimit() };
}
