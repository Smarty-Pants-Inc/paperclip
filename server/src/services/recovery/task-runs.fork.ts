import { and, eq, gte, sql, type SQL } from "drizzle-orm";
import { companies, heartbeatRuns } from "@paperclipai/db";

/**
 * Fork: collect the matching run IDs first. A run can name a task in either column or in its saved context.
 * A single OR lets the planner scan the company's runs by date and open each context, even for a task with no runs.
 * `since` includes runs created at the cutoff.
 */
export function runOfTaskSql(companyId: string, issueId: string, since?: Date): SQL {
  const named = (task: SQL | undefined) => sql`select ${heartbeatRuns.id} from ${heartbeatRuns} where ${and(eq(heartbeatRuns.companyId, companyId), task,
    since ? gte(heartbeatRuns.createdAt, since) : undefined)}`;
  // The context index stores the task key. PostgreSQL underprices opening large contexts to filter by that key,
  // so it can prefer a scan by company or date. Favor the context index even with stale or missing statistics:
  // - Supply the company list and equal range bounds at execution, so the estimate does not depend on key frequencies.
  // - Adding zero keeps the date cutoff as a filter rather than a reason to scan a date index.
  // - The foreign key guarantees the company exists. Pricing that lookup per candidate favors reading fewer rows.
  // This is a cost estimate, not a hint. PostgreSQL can still scan a small table, or one analyzed by hand
  // while its first runs were still being added.
  const company = sql`any(array(select ${companyId}::uuid))`, key = sql`(select ${issueId}::text)`;
  const inContext = and(
    sql`${heartbeatRuns.companyId} = ${company}`,
    since ? sql`${heartbeatRuns.createdAt} + interval '0' >= ${since.toISOString()}::timestamptz` : undefined,
    // The context can name a third task. Only omit rows already found for *this* task.
    sql`${heartbeatRuns.nativeIssueId} is distinct from ${issueId}`,
    sql`${heartbeatRuns.issueId} is distinct from ${issueId}`,
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' between ${key} and ${key}`,
    sql`(select ${companies.id} from ${companies} where ${companies.id} = ${heartbeatRuns.companyId}) = ${companyId}`,
  );
  return sql`${heartbeatRuns.id} = any(array(${named(eq(heartbeatRuns.nativeIssueId, issueId))} union ${named(eq(heartbeatRuns.issueId, issueId))}
    union select ${heartbeatRuns.id} from ${heartbeatRuns} where ${inContext}))`;
}
