import { agents, companies, heartbeatRuns, projects } from "@paperclipai/db";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME, type Issue } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { activePauseHoldGateSql } from "./issue-tree-control.js";

/** Hold a booked check, rather than sending a wake that admission would drop.
 * Used at deadline discovery, claim and on the task page. Qualify outer fields
 * explicitly: Drizzle drops their table qualifier in UPDATE predicates. */
export function blockedMonitorHoldSql() {
  const company = sql`"issues"."company_id"`;
  const id = sql`"issues"."id"`;
  return sql<Issue["monitorHold"]>`case
    when "issues"."status" <> 'blocked' then null
    when "issues"."execution_policy"#>>'{monitor,serviceName}' = ${PROVIDER_QUOTA_MONITOR_SERVICE_NAME} then 'quota'
    when exists (select from ${companies} c where c.id = ${company} and c.pause_reason = 'emergency_stop') then 'emergency_stop'
    when exists (select from ${companies} c where c.id = ${company} and c.status <> 'active') then 'company'
    when exists (${activePauseHoldGateSql(company, id)}) then 'task'
    when exists (select from ${agents} a where a.company_id = ${company}
      and a.id = "issues"."assignee_agent_id" and a.status = 'paused') then 'agent'
    when exists (select from ${projects} p where p.company_id = ${company}
      and p.id = "issues"."project_id" and p.paused_at is not null) then 'project'
    when (select r.result_json->'personStop' is not null from ${heartbeatRuns} r
      where r.company_id = ${company} and (r.issue_id = ${id} or r.native_issue_id = ${id}
        or r.context_snapshot->>'issueId' = ${id}::text)
      order by r.created_at desc, r.id desc limit 1) then 'stopped'
    else null end`;
}
