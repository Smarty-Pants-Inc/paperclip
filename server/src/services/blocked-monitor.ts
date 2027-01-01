import { agents, companies, heartbeatRuns, projects } from "@paperclipai/db";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME, type Issue } from "@paperclipai/shared";
import { sql } from "drizzle-orm";
import { activePauseHoldGateSql } from "./issue-tree-control.js";
import { preDispatchResourceWaitSql } from "./pre-dispatch-execution-evidence.js";

/** A pre-dispatch wait moved the booking from the task to this retry.
 * Pause may retain it, but never a started/leased run or a person's Stop.
 * This only parks work; the normal promotion gate still checks the receipt. */
export function pendingBlockedMonitorRetrySql() {
  return sql`(heartbeat_runs.status = 'scheduled_retry' and heartbeat_runs.started_at is null
    and heartbeat_runs.controller_boot_id is null and heartbeat_runs.controller_lease_expires_at is null
    and heartbeat_runs.process_pid is null and heartbeat_runs.execution_stage is null
    and heartbeat_runs.context_snapshot->>'monitorWakeupRequestId' is not null
    and not (coalesce(heartbeat_runs.result_json, '{}'::jsonb) ?| array['startupCancellation','personStop','cancellation'])
    and not exists (select from environment_leases l where l.company_id = heartbeat_runs.company_id and l.heartbeat_run_id = heartbeat_runs.id)
    and exists (select from heartbeat_runs r join issues i on i.id = r.issue_id and i.company_id = r.company_id
      where r.id = heartbeat_runs.retry_of_run_id and r.agent_id = heartbeat_runs.agent_id
        and r.company_id = heartbeat_runs.company_id and r.issue_id = heartbeat_runs.issue_id
        and i.status = 'blocked' and i.execution_run_id = heartbeat_runs.id
        and i.assignee_agent_id = r.agent_id and i.assignee_user_id is null
        and r.context_snapshot->>'monitorWakeupRequestId' = heartbeat_runs.context_snapshot->>'monitorWakeupRequestId'
        and ${preDispatchResourceWaitSql("r")}
        and r.result_json->'cancellation' @> '{"expected":true,"source":"control_plane","initiator":{"type":"system"}}'::jsonb
        and r.result_json->'personStop' is null))`;
}

/** Exclude parked retries from the deadline as well as the due scan. */
export function pausedBlockedMonitorRetrySql() {
  return sql`(${pendingBlockedMonitorRetrySql()} and (
    exists (select from agents a where a.id = heartbeat_runs.agent_id and a.company_id = heartbeat_runs.company_id and a.status = 'paused')
    or exists (${activePauseHoldGateSql(sql`heartbeat_runs.company_id`, sql`heartbeat_runs.issue_id`)})))`;
}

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
