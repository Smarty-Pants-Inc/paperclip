import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import { and, asc, eq, gte, sql } from "drizzle-orm";
import { maxConcurrentRunsSql } from "./timer-policy.js";

// The server line for the fork's server-wide run limit (PAPERCLIP_SERVER_MAX_RUNNING_RUNS).
// Every company shares one pool of run slots, and dispatch runs one pass per agent, so
// nothing else decides which waiting run a freed slot goes to. The line does: the company
// running the fewest runs goes first, and between equal counts the longest-waiting run.
// Inside one agent, the agent's own dispatch order still picks which of its runs starts.

const NOT_READY_AGENT_STATUSES = sql`('paused', 'terminated', 'pending_approval')`;

/** Runs running on the server, counted up to `limit`, in the same shape as the admission check. */
export async function readServerRunningCount(db: Pick<Db, "execute">, limit: number): Promise<number> {
  const [row] = await db.execute<{ running: number }>(sql`select count(*)::int as running from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
      limit ${limit}::bigint
    ) as company_running limit ${limit}::bigint
  ) as server_running`);
  return Number(row.running);
}

/**
 * How many waiting runs of OTHER companies stand ahead of `run` in the server line, counted
 * up to `free`. A waiting run is one its agent could start now (the queued-run watchdog's
 * test: an active company, a ready agent, no live run on the task), at most as many per agent
 * as the agent has room under its own limit. A company's j-th waiting run (oldest first,
 * from 0) stands where that company would be after j more starts: it is ahead when (the
 * company's running count + j, its queued time) is lower than (the claimant company's
 * running count, the claimant's queued time). Times are compared in SQL, so nothing is rounded.
 */
export async function countRunsAheadInServerLine(db: Pick<Db, "execute">,
  run: { id: string; companyId: string }, free: number): Promise<number> {
  const [row] = await db.execute<{ ahead: number }>(sql`
    with company_running as (
      select running_run.company_id, count(*) as running from ${heartbeatRuns} running_run
      where running_run.status = 'running' group by running_run.company_id
    ), claimant as (
      select claim.created_at, coalesce((select company_running.running from company_running
        where company_running.company_id = claim.company_id), 0) as running
      from ${heartbeatRuns} claim where claim.id = ${run.id}::uuid and claim.company_id = ${run.companyId}::uuid
    ), queued as (
      select ${heartbeatRuns.companyId} as company_id, ${heartbeatRuns.id} as id, ${heartbeatRuns.createdAt} as created_at,
        row_number() over (partition by ${heartbeatRuns.agentId}
          order by ${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) as agent_rank,
        ${maxConcurrentRunsSql()} - (select count(*) from ${heartbeatRuns} agent_running
          where agent_running.company_id = ${heartbeatRuns.companyId} and agent_running.agent_id = ${heartbeatRuns.agentId}
            and agent_running.status = 'running') as agent_room
      from ${heartbeatRuns}
      join ${companies} on ${companies.id} = ${heartbeatRuns.companyId}
      join ${agents} on ${agents.id} = ${heartbeatRuns.agentId} and ${agents.companyId} = ${heartbeatRuns.companyId}
      where ${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.companyId} <> ${run.companyId}::uuid
        and ${companies.status} = 'active' and ${agents.lifecycleState} = 'ready'
        and ${agents.status} not in ${NOT_READY_AGENT_STATUSES}
        and not exists (select 1 from ${heartbeatRuns} task_live
          where task_live.company_id = ${heartbeatRuns.companyId}
            and task_live.context_snapshot->>'issueId' = coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')
            and task_live.status in ('running', 'scheduled_retry'))
    ), waiting as (
      select company_id, created_at,
        row_number() over (partition by company_id order by created_at, id) - 1 as company_rank
      from queued where agent_rank <= agent_room
    )
    select count(*)::int as ahead from (
      select 1 from waiting cross join claimant
      left join company_running on company_running.company_id = waiting.company_id
      where (coalesce(company_running.running, 0) + waiting.company_rank, waiting.created_at)
        < (claimant.running, claimant.created_at)
      limit ${free}::bigint
    ) as ahead_runs`);
  return Number(row?.ahead ?? 0);
}

/**
 * Agents with queued runs, in server-line order: the company running the fewest runs
 * first, then the agent whose oldest queued run has waited longest. The broad dispatch
 * pass visits them in this order and reads it again after each visit.
 */
export async function listServerLineAgents(db: Db, createdAfter: Date | null): Promise<string[]> {
  const companyRunning = sql`(select count(*) from ${heartbeatRuns} company_running
    where company_running.company_id = ${heartbeatRuns.companyId} and company_running.status = 'running')`;
  const rows = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .where(and(eq(heartbeatRuns.status, "queued"), eq(companies.status, "active"),
      createdAfter ? gte(heartbeatRuns.createdAt, createdAfter) : undefined))
    .groupBy(heartbeatRuns.companyId, heartbeatRuns.agentId)
    .orderBy(asc(companyRunning), asc(sql`min(${heartbeatRuns.createdAt})`), asc(heartbeatRuns.agentId));
  return rows.map(row => row.agentId);
}
