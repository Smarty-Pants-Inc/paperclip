import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import { and, asc, eq, gte, sql, type SQL } from "drizzle-orm";
import { maxConcurrentRunsSql } from "./timer-policy.js";

// The server line for the fork's server-wide run limit (PAPERCLIP_SERVER_MAX_RUNNING_RUNS).
// Every company shares one pool of run slots, and dispatch runs one pass per agent, so
// nothing else decides which waiting run a freed slot goes to. The line does.
//
// A waiting run is a queued run its agent looks able to start: an active company, a ready
// agent, no live run on its task, and at most as many runs per agent, oldest first, as the
// agent has room for under its own limit. This is like the queued-run watchdog's test, not
// the same: the watchdog also counts scheduled retries against the agent's room. A gate the
// SQL cannot see (a held cleanup, a dependency, a brake) is found only by trying the claim.
//
// A company's k-th waiting run (oldest first, from 0) has the place `company running + k`.
// The line orders waiting runs by place, then queued time: the company running the fewest
// runs goes first, then the run that has waited longest, and inside one company the oldest
// run of any agent. So one company's share is equal to another's under contention, and a
// company with no rival may take every slot. There are no weights or reserves.

const NOT_READY_AGENT_STATUSES = sql`('paused', 'terminated', 'pending_approval')`;

/**
 * One broad dispatch pass in the line. The pass visits the agent of the run at the head of
 * the line. A visit that starts nothing takes that run out of the line for the rest of the
 * pass when a claim of the visit gave way to the line, and otherwise takes the whole agent
 * out. Only the claims of this pass read it; no other claim skips anything.
 */
export type ServerLinePass = {
  readonly cutoff: Date | null;
  readonly skipAgents: Set<string>;
  readonly skipRuns: Set<string>;
  /** Set when a claim of the current visit gave way to the line. */
  gaveWay: boolean;
};

function lineSql(pass: ServerLinePass | undefined): SQL {
  const skipAgents = pass?.skipAgents.size
    ? sql`and ${heartbeatRuns.agentId} not in (${sql.join([...pass.skipAgents].map(id => sql`${id}::uuid`), sql`, `)})` : sql``;
  const skipRuns = pass?.skipRuns.size
    ? sql`and ${heartbeatRuns.id} not in (${sql.join([...pass.skipRuns].map(id => sql`${id}::uuid`), sql`, `)})` : sql``;
  const cutoff = pass?.cutoff ? sql`and ${heartbeatRuns.createdAt} >= ${pass.cutoff.toISOString()}::timestamptz` : sql``;
  return sql`company_running as (
      select running_run.company_id, count(*) as running from ${heartbeatRuns} running_run
      where running_run.status = 'running' group by running_run.company_id
    ), agent_running as (
      select running_run.agent_id, count(*) as running from ${heartbeatRuns} running_run
      where running_run.status = 'running' group by running_run.agent_id
    ), queued as (
      select ${heartbeatRuns.companyId} as company_id, ${heartbeatRuns.agentId} as agent_id,
        ${heartbeatRuns.id} as id, ${heartbeatRuns.createdAt} as created_at,
        row_number() over (partition by ${heartbeatRuns.agentId}
          order by ${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) as agent_rank,
        ${maxConcurrentRunsSql()} - coalesce(agent_running.running, 0) as agent_room
      from ${heartbeatRuns}
      join ${companies} on ${companies.id} = ${heartbeatRuns.companyId}
      join ${agents} on ${agents.id} = ${heartbeatRuns.agentId} and ${agents.companyId} = ${heartbeatRuns.companyId}
      left join agent_running on agent_running.agent_id = ${heartbeatRuns.agentId}
      where ${heartbeatRuns.status} = 'queued' and ${companies.status} = 'active'
        and ${agents.lifecycleState} = 'ready' and ${agents.status} not in ${NOT_READY_AGENT_STATUSES}
        and not exists (select 1 from ${heartbeatRuns} task_live
          where task_live.company_id = ${heartbeatRuns.companyId}
            and task_live.context_snapshot->>'issueId' = coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')
            and task_live.status in ('running', 'scheduled_retry'))
        ${cutoff} ${skipAgents} ${skipRuns}
    ), line as (
      select queued.company_id, queued.agent_id, queued.id, queued.created_at,
        coalesce(company_running.running, 0)
          + row_number() over (partition by queued.company_id order by queued.created_at, queued.id) - 1 as place
      from queued left join company_running on company_running.company_id = queued.company_id
      where queued.agent_rank <= queued.agent_room
    )`;
}

/**
 * How many waiting runs of OTHER agents stand ahead of `run` in the line, counted up to
 * `free`. The claim's own place is its company's running count plus its company's waiting
 * runs queued before it, so a run that cannot start still stands ahead of newer runs of its
 * own company, its own agent's included, and lends its place to none of them. Inside one
 * agent, the agent's own dispatch order picks the run; the line only says whether it may
 * take a slot now. `pass` is the broad pass this claim belongs to, if any.
 */
export async function countRunsAheadInServerLine(db: Pick<Db, "execute">,
  run: { id: string; companyId: string }, free: number, pass?: ServerLinePass): Promise<number> {
  const [row] = await db.execute<{ ahead: number }>(sql`
    with ${lineSql(pass)}, claimant as (
      select claim.agent_id, claim.created_at, claim.id,
        coalesce((select company_running.running from company_running where company_running.company_id = claim.company_id), 0)
          + (select count(*) from line where line.company_id = claim.company_id and line.id <> claim.id
            and (line.created_at, line.id) < (claim.created_at, claim.id)) as place
      from ${heartbeatRuns} claim where claim.id = ${run.id}::uuid and claim.company_id = ${run.companyId}::uuid
    )
    select count(*)::int as ahead from (
      select 1 from line cross join claimant
      where line.agent_id <> claimant.agent_id
        and (line.place, line.created_at, line.id) < (claimant.place, claimant.created_at, claimant.id)
      limit ${free}::bigint
    ) as ahead_runs`);
  return Number(row?.ahead ?? 0);
}

async function readServerLineHead(db: Pick<Db, "execute">, pass: ServerLinePass) {
  const [row] = await db.execute<{ agent_id: string; id: string }>(sql`
    with ${lineSql(pass)} select line.agent_id, line.id from line order by line.place, line.created_at, line.id limit 1`);
  return row ? { agentId: row.agent_id, runId: row.id } : null;
}

async function listQueuedRunAgents(db: Db, cutoff: Date | null): Promise<string[]> {
  const rows = await db.selectDistinct({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .where(and(eq(heartbeatRuns.status, "queued"), eq(companies.status, "active"),
      cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined))
    .orderBy(asc(heartbeatRuns.agentId));
  return rows.map(row => row.agentId);
}

/**
 * The broad dispatch pass under a limit, with room. It visits the agent of the run at the
 * head of the line, reads the line again after each visit, and keeps an agent that started
 * a run in the line. Every claim of the pass is checked against the line, less what the
 * pass has taken out, so a run that cannot start neither holds a slot idle nor passes its
 * place to newer work. Each visit starts a run or takes a run or an agent out, so the pass
 * ends. When the line is empty and slots are still free, it visits every other agent with
 * queued runs once, as the pass did before the line. "full" hands the rest of the pass to
 * the owner-Chat-only visits.
 */
export async function dispatchInServerLine(db: Db, cutoff: Date | null, hooks: {
  closed: () => boolean;
  full: () => Promise<boolean>;
  visit: (agentId: string, pass: ServerLinePass) => Promise<number>;
}): Promise<"done" | "full"> {
  const pass: ServerLinePass = { cutoff, skipAgents: new Set(), skipRuns: new Set(), gaveWay: false };
  for (;;) {
    if (hooks.closed()) return "done";
    if (await hooks.full()) return "full";
    const head = await readServerLineHead(db, pass);
    if (!head) break;
    pass.gaveWay = false;
    if (await hooks.visit(head.agentId, pass) > 0) continue;
    if (pass.gaveWay) pass.skipRuns.add(head.runId);
    else pass.skipAgents.add(head.agentId);
  }
  for (const agentId of await listQueuedRunAgents(db, cutoff)) {
    if (pass.skipAgents.has(agentId)) continue;
    if (hooks.closed()) return "done";
    if (await hooks.full()) return "full";
    await hooks.visit(agentId, pass);
  }
  return "done";
}
