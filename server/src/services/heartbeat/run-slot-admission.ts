import { agents, agentWakeupRequests, companies, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, notInArray, sql } from "drizzle-orm";
import { maxConcurrentRunsSql } from "./timer-policy.js";

export class AgentRunSlotsFull extends Error {
  constructor(readonly agentId: string, readonly running: number, readonly limit: number) {
    super("The agent already runs as many runs at once as it allows.");
    this.name = "AgentRunSlotsFull";
  }
}

export class ServerRunSlotsFull extends Error {}

/** The server has room, but the claim's company already runs as many runs as the
 * server lets one company run. Only that company's claims are refused. */
export class CompanyRunSlotsFull extends ServerRunSlotsFull {}

export function serverRunLimit(): number | null {
  const value = process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
  if (value === undefined) return null;
  const limit = Number(value);
  if (/[^0-9]/.test(value) || !Number.isSafeInteger(limit) || limit < 1)
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS must be a positive safe decimal integer or unset.");
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false")
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return limit;
}

/** Most runs one company may run at once under the server limit, so that no single
 * company can hold the whole server pool. Unset means no company limit.
 *
 * Like the server limit, it governs new admissions only: a claim of a queued run.
 * A run that already held a slot and fails with a same-run resume pending returns
 * to running through native recovery without either check, as a continuation of
 * its own session. A company can then run more than its limit for a while (one more
 * per resumed run), and no new run of that company is admitted until it is below its
 * limit again. The server limit can be passed the same way. */
export function companyRunLimit(): number | null {
  const value = process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY;
  if (value === undefined) return null;
  const limit = Number(value);
  if (/[^0-9]/.test(value) || !Number.isSafeInteger(limit) || limit < 1)
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY must be a positive safe decimal integer or unset.");
  if (serverRunLimit() === null)
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS_PER_COMPANY requires PAPERCLIP_SERVER_MAX_RUNNING_RUNS; set it or unset the company limit.");
  return limit;
}

/** Uncorrelated: the ids of companies that already run `limit` runs or more. */
export function companiesAtRunLimitSql(limit: number) {
  return sql`(select ${heartbeatRuns.companyId} from ${heartbeatRuns} where ${heartbeatRuns.status} = 'running'
    group by ${heartbeatRuns.companyId} having count(*) >= ${limit}::bigint)`;
}

function companyRunsAtLimitSql(companyId: string, limit: number) {
  return sql<boolean>`(select count(*) >= ${limit}::bigint from (
      select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${companyId}::uuid
        and ${heartbeatRuns.status} = 'running' limit ${limit}::bigint) as company_running)`;
}

/** Whether the company already runs as many runs as the company limit allows. False with no company limit. */
export async function companyRunAtCapacity(db: Pick<Db, "execute">, companyId: string) {
  const limit = companyRunLimit();
  if (limit === null) return false;
  const [row] = await db.execute<{ at_capacity: boolean }>(sql`select ${companyRunsAtLimitSql(companyId, limit)} as at_capacity`);
  return row.at_capacity;
}

export function serverRunHasRoomSql(limit: number) {
  return sql<boolean>`(select count(*) < ${limit}::bigint from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
      limit ${limit}::bigint
    ) as company_running limit ${limit}::bigint
  ) as server_running)`;
}

export async function serverRunAtCapacity(db: Pick<Db, "execute">): Promise<boolean> {
  const limit = serverRunLimit();
  if (limit === null) return false;
  const [row] = await db.execute<{ at_capacity: boolean }>(sql`select not ${serverRunHasRoomSql(limit)} as at_capacity`);
  return row.at_capacity;
}

/** The queued-run watchdog's view of the limit, read in one statement: full as
 * admission counts it, and `contended`: at some moment since `since` at least
 * `limit` runs were running at once. Each run counts from its start to its
 * finish (or to its return to queued or retry); a run that ends as another
 * starts does not overlap it. Not contended means there was room the whole
 * time. A release that stamps neither time, or clears `started_at`, is not seen. */
export async function readServerRunSlots(db: Pick<Db, "execute">, since: Date) {
  const limit = serverRunLimit();
  if (limit === null) return null;
  const r = heartbeatRuns, at = sql`${since.toISOString()}::timestamptz`;
  const [row] = await db.execute<{ at_capacity: boolean; contended: boolean }>(sql`
    with recent as (select spans.* from ${companies} cross join lateral (
      (select ${r.startedAt} as began, null::timestamptz as ended from ${r}
        where ${r.companyId} = ${companies.id} and ${r.status} = 'running')
      union all (select ${r.startedAt}, ${r.finishedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.finishedAt} > ${at} and ${r.startedAt} is not null and ${r.status} <> 'running')
      union all (select ${r.startedAt}, ${r.updatedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.status} in ('queued', 'scheduled_retry') and ${r.startedAt} is not null
        and ${r.finishedAt} is null and ${r.updatedAt} > ${at})) as spans)
    select not ${serverRunHasRoomSql(limit)} as at_capacity,
      (select coalesce(max(sweep.running), 0) >= ${limit}::bigint from (
        select sum(edge.delta) over (order by edge.moment, edge.delta) as running from (
          select greatest(began, ${at}) as moment, 1 as delta from recent
          union all select ended, -1 from recent where ended is not null) as edge) as sweep) as contended`);
  return { atCapacity: row.at_capacity, contended: row.contended };
}

// Correlated to heartbeatRuns. A saved owner message must be proven by this run's own primary receipt.
export function ownerChatRunSql() {
  const r = heartbeatRuns, w = agentWakeupRequests, i = issues, c = issueComments;
  const origin = sql`(${w.payload} -> '_paperclipWakeContext')`;
  return sql<boolean>`(${r.status} = 'queued' and ${r.startedAt} is null and ${r.retryOfRunId} is null
    and ${r.processLossRetryCount} = 0 and ${r.continuationAttempt} = 0
    and ${r.scheduledRetryAttempt} = 0 and ${r.scheduledRetryAt} is null
    and coalesce(${r.resultJson} -> 'configurationSupersession', 'null'::jsonb) in ('null'::jsonb, '{}'::jsonb)
    and exists (select 1 from ${w}
      join ${i} on ${i.companyId} = ${r.companyId} and ${i.conversationAgentId} = ${r.agentId}
        and ${i.conversationUserId} = ${w.requestedByActorId} and ${i.assigneeAgentId} = ${r.agentId}
      join ${c} on ${c.companyId} = ${i.companyId} and ${c.issueId} = ${i.id}
        and ${c.authorUserId} = ${i.conversationUserId} and ${c.authorType} = 'user'
      where ${w.id} = ${r.wakeupRequestId} and ${w.runId} = ${r.id}
        and ${w.companyId} = ${r.companyId} and ${w.agentId} = ${r.agentId}
        and ${w.status} = 'queued' and ${w.claimedAt} is null and ${w.requestedByActorType} = 'user'
        and ${w.source} = 'on_demand' and ${w.triggerDetail} = 'manual'
        and ${origin} ->> 'source' = 'issue.comment' and ${origin} ->> 'wakeReason' = 'issue_commented'
        and (${origin} -> 'wakeCommentIds') @> jsonb_build_array(${c.id}::text)
        and ${w.payload} ->> 'issueId' = ${i.id}::text and ${r.contextSnapshot} ->> 'issueId' = ${i.id}::text
        and (${r.issueId} is null or ${r.issueId} = ${i.id})
        and ${c.deletedAt} is null and ${c.authorAgentId} is null and ${c.createdByRunId} is null
        and ${c.origin} = 'comment' and btrim(${c.clientRequestId}) <> ''
        and ${w.idempotencyKey} = 'conversation-comment:' || ${c.id}::text))`;
}

export async function readOwnerChatRunIds(db: Pick<Db, "select">, runIds: string[]) {
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), ownerChatRunSql()));
  return new Set(rows.map(({ id }) => id));
}

type ClaimingRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "retryOfRunId" | "contextSnapshot">;

export async function assertAgentLocalRunSlotFree(tx: Pick<Db, "select">, run: ClaimingRun): Promise<boolean> {
  const previousRunId = (run.contextSnapshot as Record<string, unknown> | null)?.previousRunId;
  const replaced = [run.id, run.retryOfRunId, typeof previousRunId === "string" ? previousRunId : null]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  const [running] = await tx.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.status, "running"),
    notInArray(heartbeatRuns.id, replaced)));
  const [agent] = await tx.select({ limit: maxConcurrentRunsSql() }).from(agents)
    .where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!agent) return false;
  const count = Number(running?.count ?? 0);
  const limit = Number(agent.limit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  return true;
}

export async function assertAgentRunSlotFree(tx: Pick<Db, "select" | "execute">, run: ClaimingRun) {
  if (await assertAgentLocalRunSlotFree(tx, run)) await assertServerRunSlotFree(tx, run);
}

export async function assertServerRunSlotFree(tx: Pick<Db, "select" | "execute">, run: Pick<ClaimingRun, "id" | "companyId">) {
  const limit = serverRunLimit();
  if (limit === null) return;
  const companyLimit = companyRunLimit();
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
  // A separate READ COMMITTED statement sees claims committed while we waited.
  const [row] = await tx.execute<{ server_full: boolean; company_full: boolean }>(sql`select
    not ${serverRunHasRoomSql(limit)} as server_full,
    ${companyLimit === null ? sql`false` : companyRunsAtLimitSql(run.companyId, companyLimit)} as company_full`);
  if (!row.server_full && !row.company_full) return;
  if ((await readOwnerChatRunIds(tx, [run.id])).has(run.id)) return;
  if (row.server_full) throw new ServerRunSlotsFull("The server has no free run slots.");
  throw new CompanyRunSlotsFull("The company already runs as many runs at once as the server allows one company.");
}
