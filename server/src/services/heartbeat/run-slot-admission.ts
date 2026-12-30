import { agents, companies, companyMemberships, heartbeatRuns, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, notInArray, sql, type SQL } from "drizzle-orm";
import {
  externalOverlapSubqueriesSql,
  extractSingleSqlRow,
  resolveExternalOverlapCheck,
  type ExternalAdmissionTransaction,
} from "../../modules/external-agents/index.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { serverRunLimit } from "./server-run-limit.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

export { serverRunLimit };

export class AgentRunSlotsFull extends Error {
  constructor(readonly agentId: string, readonly running: number, readonly limit: number) {
    super("The agent already runs as many runs at once as it allows.");
    this.name = "AgentRunSlotsFull";
  }
}

export class ServerRunSlotsFull extends Error {}

/** Somebody else holds the agent's row, for example to change or copy its files. The run stays in line, as for an agent
 * that is full, and the queue asks for it again shortly. Only this agent's runs wait. */
export class AgentRowHeld extends AgentRunSlotsFull {
  constructor(agentId: string) {
    super(agentId, 0, 0);
    this.message = "Somebody else holds the agent's row.";
  }
}

const AGENT_ROW_WAIT = "50ms";

/** False when somebody holds the agent's row for longer than a moment. A claim asks before it takes any lock: one that waits
 * for the row holds up every later claim of its server. So the moment is short: the queue asks again every second. */
export async function agentRowIsFree(db: Pick<Db, "transaction">, agentId: string): Promise<boolean> {
  try {
    await db.transaction(async tx => {
      await tx.execute(sql`select set_config('lock_timeout', ${AGENT_ROW_WAIT}, true)`);
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("share");
    });
    return true;
  } catch (error) {
    const { code, cause } = error as { code?: string; cause?: { code?: string } };
    if ((cause?.code ?? code) !== "55P03") throw error;
    return false;
  }
}

/**
 * True when the agent is a company member's own agent: the agent an active member picked as primary
 * (`user_company_preferences.primary_agent_id`, the agent the sidebar shows as the member's own). A member has at
 * most one per company (`user_company_preferences_company_user_uq`), so this is at most one agent per member. Its
 * runs are the member's own work: they pass the server and process run limits, are claimed first, and do not
 * count toward the limit the other agents share, which leaves that limit for everything else.
 */
export function memberOwnAgentSql(companyId: SQL | typeof heartbeatRuns.companyId, agentId: SQL | typeof heartbeatRuns.agentId) {
  const p = userCompanyPreferences, m = companyMemberships;
  return sql<boolean>`exists (select 1 from ${p} inner join ${m} on ${m.companyId} = ${p.companyId}
      and ${m.principalType} = 'user' and ${m.principalId} = ${p.userId} and ${m.status} = 'active'
    where ${p.primaryAgentId} = ${agentId} and ${p.companyId} = ${companyId})`;
}

export function serverRunHasRoomSql(limit: number) {
  return sql<boolean>`(select count(*) < ${limit}::bigint from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
        and not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}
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
  // A member's own agent's runs do not count toward the limit (memberOwnAgentSql).
  const ownAgent = memberOwnAgentSql(r.companyId, r.agentId);
  const [row] = await db.execute<{ at_capacity: boolean; contended: boolean }>(sql`
    with recent as (select spans.* from ${companies} cross join lateral (
      (select ${r.startedAt} as began, null::timestamptz as ended from ${r}
        where ${r.companyId} = ${companies.id} and ${r.status} = 'running' and not ${ownAgent})
      union all (select ${r.startedAt}, ${r.finishedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.finishedAt} > ${at} and ${r.startedAt} is not null and ${r.status} <> 'running' and not ${ownAgent})
      union all (select ${r.startedAt}, ${r.updatedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.status} in ('queued', 'scheduled_retry') and ${r.startedAt} is not null
        and ${r.finishedAt} is null and ${r.updatedAt} > ${at} and not ${ownAgent})) as spans)
    select not ${serverRunHasRoomSql(limit)} as at_capacity,
      (select coalesce(max(sweep.running), 0) >= ${limit}::bigint from (
        select sum(edge.delta) over (order by edge.moment, edge.delta) as running from (
          select greatest(began, ${at}) as moment, 1 as delta from recent
          union all select ended, -1 from recent where ended is not null) as edge) as sweep) as contended`);
  return { atCapacity: row.at_capacity, contended: row.contended };
}

// Correlated to heartbeatRuns: a queued run that passes the server run limit (and, under cross-process work, this
// process's owned-run limit). Every queued run of a member's own agent passes, in a chat or on a task
// (memberOwnAgentSql). A person's chat runs one run at a time, so any run of it holds the person's next message:
// every queued run of a person's own conversation passes too (the report of a task the chat started, a card
// answer, a retry, a continuation, and the run of the person's message). A conversation is one person's chat with
// one agent (issues_conversation_identity_idx), assigned to that agent, so this lets through at most that agent's
// own concurrency per live conversation, never any other issue's run.
export function reservedRunSql() {
  const r = heartbeatRuns, i = issues;
  // Keep the indexed issue ID typed. Older snapshots may have a malformed
  // issueId, and all populated bindings must still agree exactly below.
  const contextId = canonicalExecutionUuid(sql`${r.contextSnapshot} ->> 'issueId'`);
  const notSuperseded = sql`coalesce(${r.resultJson} -> 'configurationSupersession', 'null'::jsonb) in ('null'::jsonb, '{}'::jsonb)`;
  // A member's own agent's run parked for a configuration change and re-queued as the same run (state 'ready',
  // configuration-supersession.ts) stays reserved; a receipt in any other state does not.
  const readyAgain = sql`${r.resultJson} #>> '{configurationSupersession,state}' = 'ready'`;
  return sql<boolean>`(${r.status} = 'queued'
    and ((${memberOwnAgentSql(r.companyId, r.agentId)} and (${notSuperseded} or ${readyAgain}))
      or (${notSuperseded} and exists (select 1 from ${i}
      where ${i.companyId} = ${r.companyId} and ${i.conversationAgentId} = ${r.agentId} and ${i.assigneeAgentId} = ${r.agentId}
        and ${i.conversationUserId} is not null
        and ${i.id} = coalesce(${r.issueId}, ${r.nativeIssueId}, ${contextId})
        and (${r.issueId} is null or ${r.issueId} = ${i.id}) and (${r.nativeIssueId} is null or ${r.nativeIssueId} = ${i.id})
        and (${r.contextSnapshot} ->> 'issueId' is null or ${r.contextSnapshot} ->> 'issueId' = ${i.id}::text)))))`;
}

export async function readReservedRunIds(db: Pick<Db, "select">, runIds: string[]) {
  if (runIds.length === 0) return new Set<string>();
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), reservedRunSql()));
  return new Set(rows.map(({ id }) => id));
}

type ClaimingRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "retryOfRunId" | "contextSnapshot">;

function buildReplacedRunIds(run: ClaimingRun): string[] {
  const previousRunId = (run.contextSnapshot as Record<string, unknown> | null)?.previousRunId;
  return [run.id, run.retryOfRunId, typeof previousRunId === "string" ? previousRunId : null]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
}

function runningCountWhereSql(run: ClaimingRun) {
  const replaced = buildReplacedRunIds(run);
  return and(
    eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.status, "running"),
    replaced.length > 0 ? notInArray(heartbeatRuns.id, replaced) : undefined,
  );
}

export async function assertAgentLocalRunSlotFree(tx: Pick<Db, "select">, run: ClaimingRun): Promise<boolean> {
  const [row] = await tx
    .select({
      limit: maxConcurrentRunsSql(),
      count: sql<number>`(SELECT count(*)::int FROM ${heartbeatRuns} WHERE ${runningCountWhereSql(run)})`,
    })
    .from(agents)
    .where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!row) return false;
  const count = Number(row.count ?? 0);
  const limit = Number(row.limit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  return true;
}

export async function assertNoExternalOverlapAndRunSlotFree(
  tx: ExternalAdmissionTransaction,
  run: ClaimingRun,
): Promise<void> {
  const rows = await tx.execute<{
    hasHold: boolean;
    hasMuse: boolean;
    dotBindingId: string | null;
    hasClaimed: boolean;
    runningCount: number;
    agentLimit: number | null;
  }>(sql`
    SELECT
      ${externalOverlapSubqueriesSql(run.companyId, run.agentId)},
      (
        SELECT count(*)::int FROM ${heartbeatRuns}
        WHERE ${runningCountWhereSql(run)}
      ) AS "runningCount",
      (
        SELECT ${maxConcurrentRunsSql()} FROM ${agents}
        WHERE ${agents.id} = ${run.agentId} AND ${agents.companyId} = ${run.companyId}
      ) AS "agentLimit"
  `);
  const row = extractSingleSqlRow<{
    hasHold: boolean;
    hasMuse: boolean;
    dotBindingId: string | null;
    hasClaimed: boolean;
    runningCount: number;
    agentLimit: number | null;
  }>(rows, "assertNoExternalOverlapAndRunSlotFree");
  await resolveExternalOverlapCheck(tx, run.companyId, run.agentId, {
    hasHold: Boolean(row.hasHold),
    hasMuse: Boolean(row.hasMuse),
    dotBindingId: row.dotBindingId ?? null,
    hasClaimed: Boolean(row.hasClaimed),
  });
  if (row.agentLimit == null) return;
  const count = Number(row.runningCount ?? 0);
  const limit = Number(row.agentLimit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  // The combined read cannot see claims committed while waiting for the server lock.
  await assertServerRunSlotFree(tx, run);
}

export async function assertAgentRunSlotFree(tx: Pick<Db, "select" | "execute">, run: ClaimingRun) {
  if (await assertAgentLocalRunSlotFree(tx, run)) await assertServerRunSlotFree(tx, run);
}

export async function assertServerRunSlotFree(tx: Pick<Db, "select" | "execute">, run: Pick<ClaimingRun, "id" | "agentId">) {
  const limit = serverRunLimit();
  if (limit === null) return;
  // A reserved run passes whether or not there is room, so it does not wait for the admission lock.
  if ((await readReservedRunIds(tx, [run.id])).has(run.id)) return;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
  // A separate READ COMMITTED statement sees claims committed while we waited.
  // Every server's next claim waits for this lock until this transaction ends, and the writes of a claim refer to the
  // agent, for which the database locks its row. Take that now or let go: nobody may wait for one agent under this lock.
  const [slot] = await tx.execute<{ at_capacity: boolean; agent_id: string | null }>(sql`select not ${serverRunHasRoomSql(limit)} as at_capacity,
    (select ${agents.id} from ${agents} where ${agents.id} = ${run.agentId} for key share skip locked) as agent_id`);
  if (slot.at_capacity) throw new ServerRunSlotsFull("The server has no free run slots.");
  if (!slot.agent_id) throw new AgentRowHeld(run.agentId);
}
