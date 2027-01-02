import { agents, companies, companyMemberships, heartbeatRuns, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, notInArray, or, sql, type SQL } from "drizzle-orm";
import type { AnyPgColumn } from "drizzle-orm/pg-core";
import { tryAgentStartSql } from "../../lib/agent-start-gate.js";
import {
  externalOverlapSubqueriesSql,
  extractSingleSqlRow,
  resolveExternalOverlapCheck,
  type ExternalAdmissionTransaction,
} from "../../modules/external-agents/index.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { askedByPersonSql } from "./queued-run-line.js";
import { runModelMakerSql } from "./run-model.js";
import { hasModelRoom, modelLimitsSql, modelSlotWatchSql, runSlotShare, type ModelMaker, type ModelSlots } from "./run-slot-settings.js";
import { serverRunLimit } from "./server-run-limit.js";
import { maxConcurrentRunsSql, reservedRunsSql } from "./timer-policy.js";

export { serverRunLimit };

export class AgentRunSlotsFull extends Error {
  constructor(readonly agentId: string, readonly running: number, readonly limit: number) {
    super("The agent already runs as many runs at once as it allows.");
    this.name = "AgentRunSlotsFull";
  }
}

export class ServerRunSlotsFull extends Error {}
export class ModelRunSlotsFull extends ServerRunSlotsFull {}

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
    return await db.transaction(async tx => {
      const [probe] = await tx.execute<{ free: boolean }>(sql`select set_config('lock_timeout', ${AGENT_ROW_WAIT}, true),
        ${tryAgentStartSql(agentId)} as free`);
      if (!probe.free) return false;
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("share");
      return true;
    });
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

/** Fork: true when this user is an active member who has an agent of their own, as in memberOwnAgentSql. */
export function memberWithOwnAgentSql(companyId: SQL | AnyPgColumn, userId: SQL | AnyPgColumn) {
  const p = userCompanyPreferences, m = companyMemberships;
  return sql<boolean>`exists (select 1 from ${p} inner join ${m} on ${m.companyId} = ${p.companyId}
      and ${m.principalType} = 'user' and ${m.principalId} = ${p.userId} and ${m.status} = 'active'
    where ${p.userId} = ${userId} and ${p.companyId} = ${companyId} and ${p.primaryAgentId} is not null)`;
}

// Fork: `besides` is room beside the limit. Then every running run is counted, not only as many as the limit.
export function serverRunHasRoomSql(limit: number, besides?: SQL) {
  const most = besides ? sql.empty() : sql` limit ${limit}::bigint`;
  return sql<boolean>`(select count(*) < ${limit}::bigint${besides ? sql` + ${besides}` : sql.empty()} from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
        and not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}${most}
    ) as company_running${most}
  ) as server_running)`;
}

// Fork: with a queued run's id, whether the server is full for that run: one of its agent's reserved places is room too.
export function serverRunAtCapacitySql(limit: number, runId?: string) {
  const room = serverRunHasRoomSql(limit);
  if (runId === undefined) return sql`select not ${room} as at_capacity`;
  return sql`select not (case when ${room} then true else exists (select 1 from ${heartbeatRuns}
    where ${heartbeatRuns.id} = ${runId} and ${reservedPlaceFreeSql(undefined, limit)}) end) as at_capacity`;
}

export async function serverRunAtCapacity(db: Pick<Db, "execute">, runId?: string): Promise<boolean> {
  const limit = serverRunLimit();
  if (limit === null) return false;
  const [row] = await db.execute<{ at_capacity: boolean }>(serverRunAtCapacitySql(limit, runId));
  return row.at_capacity;
}

function recentRunsSql(since: Date) {
  const r = heartbeatRuns, at = sql`${since.toISOString()}::timestamptz`;
  const ownAgent = memberOwnAgentSql(r.companyId, r.agentId);
  return sql`select spans.* from ${companies} cross join lateral (
      (select ${r.id}, ${r.startedAt} as began, null::timestamptz as ended from ${r}
        where ${r.companyId} = ${companies.id} and ${r.status} = 'running' and not ${ownAgent})
      union all (select ${r.id}, ${r.startedAt}, ${r.finishedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.finishedAt} > ${at} and ${r.startedAt} is not null and ${r.status} <> 'running' and not ${ownAgent})
      union all (select ${r.id}, ${r.startedAt}, ${r.updatedAt} from ${r} where ${r.companyId} = ${companies.id}
        and ${r.status} in ('queued', 'scheduled_retry') and ${r.startedAt} is not null
        and ${r.finishedAt} is null and ${r.updatedAt} > ${at} and not ${ownAgent})) as spans`;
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
  const at = sql`${since.toISOString()}::timestamptz`;
  const [row] = await db.execute<{ at_capacity: boolean; contended: boolean }>(sql`
    with recent as (${recentRunsSql(since)})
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
  return sql<boolean>`(${heartbeatRuns.status} = 'queued' and ${reservedWorkSql()})`;
}

// The same exemptions count on the other side of a claim for the model limit.
function reservedWorkSql() {
  const r = heartbeatRuns, i = issues;
  // Keep the indexed issue ID typed. Older snapshots may have a malformed
  // issueId, and all populated bindings must still agree exactly below.
  const contextId = canonicalExecutionUuid(sql`${r.contextSnapshot} ->> 'issueId'`);
  const { notSuperseded, readyAgain } = supersessionSql(); // Fork: shared with reservedPlaceFreeSql.
  return sql<boolean>`((${memberOwnAgentSql(r.companyId, r.agentId)} and (${notSuperseded} or ${readyAgain}))
      or (${notSuperseded} and exists (select 1 from ${i}
      where ${i.companyId} = ${r.companyId} and ${i.conversationAgentId} = ${r.agentId} and ${i.assigneeAgentId} = ${r.agentId}
        and ${i.conversationUserId} is not null
        and ${i.id} = coalesce(${r.issueId}, ${r.nativeIssueId}, ${contextId})
        and (${r.issueId} is null or ${r.issueId} = ${i.id}) and (${r.nativeIssueId} is null or ${r.nativeIssueId} = ${i.id})
        and (${r.contextSnapshot} ->> 'issueId' is null or ${r.contextSnapshot} ->> 'issueId' = ${i.id}::text))))`;
}

function supersessionSql() {
  const r = heartbeatRuns;
  return {
    notSuperseded: sql`coalesce(${r.resultJson} -> 'configurationSupersession', 'null'::jsonb) in ('null'::jsonb, '{}'::jsonb)`,
    // A member's own agent's run parked for a configuration change and re-queued as the same run (state 'ready',
    // configuration-supersession.ts) stays reserved; a receipt in any other state does not.
    readyAgain: sql`${r.resultJson} #>> '{configurationSupersession,state}' = 'ready'`,
  };
}

/**
 * Fork: correlated to heartbeatRuns: a queued run whose agent has a free reserved place. A server admin gives an agent a
 * number of places (`runtimeConfig.heartbeat.reservedRuns`); while fewer of the agent's runs are running, its next run
 * passes the server run limit. Unlike a run of reservedRunSql it counts toward that limit, passes no other limit (this
 * process's owned-run limit and its start ramp hold for it), and is admitted under the server's admission lock, where the
 * running runs are counted once more. Without a number nothing is counted. `freeSince` asks for a place that no
 * finished run of the agent gave back after that time. The server never starts more than its limit plus the sum of these
 * numbers: when a place moves to another agent, it is free there only once a run has ended.
 */
export function reservedPlaceFreeSql(freeSince?: Date, limit = serverRunLimit()) {
  const r = heartbeatRuns;
  const { notSuperseded, readyAgain } = supersessionSql();
  const settled = freeSince ? sql` and not exists (select 1 from ${r} as ended where ended.company_id = ${agents.companyId}
      and ended.agent_id = ${agents.id} and ended.finished_at > ${freeSince.toISOString()}::timestamptz)` : sql.empty();
  const bounded = limit === null ? sql.empty()
    : sql` and ${serverRunHasRoomSql(limit, sql`(select coalesce(sum(${reservedRunsSql()}), 0) from ${agents})`)}`;
  return sql<boolean>`(${r.status} = 'queued' and (${notSuperseded} or ${readyAgain}) and exists (select 1 from ${agents}
    where ${agents.id} = ${r.agentId} and ${agents.companyId} = ${r.companyId} and case when ${reservedRunsSql()} > 0
      then (select count(*) from ${r} as own where own.company_id = ${agents.companyId} and own.agent_id = ${agents.id}
        and own.status = 'running') < ${reservedRunsSql()}${settled}${bounded} else false end))`;
}

/** Fork: of these queued runs, the ones the server run limit does not hold now. */
export async function readRunIdsPassingServerLimit(db: Pick<Db, "select">, runIds: string[], placeFreeSince?: Date) {
  if (runIds.length === 0) return new Set<string>();
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), or(reservedRunSql(), reservedPlaceFreeSql(placeFreeSince))));
  return new Set(rows.map(({ id }) => id));
}

export async function readReservedRunIds(db: Pick<Db, "select">, runIds: string[]) {
  if (runIds.length === 0) return new Set<string>();
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), reservedRunSql()));
  return new Set(rows.map(({ id }) => id));
}

export const runTaskSql = () => and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.id, sql`coalesce(${heartbeatRuns.issueId},
  ${heartbeatRuns.nativeIssueId}, ${canonicalExecutionUuid(sql`${heartbeatRuns.contextSnapshot} ->> 'issueId'`)})`));

const modelJoins = () => sql`join ${agents} on ${agents.id} = ${heartbeatRuns.agentId} and ${agents.companyId} = ${heartbeatRuns.companyId}
  left join ${issues} on ${runTaskSql()}`;
const ordinaryRunSql = () => sql`${reservedWorkSql()} is not true and not (${askedByPersonSql(sql`${heartbeatRuns.companyId}`, sql`${heartbeatRuns.id}`)})`;

/** The agents that may take each other's coding tasks (coding-provider-choice.ts). Null without a group. */
export const codingGroupSql = sql<string | null>`case when jsonb_typeof(${agents.metadata}->'codingGroup') = 'string'
  then nullif(btrim(${agents.metadata}->>'codingGroup'), '') end`;
/** Whose turns count toward a maker's places for coders: whoever writes code, and whoever is in a coding group in any other role. */
export const coderSql = sql<boolean>`(${agents.role} = 'engineer' or ${codingGroupSql} is not null)`;

const limitedMakerSql = (limits: SQL, maker: SQL, coder?: SQL) => sql`(${limits} ? ${maker}
  or (${limits} ? (${maker} || 'Helpers') ${coder ? sql`and ${coder}` : sql.empty()}))`;

/** One uncorrelated count per statement, never per waiter. Null room means no limit for that maker.
 * The watchdog also needs the least room over the re-drive interval, using the same spans as the server limit. */
export function modelRoomSql(since?: Date, onlyMaker?: SQL) {
  const r = heartbeatRuns;
  const source = since ? sql`(${recentRunsSql(since)}) spans join ${r} on ${r.id} = spans.id` : sql`${r}`;
  // Materialize the small live set before following a person's requests. At claim time only the maker
  // of this one start matters. CASE also keeps PostgreSQL from evaluating the expensive test first.
  const times = since ? sql`, began, ended` : sql.empty();
  const work = sql`with candidates as materialized (
      select ${r.id} as run_id, ${r.companyId} as company_id, ${coderSql} as coder, ${runModelMakerSql()} as maker
        ${since ? sql`, spans.began, spans.ended` : sql.empty()}
      from ${source} ${modelJoins()}
      where ${since ? sql.empty() : sql`${r.status} = 'running' and`} ${reservedWorkSql()} is not true),
    ordinary as materialized (select * from candidates where case when ${limitedMakerSql(sql`limits`, sql`maker`, sql`coder`)}
      ${onlyMaker ? sql`and maker = ${onlyMaker}` : sql.empty()}
      then not (${askedByPersonSql(sql`candidates.company_id`, sql`candidates.run_id`)}) else false end),
    work as (select maker ${times} from ordinary
      union all select maker || 'Helpers' ${times} from ordinary where coder)`;
  const counts = since ? sql`select maker, sum(delta) over (partition by maker order by moment, delta) as busy from (
      select maker, greatest(began, ${since.toISOString()}::timestamptz) as moment, 1 as delta from work
      union all select maker, ended, -1 from work where ended is not null) edges`
    : sql`select maker, count(*) as busy from work group by maker`;
  // Keep the count behind CASE: PostgreSQL need not read any running models when the setting is absent.
  const needed = onlyMaker ? limitedMakerSql(sql`limits`, onlyMaker) : sql`limits is not null`;
  return sql<ModelSlots | null>`(select case when ${needed} then (select jsonb_build_object(
      'claude', (limits->>'claude')::bigint - coalesce(max(busy) filter (where maker = 'claude'), 0),
      'claudeHelpers', (limits->>'claudeHelpers')::bigint - coalesce(max(busy) filter (where maker = 'claudeHelpers'), 0),
      'gpt', (limits->>'gpt')::bigint - coalesce(max(busy) filter (where maker = 'gpt'), 0),
      'gptHelpers', (limits->>'gptHelpers')::bigint - coalesce(max(busy) filter (where maker = 'gptHelpers'), 0))
    from (${work} ${counts}) usage_by_maker) end from (select ${modelLimitsSql()} as limits offset 0) settings)`;
}

/** As for the server limit, later starts aren't proof a place was offered to a run subject to a maker limit. */
export function modelLimitedRunsSql() {
  const r = heartbeatRuns;
  return sql`select ${r.id} from ${r} ${modelJoins()} where ${r.status} = 'queued' and ${modelLimitsSql()} is not null
    and ${limitedMakerSql(modelLimitsSql(), runModelMakerSql(), coderSql)} and ${ordinaryRunSql()}`;
}

/** All the cards or one page of the watchdog in one read. Only the latter needs recent contention. */
export async function readModelWaits(db: Db, runIds: string[], since?: Date) {
  const waiting = new Map<string, ModelMaker>(), r = heartbeatRuns;
  const rows = await db.select({ id: r.id, maker: runModelMakerSql(), coder: coderSql, room: modelRoomSql(),
    ...(since ? { watch: modelSlotWatchSql() } : {}),
    recent: since ? modelRoomSql(since) : sql<null>`null` }).from(r)
    .innerJoin(agents, and(eq(agents.id, r.agentId), eq(agents.companyId, r.companyId)))
    .leftJoin(issues, runTaskSql())
    // The watch already read a queued page. Keep ordinary runs that dispatch just started in the grace set too.
    .where(and(inArray(r.id, runIds), since ? undefined : sql`${r.status} = 'queued'`, ordinaryRunSql()));
  // Recheck in the same snapshot as room: the last limit may have cleared since the page read.
  const changedAt = rows[0]?.watch?.changedAt;
  if (since && changedAt && changedAt > since.getTime()) {
    return { waiting, settling: false, change: { at: changedAt, ordinary: new Set(rows.map(row => row.id)) } };
  }
  let settling = false;
  for (const { id, maker, coder, room, recent } of rows) {
    if (!maker) continue;
    if (!hasModelRoom(room, maker, coder)) waiting.set(id, maker);
    else if (!hasModelRoom(recent, maker, coder)) { waiting.set(id, maker); settling = true; }
  }
  return { waiting, settling };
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

// Read the switch with the agent check, so even an owned-only controller takes no extra lock or read when off.
const checkModelsSql = () => runSlotShare() === null ? sql<boolean>`false` : sql<boolean>`${modelLimitsSql()} is not null`;

export async function assertAgentLocalRunSlotFree(tx: Pick<Db, "select">, run: ClaimingRun) {
  const [row] = await tx
    .select({
      checkModels: checkModelsSql(),
      limit: maxConcurrentRunsSql(),
      count: sql<number>`(SELECT count(*)::int FROM ${heartbeatRuns} WHERE ${runningCountWhereSql(run)})`,
    })
    .from(agents)
    .where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!row) return null;
  const count = Number(row.count ?? 0);
  const limit = Number(row.limit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  return row;
}

// The probe ended its transaction. At the last slot check, try again and take the FK's
// row lock without waiting. A Pause may have committed since the probe, leaving both
// locks free but the agent stopped (same readiness test as readRunsWaitingForSlot).
function claimAgentSql(agentId: string) {
  return sql`and ${agents.lifecycleState} = 'ready' and ${agents.status} not in ('paused', 'terminated', 'pending_approval')
    and ${tryAgentStartSql(agentId)} for key share skip locked`;
}

export async function assertNoExternalOverlapAndRunSlotFree(
  tx: ExternalAdmissionTransaction,
  run: ClaimingRun,
  atWork?: number,
): Promise<{ guaranteed: boolean }> {
  // Without server or model admission the combined read is already the last check.
  const localOnly = serverRunLimit() === null && runSlotShare() === null;
  const rows = await tx.execute<{
    checkModels: boolean;
    hasHold: boolean;
    hasMuse: boolean;
    dotBindingId: string | null;
    hasClaimed: boolean;
    runningCount: number;
    agentLimit: number | null;
  }>(sql`
    SELECT
      ${externalOverlapSubqueriesSql(run.companyId, run.agentId)},
      ${checkModelsSql()} AS "checkModels",
      (
        SELECT count(*)::int FROM ${heartbeatRuns}
        WHERE ${runningCountWhereSql(run)}
      ) AS "runningCount",
      (
        SELECT ${maxConcurrentRunsSql()} FROM ${agents}
        WHERE ${agents.id} = ${run.agentId} AND ${agents.companyId} = ${run.companyId}
        ${localOnly ? claimAgentSql(run.agentId) : sql.empty()}
      ) AS "agentLimit"
  `);
  const row = extractSingleSqlRow<{
    checkModels: boolean;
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
  if (row.agentLimit == null) throw new AgentRowHeld(run.agentId);
  const count = Number(row.runningCount ?? 0);
  const limit = Number(row.agentLimit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  // The combined read cannot see claims committed while waiting for the server lock.
  const place = localOnly ? { guaranteed: false } : await assertServerRunSlotFree(tx, run, row.checkModels);
  if (atWork !== undefined && serverRunLimit() !== null) await assertStillItsTurn(tx, run, atWork);
  return place;
}

/** Fork: the line gave the place to an agent with this many runs at work. Under the lock of the server limit no other server starts one meanwhile. */
async function assertStillItsTurn(tx: Pick<Db, "select">, run: ClaimingRun, atWork: number) {
  const [row] = await tx.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns).where(runningCountWhereSql(run));
  if (Number(row?.count ?? 0) > atWork) throw new AgentRunSlotsFull(run.agentId, Number(row!.count), atWork + 1);
}

export async function assertAgentRunSlotFree(tx: Pick<Db, "select" | "execute">, run: ClaimingRun) {
  const agent = await assertAgentLocalRunSlotFree(tx, run);
  if (agent) await assertServerRunSlotFree(tx, run, agent.checkModels);
}

/** Fork: `guaranteed` says that no ordinary place was left and the run takes one of its agent's reserved ones. */
export async function assertServerRunSlotFree(tx: Pick<Db, "select" | "execute">, run: Pick<ClaimingRun, "id" | "agentId">,
  checkModels = runSlotShare() !== null): Promise<{ guaranteed: boolean }> {
  const limit = serverRunLimit();
  // Reserved and unlimited claims skip the server lock, not a waiting change to their agent.
  const limited = (limit !== null || checkModels) && !(await readReservedRunIds(tx, [run.id])).has(run.id);
  if (limited) await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
  // A separate READ COMMITTED statement sees claims committed while we waited. Never wait
  // for one agent under the lock shared by every server's claims.
  // Fork: a full server still has room for a run with a reserved place; its agent's running runs are counted in this
  // statement, under the lock.
  const bounded = limited && limit !== null;
  const [slot] = await tx.execute<{ at_capacity: boolean; ordinary: boolean; agent_id: string | null }>(sql`select ordinary,
    ${bounded ? sql`not (ordinary or exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${run.id} and ${reservedPlaceFreeSql()}))`
      : sql`false`} as at_capacity,
    (select ${agents.id} from ${agents} where ${agents.id} = ${run.agentId} ${claimAgentSql(run.agentId)}) as agent_id
    from (select ${bounded ? serverRunHasRoomSql(limit) : sql`true`} as ordinary offset 0) places`);
  if (slot.at_capacity) throw new ServerRunSlotsFull("The server has no free run slots.");
  if (!slot.agent_id) throw new AgentRowHeld(run.agentId);
  const place = { guaranteed: !slot.ordinary };
  if (!limited || !checkModels) return place;
  const r = heartbeatRuns;
  const [held] = await tx.execute(sql`select 1 from (
      select ${runModelMakerSql()} as maker, ${coderSql} as coder from ${r} ${modelJoins()} where ${r.id} = ${run.id}
        and not (${askedByPersonSql(sql`${r.companyId}`, sql`${r.id}`)}) offset 0
    ) wanted cross join lateral (select ${modelRoomSql(undefined, sql`wanted.maker`)} as room offset 0) slots
    where (room ->> wanted.maker)::bigint <= 0
      or (wanted.coder and (room ->> (wanted.maker || 'Helpers'))::bigint <= 0)`);
  if (held) throw new ModelRunSlotsFull("This model has no free run slots.");
  return place;
}
