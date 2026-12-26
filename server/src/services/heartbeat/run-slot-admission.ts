import { agents, agentWakeupRequests, companies, companyMemberships, heartbeatRuns, issues, issueThreadInteractions, userCompanyPreferences, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, inArray, notInArray, or, sql, type SQL } from "drizzle-orm";
import type { AnyPgColumn } from "drizzle-orm/pg-core";
import {
  externalOverlapSubqueriesSql,
  extractSingleSqlRow,
  resolveExternalOverlapCheck,
  type ExternalAdmissionTransaction,
} from "../../modules/external-agents/index.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerProcessStamp } from "../controller-process-identity.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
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

const EXTRA_PLACES_ENV = "PAPERCLIP_SERVER_CARD_ANSWER_EXTRA_RUNS";
let extraPlacesWarned = false;

/**
 * Fork: how many runs that take a person's card answer may run beside the run limits at once, on the whole server. 0, the default, is off.
 * It is read at every pass and every claim, never kept, so a change holds from the next one on. Anything but a whole number is 0.
 */
export function cardAnswerExtraRuns(): number {
  const value = process.env[EXTRA_PLACES_ENV];
  if (value === undefined || value === "") return 0;
  const places = Number(value);
  if (!/[^0-9]/.test(value) && Number.isSafeInteger(places)) return places;
  if (!extraPlacesWarned) {
    extraPlacesWarned = true;
    logger.warn(`${EXTRA_PLACES_ENV} is not a whole number; no run starts beside the limits`);
  }
  return 0;
}

// Fork: a run that started on an extra place says so in its controller stamp. Each claim writes the stamp anew and a run that is given back
// loses it, so the mark is true exactly as long as that start lasts. It needs no look at the answer, which may be settled by then.
const EXTRA_PLACE_KEY = "extraPlace";
/** Correlated to heartbeatRuns: the run stands on an extra place. Like a member's own agent's run it is outside every count of a run limit. */
export const onExtraPlaceSql = () => sql<boolean>`coalesce(${heartbeatRuns.controllerProcess} ->> ${sql.raw(`'${EXTRA_PLACE_KEY}'`)}, '') = 'true'`;

/** What a claim adds after legacyControllerClaim: the mark, or none (a native run keeps the stamp of its last claim). */
export function claimedPlace(runtimeMode: string, extraPlace: boolean) {
  const mark = { [EXTRA_PLACE_KEY]: true };
  if (runtimeMode !== "native") return extraPlace ? { controllerProcess: { ...currentControllerProcessStamp(), ...mark } } : {};
  const kept = sql`${heartbeatRuns.controllerProcess} - ${sql.raw(`'${EXTRA_PLACE_KEY}'`)}`;
  return { controllerProcess: extraPlace ? sql`coalesce(${kept}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` : kept };
}

// Fork: `besides` is room beside the limit. Then every running run is counted, not only as many as the limit.
export function serverRunHasRoomSql(limit: number, besides?: SQL) {
  const most = besides ? sql.empty() : sql` limit ${limit}::bigint`;
  return sql<boolean>`(select count(*) < ${limit}::bigint${besides ? sql` + ${besides}` : sql.empty()} from (
    select 1 from ${companies} cross join lateral (
      select 1 from ${heartbeatRuns}
      where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running'
        and not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)} and not ${onExtraPlaceSql()}${most}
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
  // A member's own agent's runs do not count toward the limit (memberOwnAgentSql). Fork: nor does one on an extra place.
  const ownAgent = sql`(${memberOwnAgentSql(r.companyId, r.agentId)} or ${onExtraPlaceSql()})`;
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
  const { notSuperseded, readyAgain } = supersessionSql(); // Fork: shared with reservedPlaceFreeSql.
  return sql<boolean>`(${r.status} = 'queued'
    and ((${memberOwnAgentSql(r.companyId, r.agentId)} and (${notSuperseded} or ${readyAgain}))
      or (${notSuperseded} and exists (select 1 from ${i}
      where ${i.companyId} = ${r.companyId} and ${i.conversationAgentId} = ${r.agentId} and ${i.assigneeAgentId} = ${r.agentId}
        and ${i.conversationUserId} is not null
        and ${i.id} = coalesce(${r.issueId}, ${r.nativeIssueId}, ${contextId})
        and (${r.issueId} is null or ${r.issueId} = ${i.id}) and (${r.nativeIssueId} is null or ${r.nativeIssueId} = ${i.id})
        and (${r.contextSnapshot} ->> 'issueId' is null or ${r.contextSnapshot} ->> 'issueId' = ${i.id}::text)))))`;
}

/**
 * Fork: correlated to heartbeatRuns: the run's task holds a card answer that a person gave this agent and that no run has taken yet.
 * An answer never joins another run. It has a waiting run of its own, or it is saved behind the run that the task has already, which
 * may wait for another reason: then that run takes it. Only an answer of an active member who has an agent of their own counts,
 * not one that an agent gave. A claimed answer is taken. A saved one lets the task's next run pass, and none after that has started, so
 * one that stays behind gives one pass and no more.
 */
function holdsPersonsAnswerSql() {
  const r = heartbeatRuns, w = agentWakeupRequests, card = issueThreadInteractions;
  const cardId = canonicalExecutionUuid(sql`${w.payload} ->> 'interactionId'`);
  // A verdict on some of a list's items. The wake names the items that it brings, and each saved item says who decided it: that is the proof,
  // also when somebody else has decided the rest since and so has closed the card.
  const items = sql`${card.result} -> 'items'`;
  const partial = sql`(${card.kind} = 'request_item_verdicts' and ${w.payload} ->> 'interactionStatus' = 'pending' and ${card.status} in ('pending', 'answered')
    and jsonb_typeof(${w.payload} -> 'newlyResolvedItemIds') = 'array'
    and exists (select 1 from jsonb_array_elements(case when jsonb_typeof(${items}) = 'array' then ${items} else '[]'::jsonb end) item
      where item ->> 'resolvedByUserId' = ${w.requestedByActorId} and item ->> 'resolvedByAgentId' is null
        and item ->> 'verdict' in ('approve', 'reject', 'defer')
        and (${w.payload} -> 'newlyResolvedItemIds') ? (item ->> 'id')))`;
  // Keep the card primary key typed and reject malformed ids without casting them.
  return sql<boolean>`exists (select 1 from ${w} inner join ${card} on ${card.id} = ${cardId} and ${card.companyId} = ${w.companyId}
    where ${w.companyId} = ${r.companyId} and ${w.payload} ->> 'issueId' = ${r.issueId}::text and ${card.issueId} = ${r.issueId}
    and ${w.status} in ('queued', 'deferred_issue_execution') and ${w.agentId} = ${r.agentId} and ${w.requestedByActorType} = 'user'
    and ${w.payload} ->> 'mutation' = 'interaction'
    and ((${w.payload} ->> 'interactionStatus' = ${card.status} and ${card.status} in ('accepted', 'answered', 'rejected') and ${card.resolvedByUserId} = ${w.requestedByActorId}
      and ${card.resolvedByAgentId} is null and ${card.resolvedAt} is not null) or ${partial})
    and ${memberWithOwnAgentSql(w.companyId, w.requestedByActorId)}
    and case ${w.status} when 'queued' then ${w.id} = ${r.wakeupRequestId}
      else ${w.runId} is null and not exists (select 1 from ${r} as begun where begun.company_id = ${r.companyId} and begun.issue_id = ${r.issueId}
        and begun.agent_id = ${r.agentId} and begun.started_at > ${w.requestedAt}) end)`;
}

/** Fork: how many runs stand on an extra place now. Not correlated: one read for a whole pass. */
const extraPlacesTakenSql = () => sql`(select count(*) from ${companies} cross join lateral (select 1 from ${heartbeatRuns}
    where ${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'running' and ${onExtraPlaceSql()}) as on_extra_place)`;

/**
 * Fork: correlated to heartbeatRuns: a queued run that holds a person's card answer while an extra place is free (cardAnswerExtraRuns). On such a
 * place it runs beside the server's limit, the reserved places and its process's own limit. It is counted in none of them, so it takes nobody's
 * place. The claim asks again under the server's admission lock. Without extra places it is false, and no card is read.
 */
export function extraPlaceFreeSql(places = cardAnswerExtraRuns()) {
  if (places === 0) return sql<boolean>`false`;
  const { notSuperseded, readyAgain } = supersessionSql();
  return sql<boolean>`(${heartbeatRuns.status} = 'queued' and (${notSuperseded} or ${readyAgain}) and ${extraPlacesTakenSql()} < ${places}::bigint
    and ${holdsPersonsAnswerSql()})`;
}

/** Fork: the runs that go first: the reserved ones, and those that an extra place is free for. */
export const priorityRunSql = () => cardAnswerExtraRuns() === 0 ? reservedRunSql() : sql<boolean>`(${reservedRunSql()} or ${extraPlaceFreeSql()})`;

export async function extraPlaceFree(db: Pick<Db, "select">, runId: string) {
  if (cardAnswerExtraRuns() === 0) return false;
  return (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), extraPlaceFreeSql()))).length > 0;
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

/** Fork: of these queued runs, the ones the server run limit does not hold now. With `placeFreeSince`, for a report about lost starts, an
 * answer's run counts as held: how long an extra place has been free is not known. */
export async function readRunIdsPassingServerLimit(db: Pick<Db, "select">, runIds: string[], placeFreeSince?: Date) {
  if (runIds.length === 0) return new Set<string>();
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), or(placeFreeSince ? reservedRunSql() : priorityRunSql(), reservedPlaceFreeSql(placeFreeSince))));
  return new Set(rows.map(({ id }) => id));
}

export async function readReservedRunIds(db: Pick<Db, "select">, runIds: string[], rule = reservedRunSql()) {
  if (runIds.length === 0) return new Set<string>();
  const rows = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, runIds), rule));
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
  extraPlaceOnly = false,
): Promise<boolean> {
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
  if (row.agentLimit == null) return false;
  const count = Number(row.runningCount ?? 0);
  const limit = Number(row.agentLimit);
  if (count >= limit) throw new AgentRunSlotsFull(run.agentId, count, limit);
  // The combined read cannot see claims committed while waiting for the server lock.
  return assertServerRunSlotFree(tx, run, extraPlaceOnly);
}

export async function assertAgentRunSlotFree(tx: Pick<Db, "select" | "execute">, run: ClaimingRun) {
  if (await assertAgentLocalRunSlotFree(tx, run)) await assertServerRunSlotFree(tx, run);
}

/** Fork: true when the run starts on an extra place; the claim then marks it (claimedPlace). `extraPlaceOnly`: its process is full, so it may start on
 * no other place. */
export async function assertServerRunSlotFree(tx: Pick<Db, "select" | "execute">, run: Pick<ClaimingRun, "id">, extraPlaceOnly = false): Promise<boolean> {
  if (serverRunLimit() === null && !extraPlaceOnly) return false;
  // A reserved run passes whether or not there is room, so it does not wait for the admission lock.
  if ((await readReservedRunIds(tx, [run.id])).has(run.id)) return false;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:heartbeat:server-run-slot-admission', 0))`);
  // A separate READ COMMITTED statement sees claims committed while we waited.
  if (await extraPlaceFree(tx, run.id)) return true;
  // Fork: a full server still has room for a run with a reserved place; its agent's running runs are counted in this
  // statement, under the lock.
  if (extraPlaceOnly || await serverRunAtCapacity(tx, run.id)) throw new ServerRunSlotsFull("The server has no free run slots.");
  return false;
}
