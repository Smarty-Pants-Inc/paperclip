import { and, asc, eq, inArray, ne, sql, type SQL } from "drizzle-orm";
import { agents, aiConnectionPools, aiProviderDefaults, authUsers, connectionGrants, heartbeatRuns, toolConnections, type Db } from "@paperclipai/db";
import type { AiConnectionBinding } from "@paperclipai/shared";
import { lockAgentRuntimeEvents } from "../agent-runtime-locks.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";

/** How work goes on after a wait, and when an account counts as refused: so many tasks, over so long, and one test in that time. */
export const connectionPacing = { perMinute: 10, tasks: 3, interval: 15 * 60_000 } as const;
export type WorkHold = { since: string; by: string };
/** An account that refuses every call since then (account-refusal.ts). `next` is when the next test is due and `probe` the run of the
 * last one. After a hold by hand only an answer later than `lifted` ends the wait. `blocked` is there when tasks that were blocked
 * even earlier belong to it, too. */
export type AccountWait = { open: true; id: string; since: number; next: number; probe?: string; lifted?: number; blocked?: number };
/** A fixed account, a choice among pool members, or one pinned member. A pin is not a
 * candidate for failover or automatic refusal probes, but it needs a live grant too. */
export type ConnectionWait = {
  connectionIds: string[];
  grantId?: string;
  /** Not tied to one account yet. `open` are the accounts that could work when the run looked, and still didn't suit it. */
  pool?: { id: string; revision: number; open: string[] };
  pin?: { poolId: string; grantId: string };
};

/** An account change detaches the old owner, not the fact that this is waiting work.
 * Even if the next account disconnects before dispatch, this isn't a fresh start. */
export const detachConnectionWait = sql`case when ${heartbeatRuns.resultJson} ? 'connectionWait'
  and not ${sameConnectionWait()}
  then jsonb_set(${heartbeatRuns.resultJson}, '{connectionWait}', '{"connectionIds":[]}'::jsonb)
  else ${heartbeatRuns.resultJson} end`;

/** Does the saved wait still belong to this agent's current binding? Use the same
 * predicate on selection and update, including on a stale Retry, so a concurrent
 * lift, revoke or move can never turn an undated hold into an unconditional start.
 * Dispatch checks the actual account again, including server-chosen overrides. */
export function sameConnectionWait() {
  const wait = sql`${heartbeatRuns.resultJson}->'connectionWait'`;
  const binding = sql`a.runtime_config->'aiConnection'`;
  return sql`exists (select 1 from agents a
    where a.company_id = ${heartbeatRuns.companyId} and a.id = ${heartbeatRuns.agentId}
      and case ${binding}->>'mode'
        when 'router' then ${binding}->>'connectionId' = coalesce(${wait}#>>'{pin,poolId}', ${wait}#>>'{pool,id}')
        when 'responsible_user' then exists (select 1 from ai_provider_defaults d
          where d.company_id = a.company_id and d.user_id = ${heartbeatRuns.responsibleUserId}
            and d.provider = ${binding}->>'provider' and d.grant_id = (${wait}->>'grantId')::uuid)
        else ${binding}->>'grantId' = ${wait}->>'grantId'
          and (${wait}->'connectionIds') ? (${binding}->>'connectionId')
      end)`;
}

export function workHold(config: Record<string, unknown>): WorkHold | null {
  const hold = config.aiWorkHold as Partial<WorkHold> | undefined;
  if (!hold) return null;
  if (typeof hold.since !== "string" || typeof hold.by !== "string") throw new Error("Invalid work hold");
  return { since: hold.since, by: hold.by };
}

export function holdMessage(hold: WorkHold) {
  return `New work on this AI account is on hold, set by ${hold.by}. This work continues once the hold is lifted. Replies wait too.`;
}

export function accountWait(config: Record<string, unknown>, grantId: string): AccountWait | null {
  const state = (config.aiRefusals as Record<string, Partial<AccountWait>> | undefined)?.[grantId];
  return state?.open === true ? state as AccountWait : null;
}

/** Whether work has to wait for this connection now, or for this account on it. */
export const workWaits = (config: Record<string, unknown>, grantId?: string) => Boolean(workHold(config) ?? (grantId && accountWait(config, grantId)));

const refusedAccounts = (config: Record<string, unknown>) => Object.keys(config.aiRefusals ?? {}).filter(grantId => accountWait(config, grantId));

export const ACCOUNT_WAIT_MESSAGE = "The AI account refuses every call. This work continues by itself once the account answers.";

/** Wakes the worker that opens, tests and ends the waits of refused accounts. */
export async function signalAccounts(tx: Db, companyId: string) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.providerLimitResume, JSON.stringify({ companyId }));
}

/** The settings of these AI connections. A removed one is left out: nobody can lift its hold, so it holds nothing new. */
export async function readConnections(db: Db, companyId: string, connectionIds: string[]) {
  const rows = connectionIds.length === 0 ? [] : await db.select({ id: toolConnections.id, config: toolConnections.config }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai"),
      inArray(toolConnections.id, connectionIds), ne(toolConnections.status, "archived")));
  return new Map(rows.map(row => [row.id, row.config]));
}

/** The account that a run with this binding uses today. It only looks up ids: a missing account is for the run's own setup to report. */
export async function boundAccount(db: Db, companyId: string, userId: string | null, binding: AiConnectionBinding) {
  if (binding.mode !== "responsible_user") return { connectionId: binding.connectionId, grantId: binding.grantId };
  const [own] = userId ? await db.select({ connectionId: connectionGrants.connectionId, grantId: connectionGrants.id })
    .from(aiProviderDefaults).innerJoin(connectionGrants, and(eq(connectionGrants.companyId, aiProviderDefaults.companyId),
      eq(connectionGrants.id, aiProviderDefaults.grantId)))
    .where(and(eq(aiProviderDefaults.companyId, companyId), eq(aiProviderDefaults.userId, userId),
      eq(aiProviderDefaults.provider, binding.provider))) : [];
  return own ?? null;
}

/** Replies and Retry can try a live refused account, never an unchanged
 * manual hold or disconnected grant. A changed binding must be rechecked,
 * and a pool may have another account by now: it decides when the run starts. */
export const keepConnectionWait = () => sql`(${heartbeatRuns.errorCode} is not distinct from 'connection_on_hold'
  and ${heartbeatRuns.resultJson} #> '{connectionWait,pool}' is null and ${sameConnectionWait()})`;

/** Orders a hold or a lift against the runs that begin to wait: whoever comes second sees what the first one wrote. */
export async function lockConnections(tx: Db, companyId: string, connectionIds: string[]) {
  return tx.select({ id: toolConnections.id, config: toolConnections.config }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai"), inArray(toolConnections.id, connectionIds)))
    .orderBy(asc(toolConnections.id)).for("no key update");
}

const waitsFor = (companyId: string, connectionId: string) => sql`r.company_id = ${companyId} and r.status = 'scheduled_retry'
  and (r.result_json #> '{connectionWait,connectionIds}' ? ${connectionId} or r.result_json #>> '{connectionWait,pool,id}' = ${connectionId})`;

export const ACCOUNT_GONE_MESSAGE = "The AI connection was removed or disconnected. This work continues when its agent uses another one.";
const activeAccount = (companyId: SQL, grantId: SQL) => sql`exists (select 1 from connection_grants g
  join tool_connections c on c.company_id = g.company_id and c.id = g.connection_id
  where g.company_id = ${companyId} and g.id = (${grantId})::uuid and g.status = 'active' and c.status = 'active' and c.enabled)`;
/** Only an unpinned pool may choose an alternative when the run starts. */
const waitedGrant = sql`coalesce(r.result_json #>> '{connectionWait,grantId}', r.result_json #>> '{connectionWait,pin,grantId}')`;
const accountThere = sql`(${waitedGrant} is null or ${activeAccount(sql`r.company_id`, waitedGrant)})`;

/** Whether runs can use this account: it wasn't removed, disconnected or switched off. */
export async function accountActive(db: Db, companyId: string, grantId: string) {
  const [row] = await db.execute(sql`select ${activeAccount(sql`${companyId}`, sql`${grantId}`)} as active`);
  return row?.active === true;
}

// Publish the earliest new deadline through the same transaction, never a local timer. An answer frees the work of its own
// account, and a lift the work of every account that isn't refused. `untied` is only the work that can take another account of its pool.
export async function releaseConnectionWork(tx: Db, companyId: string, connectionId: string, grantId?: string, untied = false) {
  await notifyScheduledRetryDispatch(tx, { companyId });
  await tx.execute(sql`
    with waiting as (
      select r.id, row_number() over (order by (i.scope = 'chat') desc nulls last, r.created_at, r.id) - 1 as ordinal
      from heartbeat_runs r left join issues i on i.company_id = r.company_id and i.id = r.issue_id
      where ${waitsFor(companyId, connectionId)} and r.scheduled_retry_at is null and ${accountThere}
        and ${grantId ? sql`r.result_json #>> '{connectionWait,grantId}' = ${grantId}` : sql`r.error_code is distinct from 'account_refused_wait'`}
        ${untied ? sql`and r.result_json #> '{connectionWait,pool}' is not null` : sql``}
    ), releases as (
      select id, now() + (ordinal / ${connectionPacing.perMinute}) * interval '1 minute' as due from waiting
    )
    update heartbeat_runs r set scheduled_retry_at = releases.due, updated_at = now(),
      context_snapshot = coalesce(r.context_snapshot, '{}'::jsonb) || jsonb_build_object('scheduledRetryAt', releases.due),
      error = null, error_code = null
    from releases where r.company_id = ${companyId} and r.id = releases.id and r.status = 'scheduled_retry'
      and r.scheduled_retry_at is null
  `);
}

/** Every run that waits for this connection, or only this one: it says why it waits now, and goes on when it doesn't have to. */
export async function settleConnectionWork(tx: Db, companyId: string, connection: { id: string; config: Record<string, unknown> }, runId?: string) {
  const waiting = sql`${waitsFor(companyId, connection.id)} ${runId ? sql`and r.id = ${runId}` : sql``}`;
  // Groups that have been let go but haven't started yet wait again, too.
  const wait = (error: string, code = "connection_on_hold") => sql`update heartbeat_runs r set scheduled_retry_at = null, error_code = ${code}, error = ${error}, updated_at = now()`;
  // The work of an account that is gone keeps waiting for another one, because starting it now would only fail.
  await tx.execute(sql`${wait(ACCOUNT_GONE_MESSAGE)} where ${waiting} and not ${accountThere}`);
  const hold = workHold(connection.config);
  // A task that isn't tied to one account of its pool looks at them again when it starts.
  if (hold) return void await tx.execute(sql`${wait(holdMessage(hold))} where ${waiting} and ${accountThere}
    and (r.scheduled_retry_at is null or r.result_json #> '{connectionWait,pool}' is null)`);
  const refused = refusedAccounts(connection.config);
  if (refused.length > 0) await tx.execute(sql`${wait(ACCOUNT_WAIT_MESSAGE, "account_refused_wait")} where ${waiting} and ${accountThere}
    and r.scheduled_retry_at is null and ${JSON.stringify(refused)}::jsonb ? (r.result_json #>> '{connectionWait,grantId}')`);
  await releaseConnectionWork(tx, companyId, connection.id);
}

/** After an account was removed, disconnected or switched off, and after it came back. */
export async function accountChanged(tx: Db, companyId: string, connectionId: string) {
  const [connection] = await lockConnections(tx, companyId, [connectionId]);
  if (!connection) return;
  if (connection.config.aiRefusals) await signalAccounts(tx, companyId);
  // Whatever changed, a task that isn't tied to this account asks its pool again, also while this one stays on hold.
  if (workHold(connection.config)) await releaseConnectionWork(tx, companyId, connectionId, undefined, true);
  await settleConnectionWork(tx, companyId, connection);
}

/** The accounts of a pool that could work now: signed in, switched on and not on hold. */
export async function openAccounts(db: Db, companyId: string, members: { binding: { connectionId: string; grantId: string } }[]) {
  const connections = await readConnections(db, companyId, members.map(({ binding }) => binding.connectionId));
  const open: string[] = [];
  for (const { binding: { connectionId, grantId } } of members) {
    const config = connections.get(connectionId);
    if (config && !workHold(config) && await accountActive(db, companyId, grantId)) open.push(grantId);
  }
  return open;
}

/** Whether somebody has edited the pool since this run looked at its accounts, or one of them came back. The caller has locked them. */
export async function poolChanged(tx: Db, companyId: string, pool: NonNullable<ConnectionWait["pool"]>) {
  const [saved] = await tx.select({ revision: aiConnectionPools.revision, config: aiConnectionPools.config }).from(aiConnectionPools)
    .where(and(eq(aiConnectionPools.companyId, companyId), eq(aiConnectionPools.id, pool.id)));
  if (!saved?.config.enabled) return false;
  return saved.revision !== pool.revision || (await openAccounts(tx, companyId, saved.config.members)).some(grantId => !pool.open.includes(grantId));
}

export async function setWorkHold(db: Db, companyId: string, connectionId: string, enabled: boolean,
  userId: string, agentId?: string) {
  const [actor] = agentId
    ? await db.select({ name: agents.name }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)))
    : await db.select({ name: authUsers.name }).from(authUsers).where(eq(authUsers.id, userId));
  const hold = { since: new Date().toISOString(), by: actor?.name || (agentId ? "an agent" : "an operator") };
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // In the same order as a sign-in, so that the two can't block each other.
    await lockAgentRuntimeEvents(tx, companyId, { allActive: true });
    const [row] = await lockConnections(tx, companyId, [connectionId]);
    if (!row || Boolean(row.config.aiWorkHold) === enabled) return;
    // What an account answered under the hold doesn't count. After the lift one task tests it, as before.
    const refusals = { ...row.config.aiRefusals as Record<string, AccountWait> };
    for (const grantId of refusedAccounts(row.config)) refusals[grantId] = { ...refusals[grantId]!, lifted: Date.now() };
    if (!enabled && row.config.aiRefusals) await signalAccounts(tx, companyId);
    await tx.update(toolConnections).set({
      config: enabled ? sql`${toolConnections.config} || ${JSON.stringify({ aiWorkHold: hold })}::jsonb`
        : sql`(${toolConnections.config} - 'aiWorkHold') || ${JSON.stringify(row.config.aiRefusals ? { aiRefusals: refusals } : {})}::jsonb`,
      updatedAt: new Date(),
    }).where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.id, connectionId)));
    await settleConnectionWork(tx, companyId, { id: connectionId, config: enabled ? { aiWorkHold: hold } : { aiRefusals: refusals } });
  });
}
