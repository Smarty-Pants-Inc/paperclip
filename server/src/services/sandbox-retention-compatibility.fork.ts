// A rollback can meet these records even though this server doesn't write
// them. Keep the decision in SQL so listing, settlement and dispatch agree.
import { and, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import { prepareOwedWarmSandboxStop } from "./sandbox-stop-and-retain.js";

/** Not a provider receipt: the attempt was replaced by a durable stop. */
export const STOP_QUEUED = Symbol("stop queued");

type Lease = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "provider" | "providerLeaseId" | "heartbeatRunId">;

// Keep correlated columns inside SQL fragments: on a single-table SELECT,
// Drizzle strips the qualifier from bare projection columns.
const sameBox = () => sql`held.company_id = ${environmentLeases.companyId}
    and held.provider_lease_id = ${environmentLeases.providerLeaseId}
    and held.provider is not distinct from ${environmentLeases.provider}`;

// Mirror hasBoundRemoteStopReceipt, not a provider's unbound state string.
const destroyed = () => sql`exists (select 1 from environment_leases held where ${sameBox()}
  and held.provider <> 'local' and held.heartbeat_run_id is not null
  and held.metadata#>>'{remoteExecutionTermination,state}' = 'destroyed'
  and held.metadata->'remoteExecutionTermination' @> jsonb_build_object(
    'schema', 'paperclip.remote-termination.v1', 'state', 'destroyed',
    'companyId', held.company_id, 'leaseId', held.id, 'runId', held.heartbeat_run_id,
    'provider', held.provider, 'providerLeaseId', held.provider_lease_id))`;

// The writer uses Date.toISOString(). A missing deadline means the hold was
// released. A present but unreadable one must neither expire nor break the
// batch. Check calendar days too, before casting (also on PostgreSQL 15).
function homeDeadline() {
  const until = sql`held.metadata#>>'{nativeHomeLeftOut,until}'`;
  return sql`case
    when jsonb_typeof(held.metadata->'nativeHomeLeftOut') <> 'object' then 'infinity'::timestamptz
    when held.metadata#>'{nativeHomeLeftOut,until}' is null then null
    when ${until} ~ '^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{3})?Z$'
      and left(${until}, 4) <> '0000' then case
        when substring(${until}, 9, 2)::int <= extract(day from
          (left(${until}, 7) || '-01')::date + interval '1 month - 1 day')
        then (${until})::timestamptz
        else 'infinity'::timestamptz end
    else 'infinity'::timestamptz end`;
}

/** Last deadline across all leases. Invalid deadlines hold without arming a timer. */
export const homeDeadlineSql = () => sql`(select max(${homeDeadline()}) from environment_leases held
  where ${sameBox()} and held.metadata ? 'nativeHomeLeftOut')`;

// The session that *worked* here counts, not a start that only failed to
// open a save. A later conversation on this box can have a good save.
export function sandboxRetentionSql(now?: Date) {
  return sql<"home" | "conversation" | null>`case
    when ${environmentLeases.providerLeaseId} is null or ${destroyed()} then null
    when ${homeDeadlineSql()} > ${now ? sql`${now.toISOString()}::timestamptz` : sql`now()`} then 'home'
    when exists (select 1 from environment_leases held where ${sameBox()} and (
      jsonb_typeof(held.metadata->'reusableSandboxKeptAfterReplacement') <> 'object'
      or held.metadata#>'{reusableSandboxKeptAfterReplacement,onlyCopy}' <> 'false'::jsonb
      or held.metadata->'lastCopyOfLostConversation' <> 'false'::jsonb)) then 'conversation'
    when exists (select 1 from environment_leases held
      join heartbeat_runs worked on worked.company_id = held.company_id and worked.id = held.heartbeat_run_id
      left join native_run_finalizations started on started.company_id = worked.company_id and started.run_id = worked.id
      join heartbeat_runs later on later.company_id = worked.company_id and later.native_session_id = worked.native_session_id
      join native_run_finalizations lost on lost.company_id = later.company_id and lost.run_id = later.id
      where ${sameBox()}
        and started.failure_detail->>'savedConversationUnread' is null
        and (lost.failure_detail->>'savedConversationUnread' = 'lost'
          or jsonb_typeof(lost.failure_detail->'savedConversationUnread') <> 'string')) then 'conversation'
    end`;
}

export async function sandboxRetention(db: Pick<Db, "select">, lease: Lease, now?: Date) {
  if (!lease.providerLeaseId) return null;
  const [row] = await db.select({ reason: sandboxRetentionSql(now) }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id)));
  return row?.reason ?? null;
}

/** True always vetoes removal, even if the stop was already confirmed or
 * another owner won the race. Never take over a different cleanup attempt. */
export async function keepSandboxForNewerServer(db: Db, lease: Lease,
  options: { claimAttemptId?: unknown; condition?: SQL; operatorDiscard?: boolean } = {}) {
  if (options.operatorDiscard || !lease.providerLeaseId) return false;
  const [current] = await db.select({ row: environmentLeases, reason: sandboxRetentionSql() }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId)));
  if (!current?.reason) return false;
  const { row, reason } = current;
  if (row.provider === lease.provider && row.providerLeaseId === lease.providerLeaseId && row.heartbeatRunId === lease.heartbeatRunId) {
    const stopping = await prepareOwedWarmSandboxStop(db, row, {
      claimAttemptId: options.claimAttemptId, retention: reason, condition: options.condition,
    });
    // A failed CAS must return the attempt through the retry path, not
    // signal that a new stop has taken ownership of its claim.
    if (!stopping && row.status === "pending_cleanup" && options.claimAttemptId) {
      throw new Error("Could not transfer the removal claim to a retained stop.");
    }
  }
  return true;
}

type Removal = { claimAttemptId?: unknown; operatorDiscard?: boolean; allocationLocked?: boolean };

/**
 * A second look alone races a publisher on another server. The allocation
 * lock excludes inserts. SHARE locks exclude updates to *every* lease of
 * the box and the finalizations on which the newer server records loss.
 * Read again in a separate statement after waiting for any earlier writer.
 * Send under the lock, but do not await the reply there: a second run
 * renews its execution lease on the coordinator, and the cleanup itself
 * renews its claim on the lease. Neither can wait for a slow provider.
 */
export async function dispatchSandboxRemoval<T>(db: Db, lease: Lease, options: Removal,
  dispatch: () => Promise<T>): Promise<T | typeof STOP_QUEUED> {
  if (options.operatorDiscard || !lease.providerLeaseId) return dispatch();
  const send = (connection: Db) => connection.transaction(async (tx): Promise<{ reply: Promise<T> } | typeof STOP_QUEUED> => {
    // A controller can freeze between sending and COMMIT. Bound the idle
    // transaction on the database side, preserving any stricter setting.
    await tx.execute(sql`select set_config('idle_in_transaction_session_timeout',
      least(nullif(setting::int, 0), 2000)::text, true) from pg_settings
      where name = 'idle_in_transaction_session_timeout'`);
    if (!options.allocationLocked) await lockLeaseAllocation(tx, lease);
    const matches = sql`l.company_id = ${lease.companyId} and l.provider_lease_id = ${lease.providerLeaseId}
      and l.provider is not distinct from ${lease.provider}`;
    // Match startup cleanup's coordinator-before-lease lock order. Only
    // observed starts with no result can write a lost-save decision.
    await tx.execute(sql`select 1 from native_run_finalizations f where f.company_id = ${lease.companyId}
      and f.phase = 'observed' and f.result_id is null and f.run_id in (select later.id from environment_leases l
        join heartbeat_runs worked on worked.company_id = l.company_id and worked.id = l.heartbeat_run_id
        join heartbeat_runs later on later.company_id = worked.company_id and later.native_session_id = worked.native_session_id
        where ${matches})
      order by f.run_id for share`);
    await tx.execute(sql`select 1 from environment_leases l where ${matches} order by l.id for share`);
    if (await keepSandboxForNewerServer(tx as unknown as Db, lease, options)) return STOP_QUEUED;
    // The callback must issue the RPC synchronously. Keep the promise
    // inside a plain object so the transaction does not adopt it. Observe
    // an early rejection even if COMMIT fails; the caller awaits the original.
    const reply = dispatch();
    void reply.catch(() => undefined);
    return { reply };
  });
  const sent = options.allocationLocked ? await send(db) : await withDedicatedDbConnection(db, send);
  return sent === STOP_QUEUED ? STOP_QUEUED : sent.reply;
}
