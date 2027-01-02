// A rollback can meet these records even though this server doesn't write
// them. Keep the decision in SQL so listing, settlement and dispatch agree.
import { and, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { prepareOwedWarmSandboxStop } from "./sandbox-stop-and-retain.js";

/** Not a provider receipt: the attempt was replaced by a durable stop. */
export const STOP_QUEUED = Symbol("stop queued");

type Lease = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "providerLeaseId" | "heartbeatRunId">;

// The writer uses Date.toISOString(). A missing deadline means the hold was
// released. A present but unreadable one must neither expire nor break the
// batch. Check calendar days too, before casting (also on PostgreSQL 15).
function homeHeldSql(now?: Date) {
  const until = sql`held.metadata#>>'{nativeHomeLeftOut,until}'`;
  return sql`case
    when jsonb_typeof(held.metadata->'nativeHomeLeftOut') <> 'object' then true
    when held.metadata#>'{nativeHomeLeftOut,until}' is null then false
    when ${until} ~ '^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{3})?Z$'
      and left(${until}, 4) <> '0000' then case
        when substring(${until}, 9, 2)::int <= extract(day from
          (left(${until}, 7) || '-01')::date + interval '1 month - 1 day')
        then (${until})::timestamptz > ${now ? sql`${now.toISOString()}::timestamptz` : sql`now()`}
        else true end
    else true end`;
}

// The session that *worked* here counts, not a start that only failed to
// open a save. A later conversation on this box can have a good save.
export function sandboxRetentionSql(now?: Date) {
  // Keep correlated columns inside SQL fragments: on a single-table
  // SELECT, Drizzle strips the qualifier from bare projection columns.
  const sameBox = sql`held.company_id = ${environmentLeases.companyId}
    and held.provider_lease_id = ${environmentLeases.providerLeaseId}`;
  const sameProvider = sql`held.provider is not distinct from ${environmentLeases.provider}`;
  return sql<"home" | "conversation" | null>`case
    when ${environmentLeases.providerLeaseId} is null or exists (
      select 1 from environment_leases held where ${sameBox}
        and held.metadata#>>'{remoteExecutionTermination,state}' = 'destroyed') then null
    when exists (select 1 from environment_leases held where ${sameBox}
      and held.metadata ? 'nativeHomeLeftOut' and ${homeHeldSql(now)}) then 'home'
    when exists (select 1 from environment_leases held where ${sameBox} and (
      jsonb_typeof(held.metadata->'reusableSandboxKeptAfterReplacement') <> 'object'
      or held.metadata#>'{reusableSandboxKeptAfterReplacement,onlyCopy}' <> 'false'::jsonb
      or held.metadata->'lastCopyOfLostConversation' <> 'false'::jsonb)) then 'conversation'
    when exists (select 1 from environment_leases held
      join heartbeat_runs worked on worked.company_id = held.company_id and worked.id = held.heartbeat_run_id
      left join native_run_finalizations started on started.company_id = worked.company_id and started.run_id = worked.id
      join heartbeat_runs later on later.company_id = worked.company_id and later.native_session_id = worked.native_session_id
      join native_run_finalizations lost on lost.company_id = later.company_id and lost.run_id = later.id
      where ${sameBox} and ${sameProvider}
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
  if (row.providerLeaseId === lease.providerLeaseId && row.heartbeatRunId === lease.heartbeatRunId) {
    await prepareOwedWarmSandboxStop(db, row, {
      claimAttemptId: options.claimAttemptId, retention: reason, condition: options.condition,
    });
  }
  return true;
}
