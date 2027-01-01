// What stays in storage while connection content deletion is off, and the limit on it.
//
// While PAPERCLIP_CONNECTION_CONTENT_DELETION is off (the default; content-deletion-policy.ts), the stored-object
// deletion queue deletes only rows queued as files (stored-object-deletion.ts, keepTraces). Every other queued row is
// kept, with its object: run logs, saved responses, and rows queued before those kinds existed ("asset"). Three actions
// add to them: deleting a company with no run history (its saved responses), removing a task (saved responses among
// its attachments), and removing one attachment that is a saved response.
//
// The instance's report (GET /api/instance/kept-storage) counts what is kept, by kind, with the bytes recorded when
// each row was queued, and the bytes reserved by company deletions claimed but not yet torn down (a claim and its
// teardown are separate steps). companies.deletion_reservations holds one entry per claim whose teardown has not
// finished, { claimId: bytes }: normally a teardown still running, but an entry outlives its teardown if the server
// stops during it, if its release fails, or if a restore copies it. The teardown that finishes queues the rows and
// deletes the company row, and every entry with it, in one transaction; a teardown that stops removes only its own
// entry. A later deletion of the company is charged nothing for the room its entries hold. Nothing else changes them: an archive,
// Emergency STOP or a status change does not stop a running teardown from queueing the bytes, and a second DELETE of
// the same company does not stop the first. Only one teardown of a company can queue its rows (the first to delete the
// company row; any other then finds no company), so a company counts once, at its largest entry.
// The limit refuses an action that would take what is kept past
// PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES, and says so. It never deletes anything: no run log, run record, session trace
// or saved response is touched to make room. While deletion is on, nothing is kept and the limit does not apply.
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { assets, companies, issueAttachments, storedObjectDeletions, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { conflict, HttpError } from "../../../errors.js";
import { logger } from "../../../middleware/logger.js";
import { CONNECTION_CONTENT_DELETION_VARIABLE, connectionContentDeletionDisabled } from "./content-deletion-policy.js";
import { assetKindSql, notTraceSql } from "./stored-object-deletion.js";

export const KEPT_STORAGE_LIMIT_VARIABLE = "PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES";
// 50 GiB.
export const DEFAULT_KEPT_STORAGE_LIMIT_BYTES = 50 * 1024 ** 3;
// One lock for every action that adds to what is kept, so two at once cannot both pass the limit.
const KEPT_STORAGE_LOCK = sql`select pg_advisory_xact_lock(hashtext('paperclip:kept-storage-limit'))`;

type Tx = Pick<Db, "select" | "execute">;
type WriteTx = Pick<Db, "select" | "execute" | "update">;
export type KeptAddition = { rows: number; bytes: number };
type KeptAction = "company_deletion" | "task_removal" | "attachment_removal";

/** The limit in bytes: the setting when it is a whole number of bytes (at most 2^53 - 1), else the default. */
export function keptStorageLimit(): { bytes: number; from: "setting" | "default"; invalidSetting: boolean } {
  const raw = process.env[KEPT_STORAGE_LIMIT_VARIABLE]?.trim();
  if (raw && /^\d+$/.test(raw) && Number.isSafeInteger(Number(raw))) return { bytes: Number(raw), from: "setting", invalidSetting: false };
  return { bytes: DEFAULT_KEPT_STORAGE_LIMIT_BYTES, from: "default", invalidSetting: !!raw };
}

// Parenthesized: notTraceSql is a conjunction.
const kept = sql`not (${notTraceSql})`;

/** One company's reserved bytes: its largest claim entry, as only one teardown of a company queues its rows. */
const companyReservedSql = (deletionReservations: SQL) =>
  sql`(select coalesce(max(entry.value::bigint), 0) from jsonb_each_text(${deletionReservations}) entry)`;

// Only the derived figures cross company boundaries. The marker and the sum must come
// from one statement snapshot: a lost charge invalidates the sum for all servers.
const usageTotals = sql`select coalesce(sum(kept_bytes), 0) as kept_bytes,
    coalesce(sum(reserved_bytes), 0) as reserved_bytes, count(reserved_bytes) as reservations,
    exists (select 1 from kept_storage_ready where ready) as ready
  from kept_storage_usage`;

async function readTotals(tx: Pick<Db, "execute">) {
  const [row] = await tx.execute(usageTotals);
  if (!row) throw usageUnavailable();
  const keptBytes = Number(row.kept_bytes);
  const reservedBytes = Number(row.reserved_bytes);
  return {
    ready: row.ready === true,
    totals: { keptBytes, reservedBytes, reservations: Number(row.reservations), bytes: keptBytes + reservedBytes },
  };
}

// Admissions precede their transaction's writes. Deferred triggers move the charge from
// reserved to kept at teardown commit, so other transactions see one or the other.
async function keptUsage(tx: Tx) {
  const usage = await readTotals(tx);
  if (!usage.ready) throw usageUnavailable();
  return usage.totals;
}

// Readiness belongs to this database client, not to a process that might start another server.
// Nothing in a request starts maintenance or waits for it while holding a transaction.
const ready = new WeakSet<Pick<Db, "transaction">>();

function usageUnavailable() {
  return new HttpError(503, "The kept-storage count is not ready. Try again later or contact an instance admin.",
    { code: "kept_storage_not_ready" });
}

function requireUsage(db: Pick<Db, "transaction">) {
  if (!ready.has(db)) throw usageUnavailable();
}

/**
 * Instance maintenance, once at server startup and before the standalone demo reseed claims.
 * An old table-by-table backup can restore the usage rows from a different moment than the rows
 * they count. Only a committed repair opens admission. Use a dedicated session so even a slow
 * count leaves the server's request pool free, including when it has just one connection.
 */
export async function reconcileKeptStorageUsage(db: Db) {
  const usage = await withDedicatedDbConnection(db, (connection) => connection.transaction(
    (tx) => reconcileKeptStorageUsageIn(tx), { isolationLevel: "read committed" },
  )).catch((error: unknown) => {
    // Database error text can include values from the rows being counted: log its code only.
    const code = failureCode(error);
    throw new Error(`Kept-storage repair failed${code ? ` (SQLSTATE or driver code ${code})` : ""}; fix the cause and restart before checked removals`);
  });
  ready.add(db);
  if (usage.changed) {
    logger.warn({ before: usage.before, after: usage.after },
      "Kept-storage usage differed from the kept queue and reservations; corrected the instance totals");
  }
}

/**
 * The code of a failed count, from the error or its causes: PostgreSQL's SQLSTATE, or, when the connection failed and
 * brought none, the driver's or the socket's own code (CONNECTION_CLOSED, ECONNRESET).
 */
function failureCode(error: unknown): string | null {
  for (let value = error, depth = 0; value && typeof value === "object" && depth < 4; depth += 1) {
    const { code, cause } = value as { code?: unknown; cause?: unknown };
    if (typeof code === "string" && /^[A-Z0-9_]{1,64}$/.test(code)) return code;
    value = cause;
  }
  return null;
}

async function reconcileKeptStorageUsageIn(tx: Pick<Db, "execute">) {
  // Queue before companies, as in teardown. Only fence writes to the derived table:
  // even a first insert for a missing company needs ROW EXCLUSIVE there. In READ COMMITTED
  // the next statement sees all earlier commits; later triggers apply to the repaired rows.
  // Neither the source tables' writers nor readers of a good count need a second connection.
  await tx.execute(sql`lock table stored_object_deletions, companies in access share mode`);
  await tx.execute(sql`lock table kept_storage_usage in share row exclusive mode`);
  const { totals: before } = await readTotals(tx);
  // Discover IDs only, of owners with something to count: a company with no queue row, no
  // reservation and no charge gets no row. The queue has owners no longer in companies; a stale restore may
  // also have a charge with neither source left, which must be reset to zero. Group the
  // company join before looking up reservations: PostgreSQL can use one pass over the
  // queue instead of revisiting the same pages for every owner after a large restore.
  await tx.execute(sql`with owners as (
      select distinct company_id from stored_object_deletions
      union select id from companies where deletion_reservations is not null
      union select company_id from kept_storage_usage
    )
    insert into kept_storage_usage (company_id, kept_bytes, reserved_bytes)
    select owner.company_id, coalesce(sum(q.byte_size), 0),
      (select kept_storage_reserved(c.deletion_reservations) from companies c where c.id = owner.company_id)
    from owners owner left join stored_object_deletions q
      on q.company_id = owner.company_id and stored_object_deletion_kept(q.kind, q.object_key)
    group by owner.company_id
    on conflict (company_id) do update
      set kept_bytes = excluded.kept_bytes, reserved_bytes = excluded.reserved_bytes
      where kept_storage_usage.kept_bytes <> excluded.kept_bytes
        or kept_storage_usage.reserved_bytes is distinct from excluded.reserved_bytes`);
  await tx.execute(sql`insert into kept_storage_ready (ready) values (true) on conflict do nothing`);
  const { totals: after } = await readTotals(tx);
  return { before, after, changed: before.keptBytes !== after.keptBytes || before.reservedBytes !== after.reservedBytes };
}

/**
 * The instance's count of what is kept, by kind, and of queued files that ordinary cleanup still deletes. While
 * deletion is on, the same rows are not kept: they wait for the stored-object worker, which deletes them.
 * Until the startup count has committed, or after a charge is lost, it says only that it is not ready: no figure,
 * since a partial one would mislead. That is a state to report, not a failed read; removals still answer 503.
 */
export async function keptStorageReport(db: Pick<Db, "transaction">) {
  if (!ready.has(db)) return { ready: false as const };
  // One snapshot for every read below (REPEATABLE READ), so the kinds, the files and the reservations agree.
  return db.transaction(async (tx) => {
    const { ready: counted, totals: usage } = await readTotals(tx);
    if (!counted) return { ready: false as const };
    // Usage includes owners already deleted. Only a
    // company's counts, bytes and date range feed the outer aggregation. A legacy
    // "file" can be a trace, so keep the classification separate from the kind.
    const groups = await tx.execute<{
      kind: string; kept: boolean; rows: string; bytes: string; unknown: string; oldest: string; newest: string;
    }>(sql`select kind, kept, sum(rows) as rows, sum(bytes) as bytes, sum(unknown) as unknown,
        min(oldest) as oldest, max(newest) as newest
      from (
        select q.kind, stored_object_deletion_kept(q.kind, q.object_key) as kept,
          count(*) as rows, coalesce(sum(q.byte_size), 0) as bytes,
          count(*) filter (where q.byte_size is null) as unknown,
          min(q.created_at) as oldest, max(q.created_at) as newest
        from kept_storage_usage owner join stored_object_deletions q on q.company_id = owner.company_id
        group by owner.company_id, q.kind, kept
      ) company_counts
      group by kind, kept order by kind`);
    const byKind = groups.filter((row) => row.kept);
    const files = groups.find((row) => !row.kept);
    const limit = keptStorageLimit();
    const keptRows = byKind.reduce((sum, row) => sum + Number(row.rows), 0);
    const keptBytes = byKind.reduce((sum, row) => sum + Number(row.bytes), 0);
    return {
      ready: true as const,
      connectionContentDeletion: connectionContentDeletionDisabled() ? "off" as const : "on" as const,
      limitBytes: limit.bytes,
      limitFrom: limit.from,
      ...(limit.invalidSetting ? { limitSettingInvalid: true } : {}),
      keptRows,
      keptBytes,
      // Rows queued before sizes were recorded: counted in keptRows, not in keptBytes.
      keptRowsWithoutSize: byKind.reduce((sum, row) => sum + Number(row.unknown), 0),
      kinds: byKind.map((row) => ({
        kind: row.kind,
        rows: Number(row.rows),
        bytes: Number(row.bytes),
        rowsWithoutSize: Number(row.unknown),
        oldest: new Date(row.oldest),
        newest: new Date(row.newest),
      })),
      queuedFiles: { rows: Number(files?.rows ?? 0), bytes: Number(files?.bytes ?? 0) },
      // Company deletions claimed but not yet torn down: their saved responses' bytes, held against the limit.
      reservedByCompanyDeletions: { companies: usage.reservations, bytes: usage.reservedBytes },
      // What the limit is checked against, from the usage rows: keptBytes plus the reserved bytes.
      limitUsedBytes: usage.bytes,
    };
  }, { isolationLevel: "repeatable read", accessMode: "read only" });
}

/** What deleting a company with no run history would keep: its run logs (none, as run history refuses it) and saved responses. */
export async function companyKeptAddition(tx: Tx, companyId: string): Promise<KeptAddition> {
  const result = await tx.execute(sql`select count(*)::bigint as rows, coalesce(sum(size), 0)::bigint as bytes from (
      select log_bytes as size from heartbeat_runs where company_id = ${companyId} and log_ref is not null and log_store is not null
      union all
      select asset.byte_size from ${assets} asset where asset.company_id = ${companyId} and ${assetKindSql} = 'saved_response'
      union all
      select reserved_bytes from runner_api_response_reservations where company_id = ${companyId} and pending_delete_object_key is not null
    ) kept`);
  return additionOf(result);
}

/** What removing a task would keep: the saved responses among its attachments. */
export async function taskKeptAddition(tx: Tx, input: { companyId: string; issueId: string }): Promise<KeptAddition> {
  const result = await tx.execute(sql`select count(*)::bigint as rows, coalesce(sum(asset.byte_size), 0)::bigint as bytes
    from ${assets} asset join ${issueAttachments} link on link.asset_id = asset.id
    where link.company_id = ${input.companyId} and link.issue_id = ${input.issueId} and asset.company_id = ${input.companyId}
      and ${assetKindSql} = 'saved_response'`);
  return additionOf(result);
}

function additionOf(result: unknown): KeptAddition {
  const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<{ rows: unknown; bytes: unknown }>;
  return { rows: Number(rows[0]?.rows ?? 0), bytes: Number(rows[0]?.bytes ?? 0) };
}

const WHAT: Record<KeptAction, string> = {
  company_deletion: "Deleting this company",
  task_removal: "Removing this task",
  attachment_removal: "Removing this attachment",
};

// The refusal names only what the caller's own action would add. The instance's totals and its limit are instance-wide
// figures across every company: only an instance admin reads them (GET /api/instance/kept-storage).
function refusal(action: KeptAction, adding: KeptAddition) {
  return conflict(
    `${WHAT[action]} was refused, and nothing was deleted. It would keep ${adding.bytes} more bytes of saved responses ` +
    `or run logs (${adding.rows} objects) while connection content deletion is off, and that would take what this ` +
    `instance keeps past its limit (${KEPT_STORAGE_LIMIT_VARIABLE}). No run log, run record, session trace or saved ` +
    `response is deleted to make room. Raising the limit, or setting ${CONNECTION_CONTENT_DELETION_VARIABLE}, is the ` +
    `product owner's decision; an instance admin can read what is kept at GET /api/instance/kept-storage.`,
    { code: "kept_storage_limit_reached", action, addingBytes: adding.bytes, addingRows: adding.rows },
  );
}

/**
 * Refuses, with 409 kept_storage_limit_reached, a task or attachment removal that would take what is kept past the
 * limit while connection content deletion is off. Call it inside the removal's transaction, before anything is queued;
 * the transaction then queues what it checked, before the lock is released. It deletes nothing.
 * `addition` is read once without the lock (most removals keep nothing and never wait for it) and again under it.
 */
export async function refuseOverKeptStorageLimit(db: Db, tx: Tx, addition: () => Promise<KeptAddition>, action: Exclude<KeptAction, "company_deletion">) {
  if (!connectionContentDeletionDisabled() || (await addition()).rows === 0) return;
  requireUsage(db);
  await tx.execute(KEPT_STORAGE_LOCK);
  const adding = await addition();
  if (adding.rows === 0) return;
  const now = await keptUsage(tx);
  const limit = keptStorageLimit();
  if (now.bytes + adding.bytes > limit.bytes) throw refusal(action, adding);
}

/**
 * At a company deletion's claim, in the claim's transaction after its archive (a refusal rolls the archive back):
 * refuses past the limit, as above, or adds this claim's entry to companies.deletion_reservations: the bytes of saved
 * responses its teardown will keep, so that later claims and removals count them before a teardown queues them. The
 * check charges what the report will count once this claim commits: the other companies' reservations, plus, for each
 * claimed company, the larger of its entries already held and this claim's bytes (a company counts once, at its largest
 * entry). So a claim never spends room an earlier claim of the same company still holds, alone or in a batch with other
 * companies. A second claim of a company already claimed adds its own entry beside the first and never replaces it. The
 * teardown does not
 * check again: it queues the rows and deletes the company row, and every entry with it, in one transaction; if it
 * stops first, it removes only its own entry (releaseCompanyDeletionKeptStorage).
 */
export async function reserveCompanyDeletionKeptStorage(db: Pick<Db, "transaction">, tx: WriteTx, companyIds: string[], claimId: string) {
  if (!companyIds.length || !connectionContentDeletionDisabled()) return;
  const read = async () => {
    const each = await Promise.all(companyIds.map(async (id) => ({ id, ...(await companyKeptAddition(tx, id)) })));
    return { each, total: each.reduce((sum, row) => ({ rows: sum.rows + row.rows, bytes: sum.bytes + row.bytes }), { rows: 0, bytes: 0 }) };
  };
  if ((await read()).total.rows === 0) return;
  requireUsage(db);
  await tx.execute(KEPT_STORAGE_LOCK);
  const { each, total } = await read();
  if (total.rows === 0) return;
  const now = await keptUsage(tx);
  // The claimed companies' rows are locked by the claim, so no teardown or release changes their entries meanwhile:
  // their committed entries, read here, are the ones the usage rows already count. Only the claimed companies are read.
  const held = await tx.select({
    id: companies.id,
    bytes: sql<number>`${companyReservedSql(sql`${companies.deletionReservations}`)}`.mapWith(Number),
  }).from(companies).where(inArray(companies.id, companyIds));
  const heldBytes = new Map(held.map((row) => [row.id, Number(row.bytes)]));
  // The sum already counts each claimed company at its largest held entry; the claim adds only what goes beyond it.
  const charged = each.reduce((sum, row) => sum + Math.max(0, row.bytes - (heldBytes.get(row.id) ?? 0)), 0);
  const limit = keptStorageLimit();
  // A claim that adds nothing beyond the entries its companies already hold is never refused, even while the count is past
  // the limit: admitting it cannot raise the count, and its teardown is what clears an entry no teardown is running for.
  // The refusal names what the claim would add to the count: its bytes beyond its companies' own entries, and the rows
  // their teardowns would queue.
  if (charged > 0 && now.bytes + charged > limit.bytes) throw refusal("company_deletion", { rows: total.rows, bytes: charged });
  for (const row of each) {
    if (!row.rows) continue;
    await tx.update(companies).set({
      deletionReservations: sql`coalesce(${companies.deletionReservations}, '{}'::jsonb) || jsonb_build_object(${claimId}::text, ${row.bytes}::bigint)`,
    }).where(eq(companies.id, row.id));
  }
}

/**
 * A teardown that stopped before it queued its company's rows removes its own claim's entry: nothing of it was queued.
 * Any other claim's entry stays, whether that claim came earlier or later, since its teardown may still be running. It
 * changes nothing else, the company's status included. An entry stays counted (more than is kept, never less) if the
 * server stops during its teardown or this removal fails, until a deletion of that company finishes.
 */
export async function releaseCompanyDeletionKeptStorage(db: Pick<Db, "update">, companyId: string, claimId: string) {
  await db.update(companies).set({
    deletionReservations: sql`nullif(${companies.deletionReservations} - ${claimId}::text, '{}'::jsonb)`,
  }).where(and(eq(companies.id, companyId), sql`(${companies.deletionReservations} -> ${claimId}::text) is not null`));
}

/**
 * Of these object keys of a company, those its queue keeps stored while connection content deletion is off: any kept
 * row for the key, whichever removal queued it, since deleting the object would break that row's keeping too.
 */
export async function keptObjectKeys(db: Pick<Db, "select">, companyId: string, objectKeys: string[]): Promise<Set<string>> {
  if (!objectKeys.length || !connectionContentDeletionDisabled()) return new Set();
  const rows = await db.select({ objectKey: storedObjectDeletions.objectKey }).from(storedObjectDeletions)
    .where(and(eq(storedObjectDeletions.companyId, companyId), inArray(storedObjectDeletions.objectKey, objectKeys), kept));
  return new Set(rows.map((row) => row.objectKey));
}

/** Whether an attachment's object stays stored after its removal: a saved response, while deletion is off. */
export function keepsRemovedObject(kind: "saved_response" | "file") {
  return kind === "saved_response" && connectionContentDeletionDisabled();
}
