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
import { and, count, eq, inArray, max, min, sql, type SQL } from "drizzle-orm";
import { assets, companies, issueAttachments, keptStorageUsage, storedObjectDeletions, type Db } from "@paperclipai/db";
import { conflict } from "../../../errors.js";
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
const bytesOf = sql<number>`coalesce(sum(${storedObjectDeletions.byteSize}), 0)`.mapWith(Number);

/** One company's reserved bytes: its largest claim entry, as only one teardown of a company queues its rows. */
const companyReservedSql = (deletionReservations: SQL) =>
  sql`(select coalesce(max(entry.value::bigint), 0) from jsonb_each_text(${deletionReservations}) entry)`;

/**
 * What counts against the limit, from the instance-owned row kept_storage_usage: the kept queue rows' recorded bytes and
 * the bytes reserved by claimed company deletions. Database triggers (migration 0596) keep that row in step with every
 * write to the queue and to companies.deletion_reservations, when the writing transaction commits; so an admission
 * compares this one row and no company's records (until a reconciliation of its server process has committed, it also
 * sets the row from every company's sums first: setKeptStorageUsageOnce). A teardown queues a company's rows and deletes its reservation in one commit,
 * which moves its bytes from reserved to kept in one change of the row: they are never missed, nor counted twice.
 * Each admission runs before its own transaction queues or reserves anything, so the row's committed figures are all
 * that is already kept.
 */
async function keptUsage(tx: Tx) {
  const [row] = await tx.select({ keptBytes: keptStorageUsage.keptBytes, reservedBytes: keptStorageUsage.reservedBytes })
    .from(keptStorageUsage).where(eq(keptStorageUsage.id, true));
  const keptBytes = Number(row?.keptBytes ?? 0);
  const reservedBytes = Number(row?.reservedBytes ?? 0);
  return { keptBytes, reservedBytes, bytes: keptBytes + reservedBytes };
}

/**
 * Sets the usage row to the sums it stands for: the kept queue rows' recorded bytes and each company's largest reserved
 * entry, through the same SQL functions as the triggers (migration 0596). A server process runs it once, before its first
 * admission or report reads the row (setKeptStorageUsageOnce), and the demo reseed before it claims. A restored dump
 * can hold a usage row copied at another moment than the
 * queue and the reservations (one made table by table, as the JavaScript backup was before it read one snapshot), and
 * a restore's data load fires no trigger; without this, the limit would be checked against that stale row.
 * Safe while other servers write: it takes the usage row's lock first, which every writing transaction's trigger needs
 * at its commit. The sums, read after the lock, include every commit before it; a transaction still open then adds its
 * own change to the corrected row when it commits. It deletes nothing, and returns the row before and after.
 */
export async function reconcileKeptStorageUsage(db: Pick<Db, "transaction">) {
  return db.transaction((tx) => reconcileKeptStorageUsageIn(tx as unknown as Tx));
}

async function reconcileKeptStorageUsageIn(tx: Tx) {
  const figures = (result: unknown) => {
    const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<{ kept_bytes: unknown; reserved_bytes: unknown }>;
    return { keptBytes: Number(rows[0]?.kept_bytes ?? 0), reservedBytes: Number(rows[0]?.reserved_bytes ?? 0) };
  };
  // A restore without the row (an excluded table) gets it back here.
  await tx.execute(sql`insert into kept_storage_usage (id, kept_bytes, reserved_bytes) values (true, 0, 0) on conflict (id) do nothing`);
  const before = figures(await tx.execute(sql`select kept_bytes, reserved_bytes from kept_storage_usage where id for update`));
  // A separate statement, so that its snapshot is taken after the lock above is held.
  const after = figures(await tx.execute(sql`update kept_storage_usage set
      kept_bytes = (select coalesce(sum(byte_size), 0) from stored_object_deletions where stored_object_deletion_kept(kind, object_key)),
      reserved_bytes = (select coalesce(sum(kept_storage_reserved(deletion_reservations)), 0) from companies where deletion_reservations is not null)
    where id returning kept_bytes, reserved_bytes`));
  return { before, after, changed: before.keptBytes !== after.keptBytes || before.reservedBytes !== after.reservedBytes };
}

// Whether this process has committed a reconciliation (usageSet), or the transaction id of the last one it ran, whose
// outcome is not yet known (pendingReconciliation).
let usageSet = false;
let pendingReconciliation: string | null = null;

/**
 * Sets the usage row from its sums (reconcileKeptStorageUsageIn) in the caller's own transaction, until one such
 * transaction of this process has committed. Call it right after taking KEPT_STORAGE_LOCK and before reading the row:
 * a restored database is then never checked against a stale row, and the step needs no connection beyond the caller's,
 * so a pool of one connection cannot wait on itself. The lock is held until each such transaction ends, so the outcome
 * of the previous one is always known here: committed, the row is set for this process; rolled back (a refusal, or any
 * later failure of its action), this transaction sets it again. It adds no step to startup.
 */
async function setKeptStorageUsageOnce(tx: Tx) {
  if (usageSet) return;
  if (pendingReconciliation !== null) {
    const result = await tx.execute(sql`select txid_status(${pendingReconciliation}::bigint) as status`);
    const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<{ status: unknown }>;
    pendingReconciliation = null;
    if (rows[0]?.status === "committed") {
      usageSet = true;
      return;
    }
  }
  const usage = await reconcileKeptStorageUsageIn(tx);
  const result = await tx.execute(sql`select txid_current()::text as xid`);
  const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<{ xid: unknown }>;
  pendingReconciliation = rows[0]?.xid == null ? null : String(rows[0].xid);
  if (usage.changed) {
    logger.warn({ before: usage.before, after: usage.after },
      "Kept-storage usage row did not match the kept queue rows and company reservations; setting it from them in this transaction");
  }
}

/**
 * The instance's count of what is kept, by kind, and of queued files that ordinary cleanup still deletes. While
 * deletion is on, the same rows are not kept: they wait for the stored-object worker, which deletes them.
 */
export async function keptStorageReport(db: Pick<Db, "transaction">) {
  // Before the report's snapshot, in a transaction of its own: the row the report reads must already be set.
  await db.transaction(async (tx) => {
    await tx.execute(KEPT_STORAGE_LOCK);
    await setKeptStorageUsageOnce(tx as unknown as Tx);
  });
  // One snapshot for every read below (REPEATABLE READ), so the kinds, the files and the reservations agree.
  return db.transaction(async (tx) => {
    const byKind = await tx
      .select({
        kind: storedObjectDeletions.kind,
        rows: count(),
        bytes: bytesOf,
        rowsWithoutSize: sql<number>`count(*) filter (where ${storedObjectDeletions.byteSize} is null)`.mapWith(Number),
        oldest: min(storedObjectDeletions.createdAt),
        newest: max(storedObjectDeletions.createdAt),
      })
      .from(storedObjectDeletions)
      .where(kept)
      .groupBy(storedObjectDeletions.kind)
      .orderBy(storedObjectDeletions.kind);
    const [files] = await tx.select({ rows: count(), bytes: bytesOf }).from(storedObjectDeletions).where(notTraceSql);
    const [reserved] = await tx.select({
      companies: count(),
      bytes: sql<number>`coalesce(sum(${companyReservedSql(sql`${companies.deletionReservations}`)}), 0)`.mapWith(Number),
    }).from(companies).where(sql`${companies.deletionReservations} is not null`);
    // The figures the limit is checked against, from the same snapshot: they equal keptBytes plus the reserved bytes.
    const usage = await keptUsage(tx);
    const limit = keptStorageLimit();
    const keptRows = byKind.reduce((sum, row) => sum + Number(row.rows), 0);
    const keptBytes = byKind.reduce((sum, row) => sum + Number(row.bytes), 0);
    const reservedBytes = Number(reserved?.bytes ?? 0);
    return {
      connectionContentDeletion: connectionContentDeletionDisabled() ? "off" as const : "on" as const,
      limitBytes: limit.bytes,
      limitFrom: limit.from,
      ...(limit.invalidSetting ? { limitSettingInvalid: true } : {}),
      keptRows,
      keptBytes,
      // Rows queued before sizes were recorded: counted in keptRows, not in keptBytes.
      keptRowsWithoutSize: byKind.reduce((sum, row) => sum + Number(row.rowsWithoutSize), 0),
      kinds: byKind.map((row) => ({
        kind: row.kind,
        rows: Number(row.rows),
        bytes: Number(row.bytes),
        rowsWithoutSize: Number(row.rowsWithoutSize),
        oldest: row.oldest,
        newest: row.newest,
      })),
      queuedFiles: { rows: Number(files?.rows ?? 0), bytes: Number(files?.bytes ?? 0) },
      // Company deletions claimed but not yet torn down: their saved responses' bytes, held against the limit.
      reservedByCompanyDeletions: { companies: Number(reserved?.companies ?? 0), bytes: reservedBytes },
      // What the limit is checked against, from the instance's usage row: keptBytes plus the reserved bytes.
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
export async function refuseOverKeptStorageLimit(tx: Tx, addition: () => Promise<KeptAddition>, action: Exclude<KeptAction, "company_deletion">) {
  if (!connectionContentDeletionDisabled() || (await addition()).rows === 0) return;
  await tx.execute(KEPT_STORAGE_LOCK);
  await setKeptStorageUsageOnce(tx);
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
export async function reserveCompanyDeletionKeptStorage(tx: WriteTx, companyIds: string[], claimId: string) {
  if (!companyIds.length || !connectionContentDeletionDisabled()) return;
  const read = async () => {
    const each = await Promise.all(companyIds.map(async (id) => ({ id, ...(await companyKeptAddition(tx, id)) })));
    return { each, total: each.reduce((sum, row) => ({ rows: sum.rows + row.rows, bytes: sum.bytes + row.bytes }), { rows: 0, bytes: 0 }) };
  };
  if ((await read()).total.rows === 0) return;
  await tx.execute(KEPT_STORAGE_LOCK);
  await setKeptStorageUsageOnce(tx as unknown as Tx);
  const { each, total } = await read();
  if (total.rows === 0) return;
  const now = await keptUsage(tx);
  // The claimed companies' rows are locked by the claim, so no teardown or release changes their entries meanwhile:
  // their committed entries, read here, are the ones the usage row already counts. Only the claimed companies are read.
  const held = await tx.select({
    id: companies.id,
    bytes: sql<number>`${companyReservedSql(sql`${companies.deletionReservations}`)}`.mapWith(Number),
  }).from(companies).where(inArray(companies.id, companyIds));
  const heldBytes = new Map(held.map((row) => [row.id, Number(row.bytes)]));
  // The usage row already counts each claimed company at its largest held entry; the claim adds only what goes beyond it.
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
