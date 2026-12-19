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
// teardown are separate steps; companies.deletion_kept_bytes holds the reservation until the teardown queues the rows
// and deletes the company row in one transaction). The limit refuses an action that would take what is kept past
// PAPERCLIP_KEPT_STORAGE_LIMIT_BYTES, and says so. It never deletes anything: no run log, run record, session trace
// or saved response is touched to make room. While deletion is on, nothing is kept and the limit does not apply.
import { and, count, eq, inArray, max, min, sql } from "drizzle-orm";
import { assets, companies, issueAttachments, storedObjectDeletions, type Db } from "@paperclipai/db";
import { conflict } from "../../../errors.js";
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

/** Bytes reserved by company deletions claimed but not yet torn down, other than those of `exceptCompanyIds`. */
const reservedSql = (exceptCompanyIds: string[] = []) => sql`(select coalesce(sum(reserving.deletion_kept_bytes), 0)
  from ${companies} reserving where reserving.status = 'archived' and reserving.deletion_kept_bytes is not null
  ${exceptCompanyIds.length ? sql`and reserving.id not in (${sql.join(exceptCompanyIds.map((id) => sql`${id}::uuid`), sql`, `)})` : sql``})`;

/**
 * What counts against the limit: the kept queue rows and the bytes reserved by claimed company deletions, read in ONE
 * statement. A teardown queues a company's rows and deletes its reservation in one commit; one statement sees that
 * commit wholly or not at all, so the same bytes are never missed (nor counted twice) between two reads.
 */
async function keptTotals(tx: Tx, exceptCompanyIds: string[] = []) {
  const [row] = await tx.select({
    rows: count(),
    bytes: bytesOf,
    reservedBytes: sql<number>`${reservedSql(exceptCompanyIds)}`.mapWith(Number),
  }).from(storedObjectDeletions).where(kept);
  const keptBytes = Number(row?.bytes ?? 0);
  const reservedBytes = Number(row?.reservedBytes ?? 0);
  return { rows: Number(row?.rows ?? 0), keptBytes, reservedBytes, bytes: keptBytes + reservedBytes };
}

/**
 * The instance's count of what is kept, by kind, and of queued files that ordinary cleanup still deletes. While
 * deletion is on, the same rows are not kept: they wait for the stored-object worker, which deletes them.
 */
export async function keptStorageReport(db: Pick<Db, "transaction">) {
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
      bytes: sql<number>`coalesce(sum(${companies.deletionKeptBytes}), 0)`.mapWith(Number),
    }).from(companies).where(sql`${companies.status} = 'archived' and ${companies.deletionKeptBytes} is not null`);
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
      // What the limit is checked against: keptBytes plus the reserved bytes.
      limitUsedBytes: keptBytes + reservedBytes,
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
  const adding = await addition();
  if (adding.rows === 0) return;
  const now = await keptTotals(tx);
  const limit = keptStorageLimit();
  if (now.bytes + adding.bytes > limit.bytes) throw refusal(action, adding);
}

/**
 * At a company deletion's claim, before anything is archived: refuses past the limit, as above, or reserves the bytes
 * of saved responses its teardown will keep (companies.deletion_kept_bytes), so that later claims and removals count
 * them before the teardown queues them. The teardown does not check again: it queues the rows and deletes the company
 * row, and with it the reservation, in one transaction. A claim of a company already claimed replaces its reservation.
 */
export async function reserveCompanyDeletionKeptStorage(tx: WriteTx, companyIds: string[]) {
  if (!companyIds.length || !connectionContentDeletionDisabled()) return;
  const read = async () => {
    const each = await Promise.all(companyIds.map(async (id) => ({ id, ...(await companyKeptAddition(tx, id)) })));
    return { each, total: each.reduce((sum, row) => ({ rows: sum.rows + row.rows, bytes: sum.bytes + row.bytes }), { rows: 0, bytes: 0 }) };
  };
  if ((await read()).total.rows === 0) return;
  await tx.execute(KEPT_STORAGE_LOCK);
  const { each, total } = await read();
  if (total.rows === 0) return;
  const now = await keptTotals(tx, companyIds);
  const limit = keptStorageLimit();
  if (now.bytes + total.bytes > limit.bytes) throw refusal("company_deletion", total);
  for (const row of each) {
    await tx.update(companies).set({ deletionKeptBytes: row.rows ? row.bytes : null }).where(eq(companies.id, row.id));
  }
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

