import { and, asc, eq, lte, sql, type SQL } from "drizzle-orm";
import { assets, heartbeatRuns, runnerApiResponseReservations, storedObjectDeletions, type Db } from "@paperclipai/db";
import { isRunLogStoreType, type RunLogStore } from "../../run-log-store.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import type { StorageService } from "../../../storage/types.js";

const OBJECT_BATCH_SIZE = 50;
const OBJECT_RETRY_MS = 30_000;

// The kind of a queued stored asset, written when it is queued, while its record still says what it is: "saved_response"
// for a runner API response (a trace, like a run log), else "file". A response is known as the asset-content access
// check knows it (asset-content-access.ts, isRunnerApiResponseAsset): its object key is in the "runner-api" namespace,
// or a capture reservation names the asset. Only "file" rows are deleted while connection content deletion is off
// (keepTraces below).
export const runnerApiNamespaceSql = (objectKey: SQL) => sql`(split_part(${objectKey}, '/', 2) = 'runner-api'
  or (split_part(${objectKey}, '/', 2) = 'assets' and split_part(${objectKey}, '/', 3) = 'runner-api'))`;
export const assetKindSql = sql`case when ${runnerApiNamespaceSql(sql`asset.object_key`)} or exists (select 1 from ${runnerApiResponseReservations} capture
  where capture.company_id = asset.company_id and capture.asset_id = asset.id) then 'saved_response' else 'file' end`;

/** The queue kind of one stored asset, read before its record is removed: see assetKindSql. */
export async function storedAssetKind(tx: Pick<Db, "select">, asset: { companyId: string; assetId: string; objectKey: string }): Promise<"saved_response" | "file"> {
  const parts = asset.objectKey.split("/");
  if (parts[1] === "runner-api" || (parts[1] === "assets" && parts[2] === "runner-api")) return "saved_response";
  const [capture] = await tx.select({ id: runnerApiResponseReservations.id }).from(runnerApiResponseReservations)
    .where(and(eq(runnerApiResponseReservations.companyId, asset.companyId), eq(runnerApiResponseReservations.assetId, asset.assetId))).limit(1);
  return capture ? "saved_response" : "file";
}

export async function requestIssueAttachmentObjectDeletion(tx: Db, input: { companyId: string; issueId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key, byte_size)
    select asset.company_id, ${assetKindSql}, asset.object_key, asset.byte_size from ${assets} asset
      join issue_attachments link on link.asset_id = asset.id
      where link.company_id = ${input.companyId} and link.issue_id = ${input.issueId} and asset.company_id = ${input.companyId}`);
}

/** A queue row a company teardown wrote for one of the company's assets, while it still read the asset's record. */
export type CompanyAssetCopy = { id: string; objectKey: string };

/**
 * Queues a company's stored objects, early in its teardown, while their records still say what they are. Returns the
 * rows written for its assets: the teardown deletes the assets only later, and an asset another transaction removes in
 * between (an attachment removal or a task removal) is queued by that transaction too. The teardown then hands these
 * rows to retractCompanyAssetCopiesQueuedElsewhere. Until the teardown ends, such an object counts twice: queued by the
 * removal, and within the company's reservation; more than is kept, never less.
 */
export async function requestCompanyStoredObjectDeletion(tx: Db, companyId: string): Promise<CompanyAssetCopy[]> {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, log_store, object_key, byte_size)
    select company_id, 'run_log', log_store, log_ref, log_bytes from ${heartbeatRuns}
      where company_id = ${companyId} and log_ref is not null and log_store is not null
    union all
    select company_id, 'saved_response', null, pending_delete_object_key, reserved_bytes from ${runnerApiResponseReservations}
      where company_id = ${companyId} and pending_delete_object_key is not null`);
  const copied = await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, log_store, object_key, byte_size)
    select asset.company_id, ${assetKindSql}, null, asset.object_key, asset.byte_size from ${assets} asset where asset.company_id = ${companyId}
    returning id, object_key`);
  const rows = (Array.isArray(copied) ? copied : (copied as { rows?: unknown[] }).rows ?? []) as Array<{ id: string; object_key: string }>;
  return rows.map((row) => ({ id: row.id, objectKey: row.object_key }));
}

/**
 * Takes back the teardown's own queue row for each asset it did not delete itself, when another queue row of the
 * company now names the same object: the transaction that deleted the asset in between queued it already. Without this
 * one stored object is queued twice, and counted twice against the kept-storage limit for good. Only the teardown's
 * duplicate is removed: the object stays stored and stays queued once, so no stored object and no record of one is
 * lost. `deletedKeys` are the object keys of the assets the teardown's own DELETE removed; a row for one of them is
 * never taken back. A copy with no other row is kept, counting more than is kept, never less.
 */
export async function retractCompanyAssetCopiesQueuedElsewhere(tx: Db, companyId: string, copied: CompanyAssetCopy[],
  deletedKeys: ReadonlySet<string>) {
  const candidates = copied.filter((row) => !deletedKeys.has(row.objectKey)).map((row) => row.id);
  if (!candidates.length) return 0;
  // Ids go as one JSON parameter, however many assets the company had.
  const ownIds = JSON.stringify(copied.map((row) => row.id));
  const removed = await tx.execute(sql`delete from ${storedObjectDeletions} mine
    where mine.company_id = ${companyId}
      and mine.id in (select value::uuid from jsonb_array_elements_text(${JSON.stringify(candidates)}::jsonb))
      and exists (select 1 from ${storedObjectDeletions} other where other.company_id = mine.company_id
        and other.object_key = mine.object_key
        and other.id not in (select value::uuid from jsonb_array_elements_text(${ownIds}::jsonb)))
    returning mine.id`);
  const rows = Array.isArray(removed) ? removed : (removed as { rows?: unknown[] }).rows ?? [];
  return rows.length;
}

// Rows known not to be traces: only those queued as "file". A row queued as "asset" (before this kind existed) may be a
// saved response whose record is already gone, so it is never taken for a file: it waits, like run logs and saved
// responses, until deletion is switched on.
export const notTraceSql = sql`${storedObjectDeletions.kind} = 'file' and not ${runnerApiNamespaceSql(sql`${storedObjectDeletions.objectKey}`)}`;

export function createStoredObjectDeletion(db: Db, deps: {
  runLogStore: () => RunLogStore;
  storage: () => StorageService;
  retryMs?: number;
  // While connection content deletion is off: delete "file" rows only; run logs, saved responses and older "asset" rows stay queued.
  keepTraces?: boolean;
}) {
  const retryMs = deps.retryMs ?? OBJECT_RETRY_MS;
  const eligible = deps.keepTraces ? notTraceSql : undefined;

  async function drain(signal: AbortSignal) {
    const rows = await db
      .select()
      .from(storedObjectDeletions)
      .where(and(lte(storedObjectDeletions.notBefore, new Date()), eligible))
      .orderBy(asc(storedObjectDeletions.notBefore), asc(storedObjectDeletions.id))
      .limit(OBJECT_BATCH_SIZE);
    let failure: unknown = null;
    for (const row of rows) {
      if (signal.aborted) break;
      try {
        if (row.kind === "run_log") {
          if (!isRunLogStoreType(row.logStore)) throw new Error("run_log_store_unrecognised");
          const store = deps.runLogStore();
          if (!store.remove) throw new Error("run_log_removal_unavailable");
          await store.remove({ store: row.logStore, logRef: row.objectKey }, signal);
        } else {
          await deps.storage().deleteObject(row.companyId, row.objectKey, { signal, allVersions: true });
        }
        await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.id, row.id));
      } catch (error) {
        failure ??= error;
        await db
          .update(storedObjectDeletions)
          .set({
            attempts: sql`${storedObjectDeletions.attempts} + 1`,
            lastError: error instanceof Error ? error.message.slice(0, 500) : "object deletion failed",
            notBefore: new Date(Date.now() + retryMs * 2 ** Math.min(row.attempts, 6)),
          })
          .where(eq(storedObjectDeletions.id, row.id));
      }
    }
    if (failure) throw failure;
  }

  async function nextDeadline() {
    const [row] = await db
      .select({ at: sql<Date | null>`min(${storedObjectDeletions.notBefore})`.mapWith(storedObjectDeletions.notBefore) })
      .from(storedObjectDeletions)
      .where(eligible);
    return row?.at ? row.at.getTime() : null;
  }

  return { drain, nextDeadline };
}
