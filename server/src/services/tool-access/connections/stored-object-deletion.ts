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
// A person's own delete queues a file as "person_file". Only such a row is erased for good, and the store is told so; every
// other file may stay hidden there. The row is the order: it goes only once the store has no version left.
const runnerApiNamespaceSql = (objectKey: SQL) => sql`(split_part(${objectKey}, '/', 2) = 'runner-api'
  or (split_part(${objectKey}, '/', 2) = 'assets' and split_part(${objectKey}, '/', 3) = 'runner-api'))`;
const assetKindSql = sql`case when ${runnerApiNamespaceSql(sql`asset.object_key`)} or exists (select 1 from ${runnerApiResponseReservations} capture
  where capture.company_id = asset.company_id and capture.asset_id = asset.id) then 'saved_response' else 'file' end`;

/** The queue kind of one stored asset, read before its record is removed: see assetKindSql. */
export async function storedAssetKind(tx: Pick<Db, "select">, asset: { companyId: string; assetId: string; objectKey: string },
  options?: { erase?: boolean }): Promise<"saved_response" | "file" | "person_file"> {
  const parts = asset.objectKey.split("/");
  if (parts[1] === "runner-api" || (parts[1] === "assets" && parts[2] === "runner-api")) return "saved_response";
  const [capture] = await tx.select({ id: runnerApiResponseReservations.id }).from(runnerApiResponseReservations)
    .where(and(eq(runnerApiResponseReservations.companyId, asset.companyId), eq(runnerApiResponseReservations.assetId, asset.assetId))).limit(1);
  return capture ? "saved_response" : options?.erase ? "person_file" : "file";
}

export async function requestIssueAttachmentObjectDeletion(tx: Db, input: { companyId: string; issueId: string; erase?: boolean }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key)
    select asset.company_id, ${input.erase ? sql`case ${assetKindSql} when 'file' then 'person_file' else 'saved_response' end` : assetKindSql}, asset.object_key from ${assets} asset
      join issue_attachments link on link.asset_id = asset.id
      where link.company_id = ${input.companyId} and link.issue_id = ${input.issueId} and asset.company_id = ${input.companyId}`);
}

export async function requestCompanyStoredObjectDeletion(tx: Db, companyId: string) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, log_store, object_key)
    select company_id, 'run_log', log_store, log_ref from ${heartbeatRuns}
      where company_id = ${companyId} and log_ref is not null and log_store is not null
    union all
    select asset.company_id, ${assetKindSql}, null, asset.object_key from ${assets} asset where asset.company_id = ${companyId}
    union all
    select company_id, 'saved_response', null, pending_delete_object_key from ${runnerApiResponseReservations}
      where company_id = ${companyId} and pending_delete_object_key is not null`);
}

// Rows known not to be traces: only those queued as "file" or "person_file". A row queued as "asset" (before this kind existed) may be a
// saved response whose record is already gone, so it is never taken for a file: it waits, like run logs and saved
// responses, until deletion is switched on.
const notTraceSql = sql`${storedObjectDeletions.kind} in ('file', 'person_file') and not ${runnerApiNamespaceSql(sql`${storedObjectDeletions.objectKey}`)}`;

export function createStoredObjectDeletion(db: Db, deps: {
  runLogStore: () => RunLogStore;
  storage: () => StorageService;
  retryMs?: number;
  // While connection content deletion is off: delete "file" and "person_file" rows only; run logs, saved responses and older "asset" rows stay queued.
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
          await deps.storage().deleteObject(row.companyId, row.objectKey, { signal, allVersions: true,
            ...(row.kind === "person_file" ? { deletedByPerson: true } : {}) });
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
