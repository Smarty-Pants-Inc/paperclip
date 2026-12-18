import { and, asc, eq, lte, sql } from "drizzle-orm";
import { assets, heartbeatRuns, runnerApiResponseReservations, storedObjectDeletions, type Db } from "@paperclipai/db";
import { isRunLogStoreType, type RunLogStore } from "../../run-log-store.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import type { StorageService } from "../../../storage/types.js";

const OBJECT_BATCH_SIZE = 50;
const OBJECT_RETRY_MS = 30_000;

export async function requestIssueAttachmentObjectDeletion(tx: Db, input: { companyId: string; issueId: string }) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key)
    select asset.company_id, 'asset', asset.object_key from ${assets} asset
      join issue_attachments link on link.asset_id = asset.id
      where link.company_id = ${input.companyId} and link.issue_id = ${input.issueId} and asset.company_id = ${input.companyId}`);
}

// A saved response (an asset a runner API response was captured to) is queued as "saved_response": like a run log,
// it is a trace, and it waits while connection content deletion is off (see keepTraces below).
export async function requestCompanyStoredObjectDeletion(tx: Db, companyId: string) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.toolConnectionContentDeletion);
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, log_store, object_key)
    select company_id, 'run_log', log_store, log_ref from ${heartbeatRuns}
      where company_id = ${companyId} and log_ref is not null and log_store is not null
    union all
    select asset.company_id,
      case when exists (select 1 from ${runnerApiResponseReservations} capture
        where capture.company_id = asset.company_id and capture.asset_id = asset.id) then 'saved_response' else 'asset' end,
      null, asset.object_key from ${assets} asset where asset.company_id = ${companyId}
    union all
    select company_id, 'saved_response', null, pending_delete_object_key from ${runnerApiResponseReservations}
      where company_id = ${companyId} and pending_delete_object_key is not null`);
}

// Rows that are not traces: stored assets that are not saved responses. A row queued as "asset" before saved responses
// had their own kind is still kept while it matches a saved response that is recorded.
const notTraceSql = sql`${storedObjectDeletions.kind} = 'asset'
  and not exists (select 1 from ${runnerApiResponseReservations} capture
    where capture.company_id = ${storedObjectDeletions.companyId} and capture.pending_delete_object_key = ${storedObjectDeletions.objectKey})
  and not exists (select 1 from ${assets} asset join ${runnerApiResponseReservations} capture
      on capture.company_id = asset.company_id and capture.asset_id = asset.id
    where asset.company_id = ${storedObjectDeletions.companyId} and asset.object_key = ${storedObjectDeletions.objectKey})`;

export function createStoredObjectDeletion(db: Db, deps: {
  runLogStore: () => RunLogStore;
  storage: () => StorageService;
  retryMs?: number;
  // While connection content deletion is off: delete stored assets only, and leave run logs and saved responses queued.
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
