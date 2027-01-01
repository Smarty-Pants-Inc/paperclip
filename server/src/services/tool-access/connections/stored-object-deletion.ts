import { and, asc, eq, lte, sql, type SQL } from "drizzle-orm";
import { assets, heartbeatRuns, runnerApiResponseReservations, storedObjectDeletions, type Db } from "@paperclipai/db";
import { isRunLogStoreType, type RunLogStore } from "../../run-log-store.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import type { StorageService } from "../../../storage/types.js";
import { companyConversationCopiesSql } from "../../native-runtime/conversation-copies.fork.js";
import type { AgentComputers } from "../../native-runtime/conversation-computers.fork.js";
import { clearWholeConversation } from "../../native-runtime/whole-conversations.fork.js";

const OBJECT_BATCH_SIZE = 50;
const OBJECT_RETRY_MS = 30_000;

// The kind of a queued stored asset, written when it is queued, while its record still says what it is: "saved_response"
// for a runner API response (a trace, like a run log), else "file". A response is known as the asset-content access
// check knows it (asset-content-access.ts, isRunnerApiResponseAsset): its object key is in the "runner-api" namespace,
// or a capture reservation names the asset. Only "file" rows are deleted while connection content deletion is off
// (keepTraces below).
const runnerApiNamespaceSql = (objectKey: SQL) => sql`(split_part(${objectKey}, '/', 2) = 'runner-api'
  or (split_part(${objectKey}, '/', 2) = 'assets' and split_part(${objectKey}, '/', 3) = 'runner-api'))`;
const assetKindSql = sql`case when ${runnerApiNamespaceSql(sql`asset.object_key`)} or exists (select 1 from ${runnerApiResponseReservations} capture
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
  await tx.execute(sql`insert into ${storedObjectDeletions} (company_id, kind, object_key)
    select asset.company_id, ${assetKindSql}, asset.object_key from ${assets} asset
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
      where company_id = ${companyId} and pending_delete_object_key is not null
    union all
    ${companyConversationCopiesSql(companyId)}`);
}

// Rows known not to be traces: only those queued as "file". A row queued as "asset" (before this kind existed) may be a
// saved response whose record is already gone, so it is never taken for a file: it waits, like run logs and saved
// responses, until deletion is switched on.
const notTraceSql = sql`${storedObjectDeletions.kind} = 'file' and not ${runnerApiNamespaceSql(sql`${storedObjectDeletions.objectKey}`)}`;

export function createStoredObjectDeletion(db: Db, deps: {
  runLogStore: () => RunLogStore;
  storage: () => StorageService;
  computers?: AgentComputers;
  retryMs?: number;
  // While connection content deletion is off: delete "file" rows only; run logs, saved responses and older "asset" rows stay queued.
  keepTraces?: boolean;
}) {
  const retryMs = deps.retryMs ?? OBJECT_RETRY_MS;
  const eligible = deps.keepTraces ? notTraceSql : undefined;

  async function remove(row: typeof storedObjectDeletions.$inferSelect, signal: AbortSignal) {
    if (row.kind === "run_log") {
      if (!isRunLogStoreType(row.logStore)) throw new Error("run_log_store_unrecognised");
      const store = deps.runLogStore();
      if (!store.remove) throw new Error("run_log_removal_unavailable");
      await store.remove({ store: row.logStore, logRef: row.objectKey }, signal);
    } else if (row.kind === "conversation") {
      await clearWholeConversation(db, deps, row.companyId, row.objectKey, signal);
    } else {
      await deps.storage().deleteObject(row.companyId, row.objectKey, { signal, allVersions: true });
    }
    await db.delete(storedObjectDeletions).where(eq(storedObjectDeletions.id, row.id));
  }

  /** Fork: clears this company's queued conversations now, whatever hour they wait for. Says why one of them is still there, or null. */
  async function clearConversations(companyId: string, signal: AbortSignal): Promise<string | null> {
    const queued = () => db.select().from(storedObjectDeletions).where(and(eq(storedObjectDeletions.companyId, companyId), eq(storedObjectDeletions.kind, "conversation")));
    let left: string | null = null;
    for (const row of await queued()) {
      await remove(row, signal).catch((error: unknown) => { left = error instanceof Error ? error.message : "conversation deletion failed"; });
    }
    return left ?? ((await queued()).length > 0 ? "conversation_saved_meanwhile" : null);
  }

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
        await remove(row, signal);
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

  return { drain, clearConversations, nextDeadline };
}
