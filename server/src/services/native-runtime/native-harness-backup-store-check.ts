import type { Db } from "@paperclipai/db";
import { captureException } from "../../sentry.js";
import { logger } from "../../middleware/logger.js";
import type { PutFileResult, StorageService } from "../../storage/types.js";
import { logActivity } from "../activity-log.js";
import { instanceSettingsService } from "../instance-settings.js";
import type { NativeHarnessObjectReference } from "./native-harness-object.js";

/** Of the saves that the store's own check could settle, one in this many is still downloaded in full. */
const FULL_DOWNLOAD_INTERVAL = 100;
/** A store that has not answered a HEAD by then is not asked again: the save downloads instead. */
const STORE_ANSWER_MS = 30_000;
/** Saves settled without a download since the last full one. The first after a start is always downloaded. */
let settledSinceDownload = Number.POSITIVE_INFINITY;

/**
 * Whether backups of this provider may become current on the store's own
 * SHA-256 check. Read past the settings cache: once one process has found a
 * mismatch, no other may settle another save on the store.
 */
export async function storeCheckEnabled(db: Db, providerKind: unknown): Promise<boolean> {
  const providers = (await instanceSettingsService(db).getReadOnly())?.general.storeCheckedBackupProviders;
  return typeof providerKind === "string" && providers?.includes(providerKind) === true;
}

/**
 * The store holds exactly the object this upload made: its version, its size
 * and the SHA-256 of the encrypted bytes, which the store computed itself
 * before it stored them. Anything short of that, or no answer, proves nothing.
 */
async function storeHoldsUpload(storage: StorageService, ref: NativeHarnessObjectReference, stored: PutFileResult, signal?: AbortSignal) {
  if (stored.integrity !== "server_verified_md5" || !stored.versionId || stored.versionId === "null") return false;
  const patience = AbortSignal.timeout(STORE_ANSWER_MS);
  try {
    const head = await storage.headObject(ref.companyId, ref.objectKey, { checksum: true, versionId: stored.versionId,
      signal: signal ? AbortSignal.any([signal, patience]) : patience });
    return head.exists && head.versionId === stored.versionId && head.contentLength === ref.byteSize && head.sha256 === ref.sha256;
  } catch { signal?.throwIfAborted(); return false; }
}

/**
 * Settle an uploaded backup on the store's own check, or download and compare
 * it. A download that does not match ends the store's credit for every server
 * process at once, and says so where an operator is paged.
 */
export async function checkStoredHarnessBackup(input: { db: Db; storage: StorageService; ref: NativeHarnessObjectReference;
  stored: PutFileResult; signal?: AbortSignal; download: () => Promise<void> }): Promise<void> {
  const { ref } = input, backup = { companyId: ref.companyId, backupId: ref.id, byteSize: ref.byteSize };
  const proved = await storeHoldsUpload(input.storage, ref, input.stored, input.signal);
  if (proved && settledSinceDownload < FULL_DOWNLOAD_INTERVAL - 1) { settledSinceDownload++; return; }
  const reason = !proved ? "store_gave_no_proof" : settledSinceDownload === Number.POSITIVE_INFINITY ? "first_since_start" : "sample";
  try { await input.download(); }
  catch (error) {
    if (error instanceof Error && /^native_harness_storage_(?:hash|size)_mismatch$/.test(error.message)) {
      logger.error({ ...backup, reason, err: error }, "native_harness_backup_store_mismatch: a stored session backup is not what was uploaded; every backup is downloaded and compared again");
      captureException(error);
      const settings = await instanceSettingsService(input.db).updateGeneral({ storeCheckedBackupProviders: [] });
      await logActivity(input.db, { companyId: ref.companyId, actorType: "system", actorId: "native-harness-backup",
        action: "instance.settings.general_updated", entityType: "instance_settings", entityId: settings.id,
        details: { changedKeys: ["storeCheckedBackupProviders"], reason: "native_harness_backup_store_mismatch", backupId: ref.id } });
    }
    throw error;
  }
  if (proved) settledSinceDownload = 0;
  logger.info({ ...backup, reason }, "Native harness backup downloaded in full after its upload");
}
