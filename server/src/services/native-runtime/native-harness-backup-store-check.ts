import { eq } from "drizzle-orm";
import { instanceSettings, type Db } from "@paperclipai/db";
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

/** The check was switched off while a backup that relies on it was on its way to become current. */
export class StoreCheckWithdrawn extends Error {
  constructor() { super("native_harness_backup_store_check_withdrawn"); }
}

/**
 * Read the setting again in the transaction that makes the backup current, and
 * keep it from changing until that commits. So a save that began before the
 * check was switched off cannot rely on it afterwards.
 */
export async function assertStoreCheckHeld(tx: Pick<Db, "select">, providerKind: unknown): Promise<void> {
  const [row] = await tx.select({ general: instanceSettings.general }).from(instanceSettings)
    .where(eq(instanceSettings.singletonKey, "default")).for("share");
  const providers = row?.general.storeCheckedBackupProviders;
  if (!Array.isArray(providers) || !providers.includes(providerKind)) throw new StoreCheckWithdrawn();
}

/** The store does not take the SHA-256 header at all. A digest that does not match is `BadDigest`, and stays an error. */
export const storeRefusesDigest = (error: unknown) =>
  ["NotImplemented", "InvalidRequest", "InvalidArgument"].includes(String((error as { name?: unknown } | null)?.name));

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

type StoredBackup = { db: Db; ref: NativeHarnessObjectReference; download: () => Promise<void> };

/**
 * Settle an uploaded backup on the store's own check (true), or download and
 * compare it (false).
 */
export async function checkStoredHarnessBackup(input: StoredBackup & { storage: StorageService; stored: PutFileResult; signal?: AbortSignal }): Promise<boolean> {
  const proved = await storeHoldsUpload(input.storage, input.ref, input.stored, input.signal);
  if (proved && settledSinceDownload < FULL_DOWNLOAD_INTERVAL - 1) { settledSinceDownload++; return true; }
  await downloadStoredHarnessBackup(input, !proved ? "store_gave_no_proof"
    : settledSinceDownload === Number.POSITIVE_INFINITY ? "first_since_start" : "sample");
  if (proved) settledSinceDownload = 0;
  return false;
}

/**
 * Download and compare. Bytes that do not match end the store's credit for
 * every server process at once, and say so where an operator is paged.
 */
export async function downloadStoredHarnessBackup(input: StoredBackup, reason: string): Promise<void> {
  const { ref } = input, backup = { companyId: ref.companyId, backupId: ref.id, byteSize: ref.byteSize };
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
  logger.info({ ...backup, reason }, "Native harness backup downloaded in full after its upload");
}
