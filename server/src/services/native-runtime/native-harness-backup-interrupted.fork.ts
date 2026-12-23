import { rm } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { and, desc, eq, gte, inArray, isNotNull, isNull, ne, notExists, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { HttpError } from "../../errors.js";
import { logger } from "../../middleware/logger.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { SecretProviderClientError } from "../../secrets/types.js";
import { isCredentialRejectionCode, recordedStorageFailureDiagnostics } from "../../storage/storage-unavailable.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";
import { NATIVE_PROVIDER_STATE_UNSAVED_KEY } from "./native-session-resume.js";

type Row = typeof nativeHarnessBackups.$inferSelect;
type Restore = { db: Db; companyId: string; scopeDigest: string; currentRunId: string; signal?: AbortSignal };

/** Only the saving controller's own last turn, not a pre-copy, migration, or a predecessor saved by a successor.
 * The run must have settled without a change of owner or a decision to abandon its provider state. */
async function interruptedSave({ db, companyId, scopeDigest, currentRunId }: Restore) {
  const confirmed = alias(nativeHarnessBackups, "confirmed_save");
  const confirmedRun = alias(heartbeatRuns, "confirmed_run");
  const later = alias(heartbeatRuns, "later_run");
  // Every event advances its run's activity clock. Allow an hour of clock skew.
  // OFFSET 0 keeps this an indexed probe per session run, not a scan of all the company's recent events.
  const laterWork = db.select({ id: later.id }).from(later).where(and(
    eq(later.companyId, companyId), eq(later.nativeSessionId, heartbeatRuns.nativeSessionId), ne(later.id, currentRunId),
    gte(later.updatedAt, sql`${nativeHarnessBackups.createdAt} - interval '1 hour'`),
    sql`exists (select 1 from ${heartbeatRunEvents} where ${and(
      eq(heartbeatRunEvents.runId, later.id), eq(heartbeatRunEvents.companyId, companyId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES]),
      gte(heartbeatRunEvents.createdAt, nativeHarnessBackups.createdAt))} offset 0)`,
  ));
  const [found] = await db.select({ save: nativeHarnessBackups }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeHarnessBackups.runId), eq(heartbeatRuns.companyId, companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, nativeHarnessBackups.issueId)))
    .where(and(
      eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, scopeDigest),
      eq(nativeHarnessBackups.status, "pending"), ne(heartbeatRuns.id, currentRunId),
      sql`${nativeHarnessBackups.reference}->'runtimeOwner' = jsonb_build_object('bootId', ${nativeRunFinalizations.controllerBootId},
        'generation', ${nativeRunFinalizations.controllerGeneration})`,
      isNotNull(heartbeatRuns.finishedAt), isNotNull(heartbeatRuns.nativeSessionId),
      isNull(sql`${heartbeatRuns.runnerProfileJson}->${NATIVE_PROVIDER_STATE_UNSAVED_KEY}`),
      eq(nativeRunFinalizations.phase, "committed"), isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
      notExists(db.select({ id: confirmed.id }).from(confirmed).innerJoin(confirmedRun, eq(confirmedRun.id, confirmed.runId))
        .where(and(eq(confirmed.companyId, companyId), eq(confirmed.scopeDigest, scopeDigest),
          eq(confirmed.status, "current"), gte(confirmedRun.createdAt, heartbeatRuns.createdAt)))),
      notExists(laterWork),
    )).orderBy(desc(heartbeatRuns.createdAt), desc(nativeHarnessBackups.createdAt)).limit(1);
  return found?.save;
}

// Only failures of the saved data. In particular, neither a launch-file transfer timeout nor a local
// cache or filesystem fault says anything about the remote copy. Never log the originating exception.
const invalidData = new Set([
  "native_harness_archive_invalid",
  ...["reference_invalid", "binding_mismatch", "key_invalid", "size_mismatch", "hash_mismatch", "plaintext_mismatch",
    "manifest_mismatch", "provider_artifacts_mismatch"].map(reason => `native_harness_storage_${reason}`),
  ...["receipt_invalid", "manifest_invalid", "target_invalid", "account_invalid", "launch_root_invalid", "unavailable",
    "reference_invalid", "descriptor_invalid", "binding_mismatch", "key_invalid", "object_changed", "size_mismatch", "size_limit"]
    .map(reason => `native_provider_artifacts_${reason}`),
]);

function objectDenied(error: unknown) {
  const failure = recordedStorageFailureDiagnostics(error);
  return failure?.operation === "get_object" && failure.httpStatus === 403
    && !isCredentialRejectionCode(failure.errorCode, failure.httpStatus);
}

// Retry only the affected object's download and ciphertext check, inside its existing deadline.
// Never repeat local publication, or download the whole session again for a faulty launch file.
const damagedDownload = new Set([
  "native_harness_storage_size_mismatch", "native_harness_storage_hash_mismatch",
  "native_provider_artifacts_size_mismatch", "native_provider_artifacts_object_changed",
]);

async function download(target: string, signal: AbortSignal | undefined, receive: () => Promise<void>) {
  try { await receive(); }
  catch (error) {
    signal?.throwIfAborted();
    if (!objectDenied(error) && !(error instanceof Error && damagedDownload.has(error.message))) throw error;
    // Both receivers create their own private scratch file exclusively. Drop the failed attempt
    // before reopening it, including the partial file left when the stream exceeded its limit.
    await rm(target, { force: true });
    await delay(2_000, undefined, { signal });
    signal?.throwIfAborted();
    await receive();
  }
}

export type InterruptedSaveReader = {
  cipher: Pick<ReturnType<typeof createLocalEncryptedCipher>, "decrypt">;
  download: typeof download;
};

function unusableSave(error: unknown): string | null {
  if (error instanceof HttpError && error.status === 404) return "object_missing";
  if (error instanceof SecretProviderClientError) return "key_unreadable";
  if (objectDenied(error)) return "object_denied";
  return error instanceof Error && invalidData.has(error.message) ? error.message : null;
}

/** Verify and install locally just as for current. Never promote the row or supersede the last confirmed save.
 * A Stop, lost lease or infrastructure failure must not silently discard a potentially good conversation. */
export async function restoreInterruptedSave(input: Restore,
  restore: (row: Row, reader: InterruptedSaveReader) => Promise<boolean>): Promise<boolean> {
  const save = await interruptedSave(input);
  if (!save) return false;
  const log = { backupId: save.id, sourceRunId: save.runId, runId: input.currentRunId };
  // Master-key I/O and envelope decryption can throw the same error. Resolve the master key outside
  // the data-error boundary, once for both the backup and its launch files. Retry one failed file read.
  input.signal?.throwIfAborted();
  let cipher;
  try { cipher = createLocalEncryptedCipher("read"); }
  catch (error) {
    if (!(error instanceof SecretProviderClientError)) throw error;
    input.signal?.throwIfAborted();
    logger.warn(log, "Retrying the master key read for an interrupted session save");
    cipher = createLocalEncryptedCipher("read");
  }
  try {
    await restore(save, { cipher, download });
  } catch (error) {
    input.signal?.throwIfAborted();
    const reason = unusableSave(error);
    if (!reason) throw error;
    logger.warn({ ...log, reason }, "An interrupted session save cannot be used; restoring the save before it");
    return false;
  }
  logger.info(log, "Restored a session save that a server stop had left unconfirmed");
  return true;
}
