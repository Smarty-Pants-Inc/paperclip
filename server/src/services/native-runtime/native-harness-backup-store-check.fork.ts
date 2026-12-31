// Fork: proof that the store holds a saved conversation, without fetching it again after every save.
//
// After a save: the SHA-256 of the sealed file is made before it is sent and goes along with the upload. The store computes it
// itself, refuses other bytes and keeps it with the version it made. A HEAD on exactly that version then has to report this sum
// and this size. A store that does not answer so proves nothing: the save is fetched and compared, as before. An answer that
// names another sum or size refuses the save, and the last one stays current.
// Before the last other copy goes, that is before a sandbox is removed: the save is fetched once and opened. The row remembers
// which version that was, and the same version is not fetched again.
import { createHash } from "node:crypto";
import { createWriteStream } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Transform, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { eq, sql } from "drizzle-orm";
import { nativeHarnessBackups, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import type { HeadObjectResult, PutFileResult, StorageService } from "../../storage/types.js";
import { assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, decodeNativeHarnessArchive, fail, unwrapNativeHarnessObjectKey,
  type NativeHarnessObjectReference } from "./native-harness-object.js";

/** A store that has not answered by then has proved nothing. */
const STORE_ANSWER_MS = 30_000;
const patience = (signal?: AbortSignal) => signal ? AbortSignal.any([signal, AbortSignal.timeout(STORE_ANSWER_MS)]) : AbortSignal.timeout(STORE_ANSWER_MS);

/** The store does not take a SHA-256 at all. Bytes that do not match their sum are `BadDigest`, and stay an error. */
const refusesSums = (error: unknown) => ["NotImplemented", "InvalidRequest", "InvalidArgument"].includes(String((error as { name?: unknown } | null)?.name));

/** Send with the sum. A store that refuses the sum itself gets the upload without it, and then has nothing to answer with. */
export async function uploadWithStoreSum(upload: (storeSum: boolean) => Promise<PutFileResult>): Promise<PutFileResult> {
  try { return await upload(true); }
  catch (error) { if (!refusesSums(error)) throw error; }
  return upload(false);
}

/** S3 writes the sum of an upload in parts with their count behind it. A sum of another kind says nothing about this one. */
const kindOf = (sum: string) => { const found = /^[A-Za-z0-9+/]{43}=(-\d+)?$/.exec(sum); return found ? found[1] ?? "whole" : null; };

/** The code word of an error for the log. A store writes that word itself, so anything that does not look like one stays out. */
export const errorWord = (error: unknown) => {
  const name = (error as { name?: unknown } | null | undefined)?.name;
  return typeof name === "string" && /^[A-Za-z][A-Za-z0-9._-]{0,63}$/.test(name) ? name : "unknown";
};

/** Since this server started. The log line of a fetched save carries both, so a store that never answers shows up as one that saves nothing. */
const saves = { settled: 0, fetched: 0 };

/** What the store itself says about the version that this upload made, or null if it proves nothing. */
export async function storeCheckOf(storage: StorageService, ref: NativeHarnessObjectReference, uploaded: PutFileResult, signal?: AbortSignal) {
  const backup = { companyId: ref.companyId, backupId: ref.id, byteSize: ref.byteSize }, { stored } = uploaded;
  const unproved = (reason: string, error?: unknown) => {
    saves.fetched++;
    const { $metadata } = (error ?? {}) as { $metadata?: { httpStatusCode?: unknown } };
    logger.warn({ ...backup, reason, ...(error ? { errorName: errorWord(error), status: $metadata?.httpStatusCode } : {}), savesFetched: saves.fetched, savesSettled: saves.settled },
      "native_harness_storage_save_fetched: the store did not prove a saved conversation with its own sum, so it is fetched and compared");
    return null;
  };
  if (!stored) return unproved("no_sum_sent_or_no_version");
  let head: HeadObjectResult;
  try { head = await storage.headObject(ref.companyId, ref.objectKey, { versionId: stored.versionId, storeSum: true, signal: patience(signal) }); }
  catch (error) { signal?.throwIfAborted(); return unproved("question_failed", error); }
  if (!head.exists || head.versionId !== stored.versionId) return unproved("other_version");
  if (!head.storeSha256 || head.contentLength === undefined || kindOf(head.storeSha256) !== kindOf(stored.sha256)) return unproved("no_sum_answered");
  if (head.storeSha256 !== stored.sha256 || head.contentLength !== ref.byteSize) {
    logger.error({ ...backup, sent: stored.sha256, storedSum: head.storeSha256, storedSize: head.contentLength },
      "native_harness_storage_store_check_mismatch: the store holds something else than the saved conversation that was sent");
    fail("store_check_mismatch");
  }
  saves.settled++;
  return { storeCheck: { versionId: stored.versionId, sha256: stored.sha256, byteSize: ref.byteSize, at: new Date().toISOString() }, etag: head.etag };
}

/** A save on the store's word alone is opened by then (saved-conversation-reading.fork.ts). */
export const READ_AFTER_MS = 24 * 3_600_000;
/** Called with the write of such a save, before it: every server learns when to look, so that none has to ask the database for it. */
export const bookReading = (tx: object) => notifyDeliveryWork(tx, DELIVERY_QUEUES.savedConversationReading, new Date(Date.now() + READ_AFTER_MS).toISOString());

/** Fetch the whole save and open it, unless exactly the version that the store shows now was fetched and opened before. */
export async function readBeforeRemoval(db: Db, storage: StorageService, ref: NativeHarnessObjectReference, signal?: AbortSignal): Promise<void> {
  if (ref.fullRead) {
    const head = await storage.headObject(ref.companyId, ref.objectKey, { storeSum: true, signal: patience(signal) })
      .catch(() => { signal?.throwIfAborted(); return undefined; });
    if (head?.exists && head.versionId === ref.fullRead.versionId && head.contentLength === ref.byteSize) return;
  }
  const wrapped = unwrapNativeHarnessObjectKey(ref, createLocalEncryptedCipher("read")), key = Buffer.from(wrapped.key, "base64");
  let scratch: string | undefined;
  try {
    if (key.length !== 32) fail("key_invalid");
    const decipher = createNativeHarnessObjectDecipher(ref, wrapped, key), object = await storage.getObject(ref.companyId, ref.objectKey, { signal });
    // A compressed save is unpacked only after its tag was checked over the whole file. So it waits for that on this server's disk.
    if (ref.encoding) scratch = await mkdtemp(join(tmpdir(), "pc-harness-check-"));
    const file = scratch && join(scratch, "opened"), count = () => new Writable({ write(bytes: Buffer, _encoding, callback) { plaintext.update(bytes); opened += bytes.length; callback(); } });
    const ciphertext = createHash("sha256"), plaintext = createHash("sha256");
    let received = 0, opened = 0;
    await pipeline(object.stream, new Transform({
      transform(bytes: Buffer, _encoding, callback) {
        ciphertext.update(bytes); received += bytes.length;
        callback(received > ref.byteSize ? new Error("native_harness_storage_size_mismatch") : null, bytes);
      },
      flush(callback) {
        callback(received === ref.byteSize && ciphertext.digest("hex") === ref.sha256 ? null : new Error("native_harness_storage_hash_mismatch"));
      },
    }), decipher, file ? createWriteStream(file, { flags: "wx", mode: 0o600 }) : count(), { signal });
    if (file) await decodeNativeHarnessArchive(ref, file, count(), signal);
    assertNativeHarnessPlaintext({ sha256: plaintext.digest("hex"), byteSize: opened }, wrapped);
    // Without a version nothing says later that it is still the same object.
    if (!object.versionId || object.versionId === "null") return;
    const fullRead = { versionId: object.versionId, byteSize: ref.byteSize, at: new Date().toISOString() };
    await db.update(nativeHarnessBackups).set({ reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({ fullRead })}::jsonb` })
      .where(eq(nativeHarnessBackups.id, ref.id));
  } finally { key.fill(0); if (scratch) await rm(scratch, { recursive: true, force: true }); }
}
