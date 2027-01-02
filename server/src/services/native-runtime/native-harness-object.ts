// The encrypted native harness object format: its reference, AAD binding,
// ciphertext receipt, key unwrap and decipher. Restore and the session export
// both use these, so they read an object with the same code. This module
// imports no server configuration: loading it has no side effects.
import { createDecipheriv, createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { pipeline } from "node:stream/promises";
import { Transform, type Writable } from "node:stream";
import { createZstdDecompress } from "node:zlib";
import type { nativeHarnessBackups } from "@paperclipai/db/schema/native_harness_backups";
import type { GetObjectResult } from "../../storage/types.js";
import type { NativeProviderArtifactReceipt } from "./native-provider-artifacts.js";
import { MAX_NATIVE_HARNESS_OBJECT_BYTES } from "./native-harness-backup-archive.js";

export const NATIVE_HARNESS_OBJECT_SCHEMA = "paperclip.native-harness-object.v1";
const SCHEMA = NATIVE_HARNESS_OBJECT_SCHEMA;
/** A zstd archive compressed before encryption. This server reads v2 but still writes v1. */
export const NATIVE_HARNESS_OBJECT_SCHEMA_V2 = "paperclip.native-harness-object.v2";
/** byteSize always counts stored bytes. Only v2 needs a separate archive size. */
type NativeHarnessObjectFormat = { schema: typeof SCHEMA; encoding?: undefined; plaintextBytes?: undefined }
  | { schema: typeof NATIVE_HARNESS_OBJECT_SCHEMA_V2; encoding: "zstd"; plaintextBytes: number };
export type NativeHarnessObjectBinding = { companyId: string; scopeDigest: string; id: string };
export type NativeHarnessObjectReference = NativeHarnessObjectBinding & NativeHarnessObjectFormat & {
  objectKey: string; sha256: string; byteSize: number;
  material: Record<string, unknown>; manifestSha256: string;
  providerArtifacts?: NativeProviderArtifactReceipt;
  /** Fork: whose broken-off turn this is a record of (broken-off-turn.fork.ts). */
  brokenOff?: Record<string, unknown>;
  /** Fork: what the store said about the version that the save made: its own SHA-256, as S3 writes it, and its size. */
  storeCheck?: { versionId: string; sha256: string; byteSize: number; at: string };
  /** Fork: the version that was last fetched in full and opened. */
  fullRead?: { versionId: string; byteSize: number; at: string };
};
/** The unwrapped per-object key record. `key` is secret: never log, return or retain it. */
export type NativeHarnessObjectKeyRecord = {
  schema?: unknown; encoding?: unknown; id?: unknown; companyId?: unknown; scopeDigest?: unknown;
  key: string; iv: string; tag: string; plaintext?: { sha256?: unknown; byteSize?: unknown };
};
type Row = typeof nativeHarnessBackups.$inferSelect;
type Binding = NativeHarnessObjectBinding;
type Reference = NativeHarnessObjectReference;

/** Fork: what a save's row binds, to compare it before and after a reading. When the server last fetched the object, or
 * tried to, says nothing about that, and the look before a sandbox is removed can note it while somebody else reads. */
export function boundReference(stored: Row["reference"]): string {
  const { fullRead: _fullRead, readTry: _readTry, ...bound } = stored;
  return JSON.stringify(bound);
}

export function fail(reason: string): never { throw new Error(`native_harness_storage_${reason}`); }
/** Fork: this copy itself is damaged or gone, so another try reads the same. An outage of the storage is neither. */
export const isDamagedSave = (error: unknown): boolean => error instanceof Error && ((error as { status?: unknown }).status === 404
  || /^native_harness_storage_(?:hash_mismatch|size_mismatch|reference_invalid|binding_mismatch|plaintext_mismatch)$/.test(error.message));
export const aad = (ref: Binding & NativeHarnessObjectFormat) => Buffer.from(JSON.stringify([ref.schema, ...(ref.encoding ? [ref.encoding] : []),
  ref.companyId, ref.scopeDigest, ref.id]));
const validByteSize = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value > 0 && value <= MAX_NATIVE_HARNESS_OBJECT_BYTES;

export function reference(row: Row): Reference {
  const ref = row.reference as Reference;
  const known = ref.schema === SCHEMA ? ref.encoding === undefined && ref.plaintextBytes === undefined
    : ref.schema === NATIVE_HARNESS_OBJECT_SCHEMA_V2 && ref.encoding === "zstd" && validByteSize(ref.plaintextBytes);
  if (!known || ref.id !== row.id || ref.companyId !== row.companyId || ref.scopeDigest !== row.scopeDigest
    || !/^[a-f0-9]{64}$/.test(ref.scopeDigest) || !/^[a-f0-9]{64}$/.test(ref.sha256)
    || ref.manifestSha256 !== row.manifestSha256 || !/^sha256:[a-f0-9]{64}$/.test(ref.manifestSha256)
    || ref.objectKey !== `${row.companyId}/native-harness-backups/${row.scopeDigest}/${row.id}.pchn`
    || !validByteSize(ref.byteSize)
    || !ref.material || typeof ref.material !== "object") fail("reference_invalid");
  return ref;
}

export async function digest(file: string, signal?: AbortSignal) {
  const hash = createHash("sha256"); let byteSize = 0;
  for await (const bytes of createReadStream(file, { signal })) { hash.update(bytes); byteSize += bytes.length; }
  return { sha256: hash.digest("hex"), byteSize };
}

/**
 * Take one GET response: stream it to a 0600 `wx` file (or count it), and
 * require the exact ciphertext size and SHA-256 of the reference.
 */
export async function receiveObject(object: GetObjectResult, ref: Reference, target?: string, signal?: AbortSignal,
  onBytes?: (byteSize: number) => void) {
  const hash = createHash("sha256"); let byteSize = 0;
  const observed = new Transform({ highWaterMark: 256 * 1024, transform(bytes, _encoding, callback) {
    hash.update(bytes); byteSize += bytes.length; onBytes?.(byteSize);
    callback(byteSize > ref.byteSize ? new Error("native_harness_storage_size_mismatch") : null, bytes);
  } });
  try {
    if (target) await pipeline(object.stream, observed, createWriteStream(target, { flags: "wx", mode: 0o600 }), { signal });
    else for await (const bytes of object.stream) {
      signal?.throwIfAborted(); hash.update(bytes); byteSize += bytes.length;
      if (byteSize > ref.byteSize) fail("size_mismatch");
    }
    if (byteSize !== ref.byteSize || hash.digest("hex") !== ref.sha256) fail("hash_mismatch");
  } finally { object.stream.destroy(); }
}

/** Unwrap the per-object key record with the server's master-key cipher and check it names this object. */
export function unwrapNativeHarnessObjectKey(ref: Reference, cipher: { decrypt(material: never): string }): NativeHarnessObjectKeyRecord {
  const wrapped = JSON.parse(cipher.decrypt(ref.material as never));
  if (wrapped.schema !== ref.schema || wrapped.encoding !== ref.encoding || wrapped.id !== ref.id || wrapped.companyId !== ref.companyId
    || wrapped.scopeDigest !== ref.scopeDigest || (ref.encoding && wrapped.plaintext?.byteSize !== ref.plaintextBytes)) fail("binding_mismatch");
  return wrapped;
}

/** AES-256-GCM decipher bound to this object's AAD and tag. Its `final()` authenticates every byte. */
export function createNativeHarnessObjectDecipher(ref: Binding & NativeHarnessObjectFormat, wrapped: Pick<NativeHarnessObjectKeyRecord, "iv" | "tag">, key: Buffer) {
  const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(wrapped.iv, "base64"));
  decipher.setAAD(aad(ref)); decipher.setAuthTag(Buffer.from(wrapped.tag, "base64"));
  return decipher;
}

/**
 * Decompress a v2 archive and stop at the size its key record names. Give it
 * only bytes whose GCM tag was already checked.
 */
export function nativeHarnessArchiveDecoder(ref: Reference): Transform[] {
  if (!ref.encoding) return [];
  let bytes = 0;
  return [createZstdDecompress(), new Transform({ transform(chunk: Buffer, _encoding, callback) {
    bytes += chunk.length;
    if (bytes > ref.plaintextBytes) return callback(new Error("native_harness_storage_plaintext_mismatch"));
    callback(null, chunk);
  } })];
}
/** Whether zlib refused the bytes: cut, or not the recorded encoding. A server without memory says nothing against them. */
export const isNativeHarnessDecodeFailure = (error: unknown) => /^(?:ZSTD|Z)_(?!error_memory_allocation$|MEM_ERROR$)/.test(String((error as NodeJS.ErrnoException | null)?.code ?? ""));

/** Decompress the opened file of a v2 object, whose tag was checked when it was written, into `target`. */
export async function decodeNativeHarnessArchive(ref: Reference, opened: string, target: Writable, signal?: AbortSignal) {
  try {
    // zlib takes its memory here. Only then is the file opened: a pipeline that never began closes nothing.
    const decoder = nativeHarnessArchiveDecoder(ref);
    await pipeline([createReadStream(opened), ...decoder, target], { signal });
  } catch (error) {
    target.destroy();
    if (isNativeHarnessDecodeFailure(error)) fail("plaintext_mismatch");
    // No memory is this server's trouble. By this code a start waits, and does not give the save up.
    if (/^(?:ZSTD_error_memory_allocation|Z_MEM_ERROR|ERR_ZLIB_INITIALIZATION_FAILED)$/.test(String((error as NodeJS.ErrnoException | null)?.code ?? ""))) throw Object.assign(new Error("native_harness_storage_no_memory", { cause: error }), { code: "ENOMEM" });
    throw error;
  }
}

/** The archive must have the size and SHA-256 the writer recorded. */
export function assertNativeHarnessPlaintext(actual: { sha256: string; byteSize: number }, wrapped: Pick<NativeHarnessObjectKeyRecord, "plaintext">) {
  if (actual.sha256 !== wrapped.plaintext?.sha256 || actual.byteSize !== wrapped.plaintext?.byteSize) fail("plaintext_mismatch");
}
