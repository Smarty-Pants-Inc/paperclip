// The encrypted native harness object format: its reference, AAD binding,
// ciphertext receipt, key unwrap and decipher. Restore and the session export
// both use these, so they read an object with the same code. This module
// imports no server configuration: loading it has no side effects.
import { createDecipheriv, createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { pipeline } from "node:stream/promises";
import { Transform } from "node:stream";
import type { nativeHarnessBackups } from "@paperclipai/db/schema/native_harness_backups";
import type { GetObjectResult } from "../../storage/types.js";
import type { NativeProviderArtifactReceipt } from "./native-provider-artifacts.js";
import { MAX_NATIVE_HARNESS_OBJECT_BYTES } from "./native-harness-backup-archive.js";

export const NATIVE_HARNESS_OBJECT_SCHEMA = "paperclip.native-harness-object.v1";
const SCHEMA = NATIVE_HARNESS_OBJECT_SCHEMA;
export type NativeHarnessObjectBinding = { companyId: string; scopeDigest: string; id: string };
export type NativeHarnessObjectReference = NativeHarnessObjectBinding & {
  schema: typeof SCHEMA; objectKey: string; sha256: string; byteSize: number;
  material: Record<string, unknown>; manifestSha256: string;
  providerArtifacts?: NativeProviderArtifactReceipt;
  /** Fork: whose broken-off turn this is a record of (broken-off-turn.fork.ts). */
  brokenOff?: Record<string, unknown>;
  /** Fork: the server that stores a finished turn from its disk (finished-turn-save.fork.ts). */
  uploader?: { bootId: string };
  /** Fork: what the store said about the version that the save made: its own SHA-256, as S3 writes it, and its size. */
  storeCheck?: { versionId: string; sha256: string; byteSize: number; at: string };
  /** Fork: the version that was last fetched in full and opened. */
  fullRead?: { versionId: string; byteSize: number; at: string };
};
/** The unwrapped per-object key record. `key` is secret: never log, return or retain it. */
export type NativeHarnessObjectKeyRecord = {
  schema?: unknown; id?: unknown; companyId?: unknown; scopeDigest?: unknown;
  key: string; iv: string; tag: string; plaintext?: { sha256?: unknown; byteSize?: unknown };
};
type Row = typeof nativeHarnessBackups.$inferSelect;
type Binding = NativeHarnessObjectBinding;
type Reference = NativeHarnessObjectReference;

export function fail(reason: string): never { throw new Error(`native_harness_storage_${reason}`); }
/** Fork: this copy itself is damaged or gone, so another try reads the same. An outage of the storage is neither. */
export const isDamagedSave = (error: unknown): boolean => error instanceof Error && ((error as { status?: unknown }).status === 404
  || /^native_harness_storage_(?:hash_mismatch|size_mismatch|reference_invalid|binding_mismatch|plaintext_mismatch)$/.test(error.message));
export const aad = (binding: Binding) => Buffer.from(JSON.stringify([SCHEMA, binding.companyId, binding.scopeDigest, binding.id]));

export function reference(row: Row): Reference {
  const ref = row.reference as Reference;
  if (ref.schema !== SCHEMA || ref.id !== row.id || ref.companyId !== row.companyId || ref.scopeDigest !== row.scopeDigest
    || !/^[a-f0-9]{64}$/.test(ref.scopeDigest) || !/^[a-f0-9]{64}$/.test(ref.sha256)
    || ref.manifestSha256 !== row.manifestSha256 || !/^sha256:[a-f0-9]{64}$/.test(ref.manifestSha256)
    || ref.objectKey !== `${row.companyId}/native-harness-backups/${row.scopeDigest}/${row.id}.pchn`
    || !Number.isSafeInteger(ref.byteSize) || ref.byteSize <= 0 || ref.byteSize > MAX_NATIVE_HARNESS_OBJECT_BYTES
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
  if (wrapped.schema !== SCHEMA || wrapped.id !== ref.id || wrapped.companyId !== ref.companyId
    || wrapped.scopeDigest !== ref.scopeDigest) fail("binding_mismatch");
  return wrapped;
}

/** AES-256-GCM decipher bound to this object's AAD and tag. Its `final()` authenticates every byte. */
export function createNativeHarnessObjectDecipher(ref: Binding, wrapped: Pick<NativeHarnessObjectKeyRecord, "iv" | "tag">, key: Buffer) {
  const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(wrapped.iv, "base64"));
  decipher.setAAD(aad(ref)); decipher.setAuthTag(Buffer.from(wrapped.tag, "base64"));
  return decipher;
}

/** The decrypted archive must have the size and SHA-256 the writer recorded. */
export function assertNativeHarnessPlaintext(actual: { sha256: string; byteSize: number }, wrapped: Pick<NativeHarnessObjectKeyRecord, "plaintext">) {
  if (actual.sha256 !== wrapped.plaintext?.sha256 || actual.byteSize !== wrapped.plaintext?.byteSize) fail("plaintext_mismatch");
}
