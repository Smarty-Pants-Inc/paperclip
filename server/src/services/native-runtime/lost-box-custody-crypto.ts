// The lost-box custody copy's object encryption and the Pi session's streamed parts. Each object body is one
// self-contained envelope in the native harness object format (native-harness-object.ts): AES-256-GCM under a fresh per-object
// key, its key record (key, IV, tag, plaintext SHA-256 and size) wrapped by the server's master-key cipher exactly as the backup
// store wraps it, and the AAD binding the company and the object's key. No retention, no database row, no new scheme.
import { createCipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import {
  NATIVE_HARNESS_OBJECT_SCHEMA, aad, assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher,
  type NativeHarnessObjectBinding, type NativeHarnessObjectKeyRecord,
} from "./native-harness-object.js";

export const LOST_BOX_CUSTODY_ENVELOPE = "paperclip.lost-box-custody-object.v1";
/** The Pi session file is copied whole only up to this size. */
export const MAX_LOST_BOX_CUSTODY_PI_SESSION_BYTES = 64 * 1024 * 1024;
/** Each Pi session part is read from the box, encrypted and stored as its own object, at most this size. */
export const LOST_BOX_CUSTODY_PI_PART_BYTES = 4 * 1024 * 1024;
const MAX_HEADER_BYTES = 64 * 1024;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** Encrypts and decrypts custody objects of one company; every body is bound to that company and to its object key. */
export type LostBoxCustodyCrypto = {
  readonly companyId: string;
  encrypt(plaintext: Buffer, objectKey: string): Buffer;
  /** The plaintext, authenticated; throws `lost_box_custody_object_decrypt_failed` for any other body or key. */
  decrypt(body: Buffer, objectKey: string): Buffer;
};
/** The server's master-key cipher (secrets/local-encrypted-provider.ts), as the harness backup store uses it. */
export type LostBoxCustodyKeyCipher = { encrypt(value: string): unknown; decrypt(material: never): string };

const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
const failed = (): never => { throw new Error("lost_box_custody_object_decrypt_failed"); };
const bindingFor = (companyId: string, objectKey: string, id: string): NativeHarnessObjectBinding =>
  ({ companyId, scopeDigest: sha256(Buffer.from(objectKey)), id });

/** The custody crypto of `companyId` over a given master-key cipher. */
export function lostBoxCustodyCrypto(companyId: string, cipher: LostBoxCustodyKeyCipher): LostBoxCustodyCrypto {
  if (!UUID.test(companyId)) throw new Error("lost_box_custody_object_company_invalid");
  return {
    companyId,
    encrypt(plaintext, objectKey) {
      const binding = bindingFor(companyId, objectKey, randomUUID()), key = randomBytes(32), iv = randomBytes(12);
      const encryptor = createCipheriv("aes-256-gcm", key, iv); encryptor.setAAD(aad(binding));
      const ciphertext = Buffer.concat([encryptor.update(plaintext), encryptor.final()]);
      const material = cipher.encrypt(JSON.stringify({ schema: NATIVE_HARNESS_OBJECT_SCHEMA, ...binding, key: key.toString("base64"),
        iv: iv.toString("base64"), tag: encryptor.getAuthTag().toString("base64"),
        plaintext: { sha256: sha256(plaintext), byteSize: plaintext.byteLength } }));
      key.fill(0);
      return Buffer.concat([Buffer.from(`${LOST_BOX_CUSTODY_ENVELOPE}\n${JSON.stringify({ material })}\n`), ciphertext]);
    },
    decrypt(body, objectKey) {
      const first = body.indexOf(10), second = first < 0 ? -1 : body.indexOf(10, first + 1);
      if (first < 0 || second < 0 || second > MAX_HEADER_BYTES || body.subarray(0, first).toString() !== LOST_BOX_CUSTODY_ENVELOPE) return failed();
      let wrapped: NativeHarnessObjectKeyRecord, key: Buffer | undefined;
      try {
        const { material } = JSON.parse(body.subarray(first + 1, second).toString("utf8")) as { material: unknown };
        wrapped = JSON.parse(cipher.decrypt(material as never)) as NativeHarnessObjectKeyRecord;
      } catch { return failed(); }
      const binding = bindingFor(companyId, objectKey, String(wrapped.id));
      if (wrapped.schema !== NATIVE_HARNESS_OBJECT_SCHEMA || wrapped.companyId !== companyId || wrapped.scopeDigest !== binding.scopeDigest
        || typeof wrapped.id !== "string" || !UUID.test(wrapped.id)) return failed();
      try {
        key = Buffer.from(wrapped.key, "base64");
        const decipher = createNativeHarnessObjectDecipher(binding, wrapped, key);
        const plaintext = Buffer.concat([decipher.update(body.subarray(second + 1)), decipher.final()]);
        assertNativeHarnessPlaintext({ sha256: sha256(plaintext), byteSize: plaintext.byteLength }, wrapped);
        return plaintext;
      } catch { return failed(); } finally { key?.fill(0); }
    },
  };
}

/** The custody crypto of `companyId` with the server's own master key: the real cipher the executor uses. */
export function lostBoxCustodyCryptoFromConfig(companyId: string): LostBoxCustodyCrypto {
  const writer = createLocalEncryptedCipher("write"), reader = createLocalEncryptedCipher("read");
  return lostBoxCustodyCrypto(companyId, { encrypt: value => writer.encrypt(value), decrypt: material => reader.decrypt(material) });
}

/** A file read in bounded slices: the Pi session on the box, or a large local custody file. */
export type LostBoxCustodyPiSession = { size: number; sha256: string; read(offset: number, length: number): Promise<Buffer> };

/**
 * A file in parts of at most LOST_BOX_CUSTODY_PI_PART_BYTES, read in order. Each slice must be exactly the length asked for. After
 * the last part the whole file must have the size and SHA-256 recorded for it, or this throws `mismatch`; the caller then writes
 * no manifest, so the copy is never complete.
 */
export async function* lostBoxCustodyParts(source: LostBoxCustodyPiSession, mismatch: string, signal?: AbortSignal):
  AsyncGenerator<{ index: number; bytes: Buffer }> {
  if (!Number.isSafeInteger(source.size) || source.size < 0 || !/^[a-f0-9]{64}$/.test(source.sha256)) throw new Error(mismatch);
  if (source.size > MAX_LOST_BOX_CUSTODY_PI_SESSION_BYTES) throw new Error("lost_box_custody_object_too_large");
  const whole = createHash("sha256");
  let offset = 0, index = 0;
  do {
    signal?.throwIfAborted();
    const length = Math.min(LOST_BOX_CUSTODY_PI_PART_BYTES, source.size - offset);
    const bytes = await source.read(offset, length);
    if (!Buffer.isBuffer(bytes) || bytes.byteLength !== length) throw new Error(mismatch);
    whole.update(bytes); offset += length; index += 1;
    yield { index, bytes };
  } while (offset < source.size);
  if (whole.digest("hex") !== source.sha256) throw new Error(mismatch);
}
