import { createHash } from "node:crypto";
import { closeSync, openSync, readFileSync, readSync } from "node:fs";
import { basename, join } from "node:path";
import { loadConfig } from "../../config.js";
import { createStorageProviderFromConfig } from "../../storage/provider-registry.js";
import type { StorageProvider } from "../../storage/types.js";
import { verifyLostBoxCustody } from "./lost-box-custody.js";
import { LOST_BOX_CUSTODY_PI_PART_BYTES, lostBoxCustodyParts, type LostBoxCustodyCrypto, type LostBoxCustodyPiSession } from "./lost-box-custody-crypto.js";

/**
 * The same files and manifest as the local custody copy (lost-box-custody.ts), plus the Pi session file when the caller supplies
 * it, in the object store under a dedicated prefix with no expiry of ours. Every object body is encrypted for its company and its
 * own key (lost-box-custody-crypto.ts, the native harness object format) and created only, never overwritten (a conditional put,
 * If-None-Match '*'), through the server's own storage provider. The object manifest goes last and is encrypted too: it names
 * each object and its plaintext SHA-256 and size, so its presence means every object is there. After the puts every object is read
 * back, decrypted and checked against it; only then is the copy reported verified. An object that already exists must decrypt to
 * exactly the same plaintext (a retry); anything else is a conflict, never replaced. Nothing in this module deletes an object, and
 * no retention code of ours addresses this prefix (backup expiry deletes only backup rows' own trees).
 */
export const LOST_BOX_CUSTODY_OBJECT_PREFIX = "lost-box-custody";
export const LOST_BOX_CUSTODY_OBJECT_MANIFEST_SCHEMA = "paperclip.lost-box-custody-objects.v1";

type Piece = { name: string; sha256: string; byteSize: number };
/** One stored file: a single object of that name, or (over LOST_BOX_CUSTODY_PI_PART_BYTES) its parts `<name>.part-0001`, ... */
type ManifestEntry = Piece & { parts?: Piece[] };
type ObjectManifest = {
  schema: typeof LOST_BOX_CUSTODY_OBJECT_MANIFEST_SCHEMA; companyId: string; ownerRunId: string; custody: string;
  localManifestSha256: string; objects: ManifestEntry[]; piSession?: ManifestEntry;
};

const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
const preconditionFailed = (error: unknown) => {
  const value = error as { name?: string; $metadata?: { httpStatusCode?: number } } | null;
  return value?.name === "PreconditionFailed" || value?.$metadata?.httpStatusCode === 412;
};
const partName = (name: string, index: number) => `${name}.part-${String(index).padStart(4, "0")}`;

async function readAll(provider: StorageProvider, objectKey: string, signal?: AbortSignal): Promise<Buffer> {
  const { stream } = await provider.getObject({ objectKey, signal });
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}

/** A verified local custody file, read in bounded slices. */
function localFile(path: string, size: number, digest: string): LostBoxCustodyPiSession {
  return { size, sha256: digest, async read(offset, length) {
    const fd = openSync(path, "r");
    try {
      const bytes = Buffer.alloc(length);
      return bytes.subarray(0, readSync(fd, bytes, 0, length, offset));
    } finally { closeSync(fd); }
  } };
}

export async function publishLostBoxCustodyObjects(input: {
  provider: StorageProvider; keyPrefix?: string; companyId: string; ownerRunId: string; directory: string; signal?: AbortSignal;
  crypto: LostBoxCustodyCrypto; piSession?: LostBoxCustodyPiSession;
}): Promise<{ status: "unsupported" } | { status: "published"; created: string[]; existing: string[]; verified: true }> {
  const { provider, crypto, signal } = input;
  if (!provider.putObjectConditional) return { status: "unsupported" };
  const put = provider.putObjectConditional.bind(provider);
  if (crypto.companyId !== input.companyId) throw new Error("lost_box_custody_object_crypto_company_mismatch");
  const verified = verifyLostBoxCustody(input.directory);
  if (!verified.ok) throw new Error("lost_box_custody_object_source_unverified");
  const custody = basename(input.directory);
  const prefix = [input.keyPrefix, LOST_BOX_CUSTODY_OBJECT_PREFIX, input.companyId, input.ownerRunId, custody].filter(Boolean).join("/");
  const created: string[] = [], existing: string[] = [];
  /** Create one object, encrypted; or find it already there with exactly this plaintext. */
  const publishObject = async (name: string, plaintext: Buffer): Promise<Piece> => {
    const objectKey = `${prefix}/${name}`, body = crypto.encrypt(plaintext, objectKey);
    try {
      await put({ objectKey, body, contentLength: body.byteLength, contentType: "application/octet-stream", ifNoneMatch: "*", signal });
      created.push(name);
    } catch (error) {
      if (!preconditionFailed(error)) throw error;
      // Already there: it must decrypt, for this company and key, to exactly this plaintext; anything else is a conflict and stays.
      let stored: Buffer;
      try { stored = crypto.decrypt(await readAll(provider, objectKey, signal), objectKey); }
      catch { throw new Error("lost_box_custody_object_conflict"); }
      if (!stored.equals(plaintext)) throw new Error("lost_box_custody_object_conflict");
      existing.push(name);
    }
    return { name, sha256: sha256(plaintext), byteSize: plaintext.byteLength };
  };
  /** A file read in slices: one object when it fits one part, else its parts; its whole size and SHA-256 are checked. */
  const publishFile = async (name: string, source: LostBoxCustodyPiSession, mismatch: string): Promise<ManifestEntry> => {
    const pieces: { index: number; bytes: Buffer }[] = [], parts: Piece[] = [];
    if (source.size <= LOST_BOX_CUSTODY_PI_PART_BYTES) {
      for await (const part of lostBoxCustodyParts(source, mismatch, signal)) pieces.push(part);
      return publishObject(name, pieces[0]!.bytes);
    }
    for await (const part of lostBoxCustodyParts(source, mismatch, signal)) parts.push(await publishObject(partName(name, part.index), part.bytes));
    return { name, sha256: source.sha256, byteSize: source.size, parts };
  };
  const localManifest = readFileSync(join(input.directory, "manifest.json"));
  const objects: ManifestEntry[] = [];
  for (const file of [...verified.manifest.files].sort((a, b) => a.name.localeCompare(b.name))) {
    objects.push(await publishFile(file.name, localFile(join(input.directory, file.name), file.size, file.sha256),
      "lost_box_custody_object_source_unverified"));
  }
  objects.push(await publishObject("local-manifest.json", localManifest));
  const piSession = input.piSession ? await publishFile("pi-session", input.piSession, "lost_box_custody_pi_hash_mismatch") : undefined;
  const manifest: ObjectManifest = { schema: LOST_BOX_CUSTODY_OBJECT_MANIFEST_SCHEMA, companyId: input.companyId,
    ownerRunId: input.ownerRunId, custody, localManifestSha256: sha256(localManifest), objects, ...(piSession ? { piSession } : {}) };
  const manifestBytes = Buffer.from(JSON.stringify(manifest));
  await publishObject("manifest.json", manifestBytes);
  // Read back every object, the manifest first, and hold each to the manifest's plaintext SHA-256 and size (a file in parts: each
  // part, and the parts together to the whole file's).
  try {
    const stored = crypto.decrypt(await readAll(provider, `${prefix}/manifest.json`, signal), `${prefix}/manifest.json`);
    if (!stored.equals(manifestBytes)) throw new Error("manifest");
    const readBack = async (piece: Piece) => {
      const objectKey = `${prefix}/${piece.name}`, plaintext = crypto.decrypt(await readAll(provider, objectKey, signal), objectKey);
      if (plaintext.byteLength !== piece.byteSize || sha256(plaintext) !== piece.sha256) throw new Error(piece.name);
      return plaintext;
    };
    for (const entry of piSession ? [...objects, piSession] : objects) {
      if (!entry.parts) { await readBack(entry); continue; }
      const whole = createHash("sha256"); let bytes = 0;
      for (const part of entry.parts) { const plaintext = await readBack(part); whole.update(plaintext); bytes += plaintext.byteLength; }
      if (bytes !== entry.byteSize || whole.digest("hex") !== entry.sha256) throw new Error(entry.name);
    }
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new Error("lost_box_custody_object_readback_failed");
  }
  return { status: "published", created, existing, verified: true };
}

/** The server's own object store for the custody copy: the configured S3 provider and its key prefix, or null when the server is configured without one (a development tree). */
export function configuredLostBoxCustodyProvider(): { provider: StorageProvider; keyPrefix?: string } | null {
  const config = loadConfig();
  if (config.storageProvider !== "s3") return null;
  return { provider: createStorageProviderFromConfig(config) };
}
