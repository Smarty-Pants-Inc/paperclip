// Fork-only custody rules for saved provider sessions. A local save may be
// deleted only when the store holds that same save, byte for byte. Everything
// else is kept in one quarantine that the evidence sweep walks.
import { createHash, randomUUID, type Hash } from "node:crypto";
import { constants, createReadStream, createWriteStream } from "node:fs";
import { lstat, mkdir, mkdtemp, open, readdir, readFile, readlink, rename, rmdir } from "node:fs/promises";
import os from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { pipeline } from "node:stream/promises";
import tar from "tar-stream";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { nativeHarnessBackups, nativeProviderArtifacts, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import type { StorageService } from "../../storage/types.js";
import { boundedNativeHarnessArchive, isUnsavedNativeHarnessSecret, MAX_NATIVE_HARNESS_ENTRIES } from "./native-harness-backup-archive.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, digest, receiveObject, reference,
  unwrapNativeHarnessObjectKey } from "./native-harness-object.js";
import { verifyMaterialized, type Descriptor, type NativeProviderArtifactReceipt } from "./native-provider-artifact-files.js";
import { noteNativeRunnerEvidence } from "./native-runner-evidence-signal.js";

const MAX_MANIFEST_BYTES = 4 * 1024 * 1024;
const STORE_CHECK_TIMEOUT_MS = 15_000;
const RETRY_STAGE_PREFIX = ".retry-";
const DURABLE_STAGE_PREFIX = ".durable-";
const PROVIDER_ARTIFACTS = "provider-artifacts";

type Scope = { companyId: string; scopeDigest: string };

// ---- Content digest -------------------------------------------------------
// The archive hash cannot be compared with a directory: tar headers carry the
// capture time. Both digests below frame the same facts (type, path, mode,
// size, link target and bytes) in the order the archive writer visits them.

function frame(hash: Hash, type: string, name: string, mode: number, detail: number | string) {
  hash.update(`${JSON.stringify([type, name, type === "symlink" ? 0 : mode & 0o777, detail])}\n`);
}

/** The content digest of the exact archive that is encrypted and stored. */
export async function nativeHarnessArchiveContentSha256(archivePath: string, signal?: AbortSignal): Promise<string> {
  const hash = createHash("sha256");
  const archive = tar.extract();
  archive.on("entry", (header, body, next) => {
    body.on("error", () => undefined);
    void (async () => {
      const name = header.type === "directory" ? header.name.replace(/\/$/u, "") : header.name;
      frame(hash, header.type ?? "", name, header.mode ?? 0, header.type === "file" ? header.size ?? 0
        : header.type === "symlink" ? header.linkname ?? "" : 0);
      for await (const bytes of body) hash.update(bytes as Buffer);
    })().then(() => next(), error => archive.destroy(error as Error));
  });
  await pipeline(createReadStream(archivePath), boundedNativeHarnessArchive(), archive, { signal });
  return hash.digest("hex");
}

/** The content digest a save directory would have once archived. */
export async function nativeHarnessTreeContentSha256(root: string, options: {
  excludeRootEntries?: readonly string[]; signal?: AbortSignal;
} = {}): Promise<string> {
  const hash = createHash("sha256");
  let count = 0;
  const visit = async (relative: string): Promise<void> => {
    for (const name of (await readdir(join(root, relative))).sort()) {
      if (!relative && options.excludeRootEntries?.includes(name)) continue;
      options.signal?.throwIfAborted();
      const entry = relative ? `${relative}/${name}` : name;
      const file = join(root, entry), stat = await lstat(file);
      if (stat.isFile() && isUnsavedNativeHarnessSecret(entry)) continue;
      if (++count > MAX_NATIVE_HARNESS_ENTRIES) throw new Error("native_harness_backup_entry_limit");
      if (stat.isDirectory()) {
        frame(hash, "directory", entry, stat.mode, 0);
        await visit(entry);
      } else if (stat.isSymbolicLink()) frame(hash, "symlink", entry, 0, await readlink(file));
      else if (stat.isFile()) {
        const handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
        try {
          const before = await handle.stat();
          if (!before.isFile() || before.ino !== stat.ino || before.dev !== stat.dev) throw new Error("native_harness_backup_source_changed");
          frame(hash, "file", entry, before.mode, before.size);
          let bytes = 0;
          for await (const chunk of handle.createReadStream({ signal: options.signal, autoClose: false })) {
            bytes += chunk.length; hash.update(chunk);
          }
          const after = await handle.stat();
          if (bytes !== before.size || after.mtimeMs !== before.mtimeMs || after.ctimeMs !== before.ctimeMs) {
            throw new Error("native_harness_backup_source_changed");
          }
        } finally { await handle.close(); }
      } else throw new Error("native_harness_backup_unsupported_entry");
    }
  };
  if (!(await lstat(root)).isDirectory()) throw new Error("native_harness_backup_unsupported_entry");
  await visit("");
  return hash.digest("hex");
}

// ---- Proof against the save's own stored version ---------------------------

async function readManifestSha256(root: string): Promise<string | null> {
  const path = join(root, "manifest.json"), stat = await lstat(path);
  if (!stat.isFile() || stat.size > MAX_MANIFEST_BYTES) return null;
  return `sha256:${createHash("sha256").update(await readFile(path)).digest("hex")}`;
}

/** A save made before content digests were recorded: read the object itself. */
async function storedObjectContentSha256(storage: StorageService, ref: ReturnType<typeof reference>,
  wrapped: ReturnType<typeof unwrapNativeHarnessObjectKey>, signal?: AbortSignal): Promise<string> {
  const scratch = await mkdtemp(join(os.tmpdir(), "pc-harness-custody-"));
  const key = Buffer.from(wrapped.key, "base64");
  try {
    const encrypted = join(scratch, "encrypted"), archive = join(scratch, "archive");
    await receiveObject(await storage.getObject(ref.companyId, ref.objectKey, { signal }), ref, encrypted, signal);
    await pipeline(createReadStream(encrypted), createNativeHarnessObjectDecipher(ref, wrapped, key),
      createWriteStream(archive, { flags: "wx", mode: 0o600 }), { signal });
    assertNativeHarnessPlaintext(await digest(archive, signal), wrapped);
    return await nativeHarnessArchiveContentSha256(archive, signal);
  } finally { key.fill(0); await removeNativeHarnessBackup(scratch); }
}

/** Launch files live in their own stored object; a save only refers to them. */
async function providerArtifactsStored(db: Db, companyId: string, receipt: NativeProviderArtifactReceipt, root: string, signal?: AbortSignal) {
  const target = join(root, PROVIDER_ARTIFACTS);
  if (!await lstat(target).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; })) return true;
  const [row] = await db.select().from(nativeProviderArtifacts).where(and(eq(nativeProviderArtifacts.companyId, companyId),
    eq(nativeProviderArtifacts.id, receipt.artifactId), eq(nativeProviderArtifacts.closureDigest, receipt.closureDigest),
    eq(nativeProviderArtifacts.status, "ready")));
  return Boolean(row?.reference) && await verifyMaterialized(target, row!.descriptor as Descriptor, signal);
}

/**
 * Does the store hold this very save? The proof needs a published row for the
 * save's own manifest, an object still present at its recorded size, and equal
 * content digests. The successor's manifest, or an unfinished, abandoned or
 * retired row, proves nothing about these bytes. Any doubt answers false.
 */
export async function nativeHarnessSaveIsStored(input: {
  db: Db; storage: StorageService; companyId?: string; scopeDigest: string; root: string;
  /** Read the whole object when its row predates content digests. */
  readObject?: boolean; signal?: AbortSignal;
}): Promise<boolean> {
  try {
    const manifestSha256 = await readManifestSha256(input.root);
    if (!manifestSha256) return false;
    const rows = await input.db.select().from(nativeHarnessBackups).where(and(
      input.companyId ? eq(nativeHarnessBackups.companyId, input.companyId) : undefined,
      eq(nativeHarnessBackups.scopeDigest, input.scopeDigest), eq(nativeHarnessBackups.manifestSha256, manifestSha256),
      inArray(nativeHarnessBackups.status, ["current", "superseded"])));
    for (const row of rows) {
      const ref = reference(row);
      const wrapped = unwrapNativeHarnessObjectKey(ref, createLocalEncryptedCipher("read"));
      const recorded = wrapped.plaintext?.contentSha256;
      if (typeof recorded !== "string" && !input.readObject) continue;
      const check = AbortSignal.timeout(STORE_CHECK_TIMEOUT_MS);
      const head = await input.storage.headObject(ref.companyId, ref.objectKey,
        { signal: input.signal ? AbortSignal.any([input.signal, check]) : check });
      if (!head.exists || head.contentLength !== undefined && head.contentLength !== ref.byteSize) continue;
      const local = await nativeHarnessTreeContentSha256(input.root, { signal: input.signal,
        excludeRootEntries: ref.providerArtifacts ? [PROVIDER_ARTIFACTS] : [] });
      const stored = typeof recorded === "string" ? recorded : await storedObjectContentSha256(input.storage, ref, wrapped, input.signal);
      if (stored !== local) continue;
      if (ref.providerArtifacts && !await providerArtifactsStored(input.db, ref.companyId, ref.providerArtifacts, input.root, input.signal)) continue;
      return true;
    }
  } catch (err) {
    logger.warn({ err, scope: input.scopeDigest }, "could not check a saved session against its stored version; it is kept");
  }
  return false;
}

// ---- Quarantine -------------------------------------------------------------

/** One quarantine per session scope, also for the private warm slot, whose own directory is removed on a settled close. */
export function nativeHarnessQuarantineRoot(backupRoot: string): string {
  const root = resolve(backupRoot);
  return join(basename(root) === "warm" ? dirname(root) : root, "quarantine");
}

async function isRealDirectory(path: string) {
  const stat = await lstat(path).catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
  return Boolean(stat?.isDirectory());
}

/**
 * Keep a save that is not proven stored. The name is its content digest, so
 * the same save refused many times is kept once: a repeat is dropped only
 * after the kept copy was read again and is identical.
 */
export async function quarantineNativeHarnessBackup(input: { slotRoot: string; quarantineRoot: string; scopeDigest?: string }): Promise<string | null> {
  if (!await isRealDirectory(input.slotRoot)) return null;
  await mkdir(input.quarantineRoot, { recursive: true, mode: 0o700 });
  // Never move evidence through a link into another tree.
  if (!await isRealDirectory(dirname(input.quarantineRoot)) || !await isRealDirectory(input.quarantineRoot)) {
    throw new Error("native_harness_backup_quarantine_unsafe");
  }
  const content = await nativeHarnessTreeContentSha256(input.slotRoot).catch(() => null);
  if (content) for (const name of await readdir(input.quarantineRoot)) {
    if (!name.startsWith(`${content}.`)) continue;
    const kept = join(input.quarantineRoot, name);
    if (await nativeHarnessTreeContentSha256(kept).catch(() => null) !== content) continue;
    await removeNativeHarnessBackup(input.slotRoot);
    return kept;
  }
  const at = Date.now();
  const target = join(input.quarantineRoot, `${content ?? "unreadable"}.${at}.${randomUUID()}`);
  await rename(input.slotRoot, target);
  noteNativeRunnerEvidence(at);
  logger.warn({ scope: input.scopeDigest, entry: basename(target) }, "kept a saved session copy in quarantine: the store is not proven to hold it");
  return target;
}

/** When the entry was quarantined; null when its name does not say. */
export function nativeHarnessQuarantinedAt(name: string): number | null {
  const at = Number(/\.(\d{1,15})\.[0-9a-f-]{36}$/iu.exec(name)?.[1] ?? NaN);
  return Number.isSafeInteger(at) && at > 0 ? at : null;
}

/** Remove a displaced slot that its own stored version proves, quarantine any other. */
export async function disposeDisplacedNativeHarnessBackup(input: Scope & {
  db: object; storage: StorageService | null; slotRoot: string; quarantineRoot: string;
}): Promise<void> {
  if (!await isRealDirectory(input.slotRoot)) return;
  // Without a store the published local slot is the save, and rotation keeps
  // one generation as upstream does: no stored version can exist to compare.
  if (!input.storage || await nativeHarnessSaveIsStored({ db: input.db as Db, storage: input.storage,
    companyId: input.companyId, scopeDigest: input.scopeDigest, root: input.slotRoot })) {
    await removeNativeHarnessBackup(input.slotRoot);
    return;
  }
  await quarantineNativeHarnessBackup(input);
}

/**
 * Empty one private Retry stage. Whatever was unpacked there is kept, whichever
 * later check refused it. An unsafe quarantine leaves the stage where it is.
 */
export async function retireNativeHarnessRetryStage(stage: string, quarantineRoot: string, scopeDigest?: string): Promise<void> {
  for (const name of await readdir(stage)) {
    // An unfinished unpack is scratch of an object whose ciphertext was just verified.
    if (name.startsWith(DURABLE_STAGE_PREFIX) && !await lstat(join(stage, name, "manifest.json")).catch(() => null)) {
      await removeNativeHarnessBackup(join(stage, name));
    } else await quarantineNativeHarnessBackup({ slotRoot: join(stage, name), quarantineRoot, scopeDigest });
  }
  await rmdir(stage);
}

export const nativeHarnessRetryStagePrefix = RETRY_STAGE_PREFIX;

/** A server that died mid-restore leaves its private stages behind; bring them where the sweep looks. */
export async function adoptStrandedNativeHarnessStages(backupRoot: string, before: number, scopeDigest: string): Promise<void> {
  if (!await isRealDirectory(backupRoot)) return;
  const quarantineRoot = nativeHarnessQuarantineRoot(backupRoot);
  for (const name of await readdir(backupRoot)) {
    const target = join(backupRoot, name);
    if (!name.startsWith(RETRY_STAGE_PREFIX) && !name.startsWith(DURABLE_STAGE_PREFIX)) continue;
    const stat = await lstat(target);
    if (!stat.isDirectory() || Math.max(stat.mtimeMs, stat.ctimeMs) >= before) continue;
    if (name.startsWith(RETRY_STAGE_PREFIX)) await retireNativeHarnessRetryStage(target, quarantineRoot, scopeDigest);
    else await quarantineNativeHarnessBackup({ slotRoot: target, quarantineRoot, scopeDigest });
  }
}

// ---- Abandoned uploads --------------------------------------------------------

/**
 * An upload that can never publish. The row, its key and any stored object stay
 * as evidence. Publication requires `pending` under the row lock, so this state
 * is also the fence: a writer that wakes up late is refused.
 */
export const NATIVE_HARNESS_UPLOAD_ABANDONED = "abandoned";

/**
 * The writer gave up on this attempt, the only one that could publish its row.
 * It leaves that fact on the pending row; the next save or Retry of the session
 * then fences the row at once. A failure here leaves the slower proof below.
 */
export async function noteNativeHarnessUploadEnded(db: Db, upload: { companyId: string; id: string }): Promise<void> {
  await db.update(nativeHarnessBackups).set({ updatedAt: new Date(),
    reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({ writerEndedAt: new Date().toISOString() })}::jsonb` })
    .where(and(eq(nativeHarnessBackups.companyId, upload.companyId), eq(nativeHarnessBackups.id, upload.id),
      eq(nativeHarnessBackups.status, "pending"))).catch(err => {
      logger.warn({ err, backupId: upload.id }, "could not record that a saved-session upload ended");
    });
}

/**
 * Fence uploads whose writer is gone: it said so itself, or the upload is older
 * than the outer deadline of a whole backup, on a finished run, with no live
 * controller lease. All times are the database's. While another transaction
 * holds the scope's publication lock nothing is proven, so the pending row
 * still stops the caller.
 */
export async function fenceAbandonedNativeHarnessUploads(tx: Pick<Db, "select" | "update" | "execute">, scope: Scope, uploadMaxMs: number): Promise<void> {
  const uploads = and(eq(nativeHarnessBackups.companyId, scope.companyId), eq(nativeHarnessBackups.scopeDigest, scope.scopeDigest),
    eq(nativeHarnessBackups.status, "pending"),
    or(sql`${nativeHarnessBackups.reference} ? 'writerEndedAt'`, and(
      sql`${nativeHarnessBackups.createdAt} < clock_timestamp() - ${uploadMaxMs} * interval '1 millisecond'`,
      sql`not exists (select 1 from heartbeat_runs r where r.id = ${nativeHarnessBackups.runId}
        and (r.finished_at is null or r.status not in ('succeeded', 'failed', 'cancelled', 'interrupted', 'timed_out')))`,
      sql`not exists (select 1 from native_run_finalizations f where f.run_id = ${nativeHarnessBackups.runId}
        and f.lease_owner is not null and (f.lease_expires_at is null or f.lease_expires_at > clock_timestamp()))`)));
  const [candidate] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(uploads).limit(1);
  if (!candidate) return;
  const [lock] = await tx.execute<{ locked: boolean }>(
    sql`select pg_try_advisory_xact_lock(hashtextextended(${`${scope.companyId}:${scope.scopeDigest}`}, 0)) as locked`);
  if (!lock?.locked) return;
  const rows = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(uploads).for("update", { skipLocked: true });
  if (rows.length) await tx.update(nativeHarnessBackups).set({ status: NATIVE_HARNESS_UPLOAD_ABANDONED, updatedAt: new Date() })
    .where(inArray(nativeHarnessBackups.id, rows.map(row => row.id)));
}
