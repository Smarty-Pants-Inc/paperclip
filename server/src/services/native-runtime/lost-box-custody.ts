import { createHash, randomUUID } from "node:crypto";
import { closeSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, rmSync, writeSync } from "node:fs";
import { join, resolve } from "node:path";

/**
 * The untouched original of a product-stopped box's owner, kept before anything touches the box: byte-for-byte copies of its raw files with a sha256 for each.
 * The relaunch that settles the owner restores and suspends the LIVE files in place, so this copy is the only record of what the box held when it was cut.
 *
 * Created-only: a directory is named by the hashes of its files, written once, never replaced or edited. Nothing here deletes a custody directory (the one remove is of
 * this writer's own half-written temporary directory). It lives in the session root's own entry `lost-box-custody`, classified with the continuity state
 * (native-session-root-entries.ts): a continuity break moves it aside whole into continuity-breaks, and nothing prunes that. It is NOT the harness backup store, which expires.
 */
export const LOST_BOX_CUSTODY_ENTRY = "lost-box-custody";
const FILE_NAME = /^[A-Za-z0-9._-]{1,64}$/;
const MANIFEST = "manifest.json";

export interface LostBoxCustodyFile { name: string; bytes: Uint8Array; source?: string }
export interface LostBoxCustodyManifest {
  schema: "paperclip.lost-box-custody.v1";
  ownerRunId: string;
  createdAt: string;
  files: Array<{ name: string; size: number; sha256: string; source: string | null }>;
}

const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

function realDirectory(path: string): boolean {
  const stats = lstatSync(path, { throwIfNoEntry: false });
  return Boolean(stats?.isDirectory() && !stats.isSymbolicLink());
}

function ensureRealDirectory(path: string): void {
  const stats = lstatSync(path, { throwIfNoEntry: false });
  if (!stats) { mkdirSync(path, { mode: 0o700 }); return; }
  if (!stats.isDirectory() || stats.isSymbolicLink()) throw new Error("lost_box_custody_directory_unsafe");
}

/** The directories already written for this owner (an earlier attempt leaves one; one relaunch per owner). */
export function lostBoxCustodyDirectories(root: string, ownerRunId: string): string[] {
  const base = resolve(root, LOST_BOX_CUSTODY_ENTRY);
  if (!realDirectory(base)) return [];
  return readdirSync(base).filter(name => name.startsWith(`${ownerRunId}-`) && !name.startsWith(".")).sort().map(name => join(base, name));
}

/**
 * Write the custody copy: every file by exact bytes, the manifest last, everything re-read and hash-checked before the directory takes its final name. Returns the
 * directory and its manifest. An identical copy already present is returned as it is (a retry); any other content gets its own directory (its name carries its hashes).
 */
export function writeLostBoxCustody(input: { root: string; ownerRunId: string; files: readonly LostBoxCustodyFile[]; now?: Date }): { directory: string; manifest: LostBoxCustodyManifest } {
  if (!/^[0-9a-f-]{8,64}$/i.test(input.ownerRunId) || input.files.length === 0 || input.files.length > 32) throw new Error("lost_box_custody_input_invalid");
  const names = new Set<string>();
  for (const file of input.files) {
    if (!FILE_NAME.test(file.name) || file.name === MANIFEST || file.name.startsWith(".") || names.has(file.name)) throw new Error("lost_box_custody_input_invalid");
    names.add(file.name);
  }
  const entries = [...input.files].sort((a, b) => a.name.localeCompare(b.name)).map(file => ({
    name: file.name, size: file.bytes.byteLength, sha256: sha256(file.bytes), source: file.source ?? null }));
  const identity = sha256(Buffer.from(JSON.stringify(entries.map(({ name, size, sha256: digest }) => [name, size, digest])))).slice(0, 16);
  const manifest: LostBoxCustodyManifest = { schema: "paperclip.lost-box-custody.v1", ownerRunId: input.ownerRunId,
    createdAt: (input.now ?? new Date()).toISOString(), files: entries };
  ensureRealDirectory(input.root);
  const base = resolve(input.root, LOST_BOX_CUSTODY_ENTRY);
  ensureRealDirectory(base);
  const finalDirectory = join(base, `${input.ownerRunId}-${identity}`);
  if (realDirectory(finalDirectory)) {
    // An identical earlier copy: verified as it stands, never rewritten.
    const existing = verifyLostBoxCustody(finalDirectory);
    if (existing.ok) return { directory: finalDirectory, manifest: existing.manifest };
    throw new Error("lost_box_custody_existing_copy_changed");
  }
  const pending = join(base, `.pending-${randomUUID()}`);
  mkdirSync(pending, { mode: 0o700 });
  try {
    const write = (name: string, bytes: Uint8Array) => {
      const descriptor = openSync(join(pending, name), "wx", 0o600);
      try { writeSync(descriptor, bytes); fsyncSync(descriptor); } finally { closeSync(descriptor); }
    };
    for (const file of input.files) write(file.name, file.bytes);
    write(MANIFEST, Buffer.from(`${JSON.stringify(manifest, null, 2)}\n`));
    const verified = verifyLostBoxCustody(pending);
    if (!verified.ok) throw new Error("lost_box_custody_verification_failed");
    renameSync(pending, finalDirectory);
  } catch (error) {
    try { rmSync(pending, { recursive: true, force: true }); } catch { /* the temporary directory is this writer's own */ }
    throw error;
  }
  return { directory: finalDirectory, manifest };
}

/** Re-read every file of a custody directory and compare it with its manifest: sizes, hashes, and that nothing else is in it. */
export function verifyLostBoxCustody(directory: string): { ok: true; manifest: LostBoxCustodyManifest } | { ok: false; reason: string } {
  try {
    if (!realDirectory(directory)) return { ok: false, reason: "not_a_directory" };
    const manifest = JSON.parse(readFileSync(join(directory, MANIFEST), "utf8")) as LostBoxCustodyManifest;
    if (manifest.schema !== "paperclip.lost-box-custody.v1" || !Array.isArray(manifest.files)) return { ok: false, reason: "manifest_invalid" };
    const present = readdirSync(directory).filter(name => name !== MANIFEST).sort();
    if (JSON.stringify(present) !== JSON.stringify(manifest.files.map(file => file.name).sort())) return { ok: false, reason: "file_set_changed" };
    for (const file of manifest.files) {
      const bytes = readFileSync(join(directory, file.name));
      if (bytes.byteLength !== file.size || sha256(bytes) !== file.sha256) return { ok: false, reason: "file_changed" };
    }
    return { ok: true, manifest };
  } catch {
    return { ok: false, reason: "unreadable" };
  }
}
