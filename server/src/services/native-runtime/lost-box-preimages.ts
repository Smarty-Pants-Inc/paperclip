import { closeSync, constants, fstatSync, lstatSync, openSync, readFileSync, readSync } from "node:fs";
import { resolve } from "node:path";
import { LOST_BOX_CUSTODY_ENTRY, lostBoxCustodyDirectories, verifyLostBoxCustody, writeLostBoxCustody, type LostBoxCustodyFile } from "./lost-box-custody.js";

/**
 * What the server held locally (its journal and supervisor checkpoint) BEFORE the warm restore replaces them with the database's copy: part of the original of a stopped box's
 * owner, and gone the moment the first replacement runs. So it is written down FIRST, through the custody writer (hash-named directory, private, synced, re-read and checked), keyed by
 * the continuation's own run id, and kept whatever happens next: a refusal, a restart. A restart (or a second attempt) finds the FIRST copy and never writes a second from files that
 * are already replaced. A read that fails is not suppressed: it is thrown, and the run does not start.
 */
const PREIMAGE_PREFIX = "preimage-";
const ABSENT = "preimage-absent.json";

/**
 * One regular file read within its bound without ever following a link: opened O_NOFOLLOW (a symlink is refused, not read), checked to be a regular file by the descriptor itself, its size
 * bounded BEFORE any byte is read, read exactly, and the descriptor re-checked afterwards (a file that changed while it was read is refused). Null when the path does not exist.
 */
export function readBoundedNoFollow(file: string, maxBytes: number): Buffer | null {
  const before = lstatSync(file, { throwIfNoEntry: false });
  if (!before) return null;
  if (!before.isFile()) throw new Error("lost_box_preimage_not_a_regular_file");
  const descriptor = openSync(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = fstatSync(descriptor);
    if (!stat.isFile() || stat.ino !== before.ino || stat.dev !== before.dev) throw new Error("lost_box_preimage_not_a_regular_file");
    if (stat.size > maxBytes) throw new Error("lost_box_preimage_too_large");
    const bytes = Buffer.alloc(stat.size);
    for (let read = 0; read < bytes.length;) {
      const count = readSync(descriptor, bytes, read, bytes.length - read, read);
      if (count <= 0) throw new Error("lost_box_preimage_changed_while_read");
      read += count;
    }
    const after = fstatSync(descriptor);
    if (after.size !== stat.size || after.mtimeMs !== stat.mtimeMs || after.ctimeMs !== stat.ctimeMs) throw new Error("lost_box_preimage_changed_while_read");
    return bytes;
  } finally { closeSync(descriptor); }
}

export interface LostBoxPreimageSource { name: string; path: string; maxBytes: number; source: string }

/** Persist the preimages once; returns the directory of the first copy. */
export function persistLostBoxPreimages(input: { root: string; runId: string; sources: readonly LostBoxPreimageSource[] }): { directory: string; reused: boolean } {
  const earlier = lostBoxCustodyDirectories(input.root, input.runId).map(directory => ({ directory, verified: verifyLostBoxCustody(directory) }))
    .filter(entry => entry.verified.ok).sort((a, b) => String((a.verified as { manifest: { createdAt: string } }).manifest.createdAt).localeCompare(String((b.verified as { manifest: { createdAt: string } }).manifest.createdAt)));
  if (earlier.length > 0) return { directory: earlier[0]!.directory, reused: true };
  const files: LostBoxCustodyFile[] = [];
  const absent: string[] = [];
  for (const source of input.sources) {
    const bytes = readBoundedNoFollow(source.path, source.maxBytes);
    if (bytes === null) { absent.push(source.name); continue; }
    files.push({ name: source.name, bytes, source: source.source });
  }
  if (absent.length > 0 || files.length === 0) files.push({ name: ABSENT, bytes: Buffer.from(JSON.stringify({ absent })), source: "preimages that did not exist" });
  const written = writeLostBoxCustody({ root: input.root, ownerRunId: input.runId, files });
  return { directory: written.directory, reused: false };
}

/** The persisted preimages (verified against their manifest), or null when none were persisted. */
export function readPersistedLostBoxPreimages(root: string, runId: string): Array<{ name: string; bytes: Uint8Array; source: string }> | null {
  const first = lostBoxCustodyDirectories(root, runId).map(directory => ({ directory, verified: verifyLostBoxCustody(directory) })).filter(entry => entry.verified.ok)
    .sort((a, b) => String((a.verified as { manifest: { createdAt: string } }).manifest.createdAt).localeCompare(String((b.verified as { manifest: { createdAt: string } }).manifest.createdAt)))[0];
  if (!first || !first.verified.ok) return null;
  return first.verified.manifest.files.map(file => ({ name: file.name, bytes: readFileSync(resolve(first.directory, file.name)), source: `${file.source ?? file.name} (before the warm restore)` }));
}

export const LOST_BOX_PREIMAGE_ENTRY = LOST_BOX_CUSTODY_ENTRY;
