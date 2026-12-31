import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { createInflateRaw } from "node:zlib";
import { and, eq } from "drizzle-orm";
import { executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import type { StorageService } from "../storage/types.js";
import { getStorageService } from "../storage/index.js";
import { COMPRESSED_ARCHIVE_ROW_BYTES, COMPRESSED_ARCHIVE_TOTAL_BYTES, COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, expandedWorkspaceArchiveBytes,
  WORKSPACE_ARCHIVE_FORMAT, WORKSPACE_ARCHIVE_HEAD_BYTES, workspaceArchiveFormat } from "./remote-workspace-archive-io.js";
import { getWorkspaceSnapshot, openWorkspaceSnapshotRanges, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

const MAX_MANIFEST_BYTES = 64 * 1024 * 1024;
const MAX_INDEX_ENTRIES = 500_000;
const INDEX_ENTRY_BYTES = 256;
const DEFAULT_INDEX_CACHE_BYTES = 256 * 1024 * 1024;
const MAX_CONCURRENT_INDEX_BUILDS = 2;
let activeIndexBuilds = 0;
const indexBuildWaiters: Array<() => void> = [];

function untilAborted<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return work;
  if (signal.aborted) return Promise.reject(signal.reason);
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    work.then(value => { signal.removeEventListener("abort", abort); resolve(value); },
      error => { signal.removeEventListener("abort", abort); reject(error); });
  });
}

async function withIndexBuildSlot<T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  signal?.throwIfAborted();
  if (activeIndexBuilds >= MAX_CONCURRENT_INDEX_BUILDS) {
    await new Promise<void>((resolve, reject) => {
      const granted = () => { signal?.removeEventListener("abort", abort); resolve(); };
      const abort = () => {
        const waiting = indexBuildWaiters.indexOf(granted);
        if (waiting >= 0) indexBuildWaiters.splice(waiting, 1);
        reject(signal!.reason);
      };
      signal?.addEventListener("abort", abort, { once: true });
      indexBuildWaiters.push(granted);
    });
  } else activeIndexBuilds++;
  try { return await work(); }
  finally {
    const next = indexBuildWaiters.shift();
    if (next) next(); else activeIndexBuilds--;
  }
}

export type SavedArchiveEntry = {
  path: string; name: string; type: "directory" | "file" | "symlink"; size: number; sha256: string | null; offset: number;
  /** The length of a compressed file in the archive. Absent when the file is stored as it is. */
  deflatedSize?: number;
};

export interface SavedWorkspaceArchive {
  snapshotId: string;
  savedAt: string;
  byteSize: number;
  entry(relativePath: string): SavedArchiveEntry | undefined;
  children(relativePath: string): readonly SavedArchiveEntry[];
  cachedIndexBytes(): number;
  /** The file's own bytes, expanded. The caller checks them against `sha256` before it shows them. */
  read(entry: SavedArchiveEntry, start: number, length: number, signal?: AbortSignal): Promise<Readable>;
  close(): void;
}

export type OpenSavedWorkspaceArchive = (input: {
  companyId: string; workspaceId: string; snapshotId: string; signal?: AbortSignal;
}) => Promise<SavedWorkspaceArchive>;

type ArchiveIndex = { entries: Map<string, SavedArchiveEntry>; children: Map<string, SavedArchiveEntry[]>; charge: number };

function invalid(reason: string): never { throw new Error(`remote_workspace_archive_${reason}`); }

const unsafePath = (relative: unknown) => typeof relative !== "string" || !relative || relative.length > 4096
  || relative.startsWith("/") || /[\\\u0000-\u001f\u007f]/u.test(relative)
  || relative.split("/").some(part => !part || part === "." || part === "..");

async function buildIndex(manifestBytes: Buffer, archiveBytes: number, maxEntries: number,
  readTable: ((files: number) => Promise<Buffer>) | null): Promise<ArchiveIndex> {
  let manifest: { schema?: unknown; entries?: unknown };
  try { manifest = JSON.parse(manifestBytes.toString("utf8")); } catch { invalid("manifest_mismatch"); }
  if (manifest.schema !== WORKSPACE_ARCHIVE_FORMAT || !Array.isArray(manifest.entries)) invalid("manifest_mismatch");
  if (manifest.entries.length > maxEntries) invalid("entry_limit");
  const entries = new Map<string, SavedArchiveEntry>(), children = new Map<string, SavedArchiveEntry[]>([["", []]]);
  const table = await readTable?.((manifest.entries as Array<{ type?: unknown } | null>).filter(entry => entry?.type === "file").length);
  let offset = WORKSPACE_ARCHIVE_HEAD_BYTES + manifestBytes.length + (table?.length ?? 0), row = COMPRESSED_ARCHIVE_TOTAL_BYTES;
  let expanded = 0n;
  for (const raw of manifest.entries as Array<Record<string, unknown>>) {
    const relative = raw?.path;
    if (unsafePath(relative) || entries.has(relative as string)) invalid("invalid_entry");
    const entryPath = relative as string, parent = entryPath.includes("/") ? entryPath.slice(0, entryPath.lastIndexOf("/")) : "";
    if (parent && entries.get(parent)?.type !== "directory") invalid("invalid_parent");
    let entry: SavedArchiveEntry;
    if (raw.type === "file") {
      if (!Number.isSafeInteger(raw.size) || (raw.size as number) < 0 || typeof raw.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(raw.sha256)) {
        invalid("invalid_file");
      }
      entry = { path: entryPath, name: entryPath.slice(parent ? parent.length + 1 : 0), type: "file", size: raw.size as number,
        sha256: raw.sha256 as string, offset };
      if (table) {
        const stored = table.readUIntBE(row + 1, COMPRESSED_ARCHIVE_ROW_BYTES - 1);
        if (table[row] === 1 && stored && entry.size) entry.deflatedSize = stored;
        else if (table[row] !== 0 || stored !== entry.size) invalid("invalid_file");
        row += COMPRESSED_ARCHIVE_ROW_BYTES;
        expanded += BigInt(entry.size);
      }
      offset += entry.deflatedSize ?? entry.size;
    } else if (raw.type === "directory" || raw.type === "symlink") {
      entry = { path: entryPath, name: entryPath.slice(parent ? parent.length + 1 : 0), type: raw.type, size: 0, sha256: null, offset: 0 };
      if (raw.type === "directory") children.set(entryPath, []);
    } else invalid("invalid_type");
    entries.set(entryPath, entry);
    children.get(parent)!.push(entry);
  }
  if (!Number.isSafeInteger(offset) || offset !== archiveBytes || table && table.readBigUInt64BE(0) !== expanded) invalid("size_mismatch");
  for (const list of children.values()) list.sort((a, b) => a.name.localeCompare(b.name));
  return { entries, children, charge: manifestBytes.length + entries.size * INDEX_ENTRY_BYTES };
}

async function readAll(stream: Readable, limit: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let size = 0;
  try {
    for await (const chunk of stream) {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      size += bytes.length;
      if (size > limit) invalid("truncated");
      chunks.push(bytes);
    }
  } finally { stream.destroy(); }
  return Buffer.concat(chunks);
}

/** Expands one compressed file, never past its listed size, and yields the asked part of it. */
async function* expandFile(stored: Readable, entry: SavedArchiveEntry, start: number, length: number) {
  const inflate = createInflateRaw(), settled = pipeline(stored, inflate).catch(() => undefined);
  let position = 0;
  try {
    for await (const chunk of inflate as AsyncIterable<Buffer>) {
      if (position + chunk.length > entry.size) invalid("file_size_exceeded");
      const part = chunk.subarray(Math.max(0, start - position), Math.max(0, start + length - position));
      position += chunk.length;
      if (part.length) yield part;
      if (position >= start + length && start + length < entry.size) return;
    }
    if (position !== entry.size || inflate.bytesWritten !== entry.deflatedSize) invalid("file_hash_mismatch");
  } catch (error) {
    if (/^Z_/.test(String((error as { code?: unknown } | null)?.code))) invalid("file_hash_mismatch");
    throw error;
  } finally { inflate.destroy(); await settled; }
}

/**
 * The size that the limits of an extracted save count: exactly the stored size that the same folder has in the
 * first format, encryption included. So both formats get the same answer at every limit.
 */
export async function savedWorkspaceExpandedBytes(storage: StorageService, saved: WorkspaceSnapshotRef, signal?: AbortSignal): Promise<number> {
  if (saved.format !== COMPRESSED_WORKSPACE_ARCHIVE_FORMAT) return saved.byteSize;
  const ranges = await openWorkspaceSnapshotRanges({ storage, reference: saved, signal });
  try {
    const expanded = saved.byteSize - ranges.plaintextBytes + await expandedWorkspaceArchiveBytes(ranges.plaintextBytes,
      async (start, length) => readAll(await ranges.read(start, length, signal), length));
    // The sandbox wrote the total. The rows and a file that grows add far less than an eighth, so a larger object
    // does not hold what it says: refuse it before it is downloaded into scratch reserved for the smaller size.
    if (saved.byteSize > expanded + expanded / 8) invalid("size_mismatch");
    return expanded;
  } finally { ranges.close(); }
}

export function createSavedWorkspaceArchiveOpener(db: Db, storage: StorageService = getStorageService(), options: {
  indexCacheBytes?: number; idleTimeoutMs?: number; maxIndexEntries?: number;
} = {}): OpenSavedWorkspaceArchive {
  const maxEntries = Math.min(options.maxIndexEntries ?? MAX_INDEX_ENTRIES, MAX_INDEX_ENTRIES);
  const cacheBudget = options.indexCacheBytes ?? DEFAULT_INDEX_CACHE_BYTES;
  const cache = new Map<string, ArchiveIndex>(), building = new Map<string, Promise<ArchiveIndex>>();
  let cachedBytes = 0;
  const remember = (key: string, index: ArchiveIndex) => {
    const existing = cache.get(key);
    if (existing) { cache.delete(key); cachedBytes -= existing.charge; }
    if (index.charge > cacheBudget) return;
    cache.set(key, index); cachedBytes += index.charge;
    for (const [oldest, value] of cache) {
      if (cachedBytes <= cacheBudget) break;
      cache.delete(oldest); cachedBytes -= value.charge;
    }
  };
  return async input => {
    input.signal?.throwIfAborted();
    const [row] = await db.select({ updatedAt: executionWorkspaceSnapshots.updatedAt }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspaceId),
      eq(executionWorkspaceSnapshots.id, input.snapshotId), eq(executionWorkspaceSnapshots.status, "committed")));
    const saved = row ? await getWorkspaceSnapshot(db, input) : null;
    if (!row || !saved) throw new Error("remote_workspace_snapshot_unavailable");
    const ranges = await openWorkspaceSnapshotRanges({ storage, reference: saved, signal: input.signal,
      ...(options.idleTimeoutMs ? { idleTimeoutMs: options.idleTimeoutMs } : {}) });
    try {
      const key = `${saved.companyId}/${saved.workspaceId}/${saved.id}/${saved.manifestDigest}`;
      let index: ArchiveIndex | undefined;
      for (;;) {
        index = cache.get(key);
        if (index) { cache.delete(key); cache.set(key, index); break; }
        const shared = building.get(key);
        if (shared) {
          index = await untilAborted(shared.catch(() => undefined), input.signal);
          if (index) break;
          continue;
        }
        const build = withIndexBuildSlot(async () => {
          const prefixLength = WORKSPACE_ARCHIVE_HEAD_BYTES;
          if (ranges.plaintextBytes < prefixLength) invalid("truncated");
          const prefix = await readAll(await ranges.read(0, prefixLength, input.signal), prefixLength);
          const format = workspaceArchiveFormat(prefix);
          if (!format) invalid("invalid_header");
          const manifestSize = prefix.readUInt32BE(prefixLength - 4);
          if (manifestSize > MAX_MANIFEST_BYTES || prefixLength + manifestSize > ranges.plaintextBytes) invalid("manifest_too_large");
          const manifest = await readAll(await ranges.read(prefixLength, manifestSize, input.signal), manifestSize);
          if (manifest.length !== manifestSize || createHash("sha256").update(manifest).digest("hex") !== saved.manifestDigest) {
            invalid("manifest_mismatch");
          }
          return buildIndex(manifest, ranges.plaintextBytes, maxEntries, format === COMPRESSED_WORKSPACE_ARCHIVE_FORMAT ? async files => {
            const start = prefixLength + manifestSize, length = COMPRESSED_ARCHIVE_TOTAL_BYTES + COMPRESSED_ARCHIVE_ROW_BYTES * files;
            if (start + length > ranges.plaintextBytes) invalid("size_mismatch");
            return readAll(await ranges.read(start, length, input.signal), length);
          } : null);
        }, input.signal);
        building.set(key, build);
        try { index = await build; remember(key, index); }
        finally { if (building.get(key) === build) building.delete(key); }
        break;
      }
      const built = index;
      return {
        snapshotId: saved.id,
        savedAt: row.updatedAt.toISOString(),
        byteSize: saved.byteSize,
        entry: relativePath => built.entries.get(relativePath),
        children: relativePath => built.children.get(relativePath) ?? [],
        cachedIndexBytes: () => cachedBytes,
        read: async (entry, start, length, signal) => {
          if (entry.type !== "file" || start < 0 || length < 0 || start + length > entry.size) invalid("range_invalid");
          if (entry.deflatedSize === undefined) return ranges.read(entry.offset + start, length, signal);
          return Readable.from(expandFile(await ranges.read(entry.offset, entry.deflatedSize, signal), entry, start, length), { objectMode: false });
        },
        close: () => ranges.close(),
      };
    } catch (error) { ranges.close(); throw error; }
  };
}
