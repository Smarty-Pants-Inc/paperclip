import { createHash } from "node:crypto";
import { mkdtemp, open, rm, stat } from "node:fs/promises";
import path from "node:path";
import { buffer } from "node:stream/consumers";
import { and, eq, inArray } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import type { StorageService } from "../storage/types.js";
import { isStorageUnavailableError } from "../storage/storage-unavailable.js";
import { readRemoteWorkspaceArchiveManifest, type GitObjectBase, type GitObjectFile, type GitObjectPlan,
  type GitObjectTiming } from "./remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, MAX_GIT_OBJECT_BASE_BYTES, openWorkspaceSnapshotRanges,
  verifyWorkspaceSnapshotObject, withinGitBaseBudget, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

// One hop, within the same workspace. The store's authenticated manifest, never a ref in the sandbox,
// tells us which bytes are available. Only immutable Git object paths can be borrowed, never a working file.
const objectPath = /^(?:(.+)\/)?\.git\/objects\/(?:[a-f0-9]{2}\/[a-f0-9]{38}(?:[a-f0-9]{24})?|pack\/pack-[a-f0-9]{40}(?:[a-f0-9]{24})?\.(?:pack|idx|rev|bitmap|promisor))$/;
const invalid = () => new Error("remote_workspace_snapshot_git_base_invalid");
type Snapshot = typeof snapshots.$inferSelect;
type Scope = { companyId: string; workspaceId: string; snapshotId: string };

type Manifest = Awaited<ReturnType<typeof readRemoteWorkspaceArchiveManifest>>;

function indexFiles(entries: Manifest["entries"], offset: number, total: number) {
  const files = new Map<string, GitObjectFile>();
  for (const file of entries) {
    if (file.type === "directory" || file.type === "symlink") continue;
    if (file.type !== "file" || !Number.isSafeInteger(file.size) || file.size < 0 || !/^[a-f0-9]{64}$/.test(file.sha256)) throw invalid();
    if (typeof file.path === "string" && objectPath.test(file.path)) {
      if (files.has(file.path) || !Number.isSafeInteger(file.mode)) throw invalid();
      const { path, type, sha256, size, mode } = file;
      files.set(path, { path, type, sha256, size, mode });
    }
    offset += file.size;
  }
  if (offset !== total) throw invalid();
  return [...files.values()];
}

async function baseIndex(db: Db, storage: StorageService, scope: Scope, signal: AbortSignal, verifiedEtag: unknown) {
  const ref = await getWorkspaceSnapshot(db, scope);
  if (!ref || ref.gitObjectBaseId) throw invalid();
  const head = await storage.headObject(scope.companyId, ref.objectKey, { signal });
  if (!head.exists || head.contentLength !== ref.byteSize) throw invalid();
  // Renew a legacy S3 base once rather than download its history on every save. Where the
  // store has no version witness (local disk), check the ciphertext, not just the header.
  if (head.etag || verifiedEtag) {
    if (head.etag !== verifiedEtag) throw invalid();
  } else await verifyWorkspaceSnapshotObject(storage, ref, signal);
  const ranges = await openWorkspaceSnapshotRanges({ storage, reference: ref, signal });
  try {
    const prefix = await buffer(await ranges.read(0, 10, signal));
    const length = prefix.readUInt32BE(6);
    if (prefix.subarray(0, 6).toString() !== "PCWS1\n" || length > 64 * 1024 * 1024) throw invalid();
    const bytes = await buffer(await ranges.read(10, length, signal));
    if (createHash("sha256").update(bytes).digest("hex") !== ref.manifestDigest) throw invalid();
    const manifest = JSON.parse(bytes.toString());
    if (manifest.schema !== "paperclip.remote-workspace-archive.v1" || manifest.gitObjectBase || !Array.isArray(manifest.entries)) throw invalid();
    const files = indexFiles(manifest.entries, 10 + length, ranges.plaintextBytes);
    return { ref, files, plaintextBytes: ranges.plaintextBytes };
  } finally { ranges.close(); }
}

export async function planWorkspaceGitObjects(db: Db, storage: StorageService, snapshot: Snapshot,
  repositories: GitObjectPlan["repositories"]): Promise<{ plan?: GitObjectPlan; reason?: GitObjectTiming["reason"] }> {
  // Upgrade every reader and retention worker first. Switching this off affects new writes only;
  // already-published deltas keep their pins and remain readable without any origin access.
  if (process.env.PAPERCLIP_REMOTE_WORKSPACE_GIT_OBJECT_DELTAS !== "on") return { reason: "disabled" };
  if (!repositories.length || !snapshot.parentSnapshotId) return { reason: "initial" };
  try {
    const companyId = snapshot.companyId, workspaceId = snapshot.executionWorkspaceId;
    const read = async (id: string) => (await db.select({ id: snapshots.id, createdAt: snapshots.createdAt, byteSize: snapshots.byteSize,
      metadata: snapshots.metadata }).from(snapshots).where(and(eq(snapshots.companyId, companyId),
      eq(snapshots.executionWorkspaceId, workspaceId), eq(snapshots.id, id), inArray(snapshots.status, ["committed", "superseded"]))))[0];
    const parent = await read(snapshot.parentSnapshotId);
    const prior = parent?.metadata?.gitObjectBaseId;
    const base = typeof prior === "string" ? await read(prior) : parent;
    if (!base || base.metadata?.gitObjectBaseId) return { reason: "unavailable" };
    if ((base.byteSize ?? 0) > MAX_GIT_OBJECT_BASE_BYTES || !await withinGitBaseBudget(db, companyId, workspaceId, base.id)) {
      return { reason: "budget" };
    }
    if (Date.now() - base.createdAt.getTime() >= 7 * 86_400_000) return { reason: "age" };
    const { ref, files, plaintextBytes } = await baseIndex(db, storage, { companyId, workspaceId, snapshotId: base.id },
      AbortSignal.timeout(60_000), base.metadata?.verifiedEtag);
    const roots = new Set(repositories.map(repo => repo.relativePath));
    const plan = { snapshotId: base.id, manifestDigest: ref.manifestDigest, repositories,
      parentBytes: base.id === snapshot.parentSnapshotId ? plaintextBytes : undefined,
      files: files.filter(file => roots.has(objectPath.exec(file.path)![1] ?? "")) };
    if (!plan.files.length) return { reason: "unsupported" };
    return { plan };
  } catch { return { reason: "unavailable" }; }
}

function verifyReferences(base: GitObjectBase, source: GitObjectBase) {
  if (base.snapshotId !== source.snapshotId || base.manifestDigest !== source.manifestDigest
    || !Array.isArray(base.files) || !base.files.length) throw invalid();
  const allowed = new Map(source.files.map(file => [file.path, file]));
  let bytes = 0;
  for (const file of base.files) {
    const original = allowed.get(file.path);
    if (!original || file.type !== "file" || original.size !== file.size || original.sha256 !== file.sha256) throw invalid();
    allowed.delete(file.path);
    bytes += file.size;
  }
  return bytes;
}

/** Verify the actual capture, including a concurrent attempt that won publication in the box, before journaling the pin. */
export async function captureGitObjectDependency(archivePath: string, manifestDigest: string, plan?: GitObjectPlan) {
  const { gitObjectBase } = await readRemoteWorkspaceArchiveManifest(archivePath, manifestDigest);
  if (!gitObjectBase) return undefined;
  if (!plan) throw invalid();
  return { id: plan.snapshotId, digest: plan.manifestDigest, bytes: verifyReferences(gitObjectBase, plan) };
}

// Batch local reads across file boundaries. The delta manifest determines the output order,
// independently of the base's order. No file is extracted until every digest has matched.
async function appendVerifiedObjects(archive: string, target: string, borrowed: GitObjectFile[], manifest: Manifest, signal?: AbortSignal) {
  const source = await open(archive, "r");
  let output;
  try {
    output = await open(target, "r+");
    const destinations = new Map<string, number>();
    let next = (await output.stat()).size;
    for (const file of borrowed) {
      destinations.set(file.path, next);
      next += file.size;
    }
    const chunk = Buffer.allocUnsafe(1024 * 1024);
    let offset = manifest.bodyOffset, start = 0, end = 0;
    for (const file of manifest.entries) {
      if (file.type !== "file") continue;
      const hash = createHash("sha256"), destination = destinations.get(file.path);
      for (let pos = 0; pos < file.size;) {
        signal?.throwIfAborted();
        if (start === end) {
          end = (await source.read(chunk, 0, chunk.length, offset)).bytesRead;
          if (!end) throw invalid();
          start = 0;
          offset += end;
        }
        const length = Math.min(end - start, file.size - pos);
        hash.update(chunk.subarray(start, start + length));
        if (destination !== undefined) {
          let written = 0;
          while (written < length) {
            const { bytesWritten } = await output.write(chunk, start + written, length - written, destination + pos + written);
            if (!bytesWritten) throw invalid();
            written += bytesWritten;
          }
        }
        start += length;
        pos += length;
      }
      if (hash.digest("hex") !== file.sha256) throw invalid();
    }
  } finally { await Promise.all([source.close(), output?.close()]); }
}

/** One GET per archive. Authenticate the whole base, even bytes not borrowed by this delta, then
 * verify each object against both manifests before handing the private copy to staged extraction. */
export async function loadRestorableWorkspaceArchive(input: Parameters<typeof loadWorkspaceSnapshotArchive>[0] & { db: Db }) {
  const ref: WorkspaceSnapshotRef = input.reference;
  if (!ref.gitObjectBaseId) return loadWorkspaceSnapshotArchive(input);
  await loadWorkspaceSnapshotArchive({ ...input, bypassCache: true });
  try {
    const { gitObjectBase } = await readRemoteWorkspaceArchiveManifest(input.targetPath, ref.manifestDigest);
    if (!gitObjectBase || gitObjectBase.snapshotId !== ref.gitObjectBaseId) throw invalid();
    const base = await getWorkspaceSnapshot(input.db, { companyId: ref.companyId, workspaceId: ref.workspaceId,
      snapshotId: ref.gitObjectBaseId });
    if (!base || base.gitObjectBaseId || base.manifestDigest !== gitObjectBase.manifestDigest) throw invalid();
    const scratch = await mkdtemp(path.join(path.dirname(input.targetPath), "git-base-"));
    try {
      const archive = path.join(scratch, "base.pcws");
      await loadWorkspaceSnapshotArchive({ ...input, reference: base, targetPath: archive, bypassCache: true });
      if (input.timing) input.timing.bytes = ref.byteSize + base.byteSize;
      const manifest = await readRemoteWorkspaceArchiveManifest(archive, base.manifestDigest);
      if (manifest.gitObjectBase) throw invalid();
      const files = indexFiles(manifest.entries, manifest.bodyOffset, (await stat(archive)).size);
      const referenced = verifyReferences(gitObjectBase, { snapshotId: base.id, manifestDigest: base.manifestDigest, files });
      if (referenced !== ref.gitObjectBytes) throw invalid();
      await appendVerifiedObjects(archive, input.targetPath, gitObjectBase.files, manifest, input.signal);
    } finally { await rm(scratch, { recursive: true, force: true }); }
  } catch (error) {
    await rm(input.targetPath, { force: true });
    input.signal?.throwIfAborted();
    if (isStorageUnavailableError(error) || (error as NodeJS.ErrnoException)?.code === "ENOSPC") throw error;
    throw new Error("remote_workspace_snapshot_git_base_invalid", { cause: error });
  }
}
