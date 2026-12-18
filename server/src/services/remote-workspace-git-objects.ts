import { createHash } from "node:crypto";
import { open, rm } from "node:fs/promises";
import { buffer } from "node:stream/consumers";
import { and, eq, inArray } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import type { StorageService } from "../storage/types.js";
import { isStorageUnavailableError } from "../storage/storage-unavailable.js";
import { readRemoteWorkspaceArchiveManifest, type GitObjectBase, type GitObjectFile, type GitObjectPlan,
  type GitObjectTiming } from "./remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, openWorkspaceSnapshotRanges,
  verifyWorkspaceSnapshotObject, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

// One hop, within the same workspace. The store's authenticated manifest, never a ref in the sandbox,
// tells us which bytes are available. Only immutable Git object paths can be borrowed, never a working file.
const objectPath = /^(?:(.+)\/)?\.git\/objects\/(?:[a-f0-9]{2}\/[a-f0-9]{38}(?:[a-f0-9]{24})?|pack\/pack-[a-f0-9]{40}(?:[a-f0-9]{24})?\.(?:pack|idx|rev|bitmap|promisor))$/;
const invalid = () => new Error("remote_workspace_snapshot_git_base_invalid");
type Snapshot = typeof snapshots.$inferSelect;
type Scope = { companyId: string; workspaceId: string; snapshotId: string };

async function baseIndex(db: Db, storage: StorageService, scope: Scope, signal?: AbortSignal, capture?: { verifiedEtag: unknown }) {
  const ref = await getWorkspaceSnapshot(db, scope);
  if (!ref || ref.gitObjectBaseId) throw invalid();
  const head = await storage.headObject(scope.companyId, ref.objectKey, { signal });
  if (!head.exists || head.contentLength !== ref.byteSize) throw invalid();
  if (capture) {
    // Renew a legacy S3 base once rather than download its history on every save. Where the
    // store has no version witness (local disk), check the ciphertext, not just the header.
    if (head.etag || capture.verifiedEtag) {
      if (head.etag !== capture.verifiedEtag) throw invalid();
    } else await verifyWorkspaceSnapshotObject(storage, ref, signal);
  }
  const ranges = await openWorkspaceSnapshotRanges({ storage, reference: ref, signal });
  try {
    const prefix = await buffer(await ranges.read(0, 10, signal));
    const length = prefix.readUInt32BE(6);
    if (prefix.subarray(0, 6).toString() !== "PCWS1\n" || length > 64 * 1024 * 1024) throw invalid();
    const bytes = await buffer(await ranges.read(10, length, signal));
    if (createHash("sha256").update(bytes).digest("hex") !== ref.manifestDigest) throw invalid();
    const manifest = JSON.parse(bytes.toString());
    if (manifest.schema !== "paperclip.remote-workspace-archive.v1" || manifest.gitObjectBase || !Array.isArray(manifest.entries)) throw invalid();
    const files = new Map<string, { file: GitObjectFile; offset: number }>();
    let offset = 10 + length;
    for (const file of manifest.entries) {
      if (file.type !== "file") continue;
      if (!Number.isSafeInteger(file.size) || file.size < 0) throw invalid();
      if (typeof file.path === "string" && objectPath.test(file.path)) {
        if (files.has(file.path) || !/^[a-f0-9]{64}$/.test(file.sha256) || !Number.isSafeInteger(file.mode)) throw invalid();
        const { path, type, sha256, size, mode } = file;
        files.set(path, { file: { path, type, sha256, size, mode }, offset });
      }
      offset += file.size;
    }
    if (offset !== ranges.plaintextBytes) throw invalid();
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
    const read = async (id: string) => (await db.select({ id: snapshots.id, createdAt: snapshots.createdAt,
      metadata: snapshots.metadata }).from(snapshots).where(and(eq(snapshots.companyId, companyId),
      eq(snapshots.executionWorkspaceId, workspaceId), eq(snapshots.id, id), inArray(snapshots.status, ["committed", "superseded"]))))[0];
    const parent = await read(snapshot.parentSnapshotId);
    const prior = parent?.metadata?.gitObjectBaseId;
    const base = typeof prior === "string" ? await read(prior) : parent;
    if (!base || base.metadata?.gitObjectBaseId) return { reason: "unavailable" };
    if (Date.now() - base.createdAt.getTime() >= 7 * 86_400_000) return { reason: "age" };
    const { ref, files, plaintextBytes } = await baseIndex(db, storage, { companyId, workspaceId, snapshotId: base.id },
      AbortSignal.timeout(60_000), { verifiedEtag: base.metadata?.verifiedEtag });
    const roots = new Set(repositories.map(repo => repo.relativePath));
    const plan = { snapshotId: base.id, manifestDigest: ref.manifestDigest, repositories,
      parentBytes: base.id === snapshot.parentSnapshotId ? plaintextBytes : undefined,
      files: [...files.values()].map(row => row.file).filter(file => roots.has(objectPath.exec(file.path)![1] ?? "")) };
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

/** A raw delta is never a workspace. Append only the missing objects to a private, uncached copy, in manifest
 * order. Each range is authenticated against both manifests here and checked again during staged extraction. */
export async function loadRestorableWorkspaceArchive(input: Parameters<typeof loadWorkspaceSnapshotArchive>[0] & { db: Db }) {
  const ref: WorkspaceSnapshotRef = input.reference;
  if (!ref.gitObjectBaseId) return loadWorkspaceSnapshotArchive(input);
  await loadWorkspaceSnapshotArchive({ ...input, bypassCache: true });
  try {
    const { gitObjectBase } = await readRemoteWorkspaceArchiveManifest(input.targetPath, ref.manifestDigest);
    if (!gitObjectBase || gitObjectBase.snapshotId !== ref.gitObjectBaseId) throw invalid();
    const base = await baseIndex(input.db, input.storage, { companyId: ref.companyId, workspaceId: ref.workspaceId,
      snapshotId: ref.gitObjectBaseId }, input.signal);
    const referenced = verifyReferences(gitObjectBase, { snapshotId: base.ref.id, manifestDigest: base.ref.manifestDigest,
      files: [...base.files.values()].map(row => row.file) });
    if (referenced !== ref.gitObjectBytes) throw invalid();
    const ranges = await openWorkspaceSnapshotRanges({ storage: input.storage, reference: base.ref, signal: input.signal });
    try {
      const output = await open(input.targetPath, "a");
      try {
        // Coalesce adjacent loose objects into bounded reads. Large packs always stream.
        const files = gitObjectBase.files;
        for (let index = 0; index < files.length;) {
          const file = files[index]!, offset = base.files.get(file.path)!.offset;
          let end = index + 1, length = file.size;
          while (end < files.length && length + files[end]!.size <= 4 * 1024 * 1024
            && base.files.get(files[end]!.path)!.offset === offset + length) length += files[end++]!.size;
          const stream = await ranges.read(offset, length, input.signal);
          if (end === index + 1) {
            const hash = createHash("sha256");
            for await (const chunk of stream) {
              input.signal?.throwIfAborted(); hash.update(chunk); await output.writeFile(chunk);
            }
            if (hash.digest("hex") !== file.sha256) throw invalid();
          } else {
            const bytes = await buffer(stream);
            let position = 0;
            for (const entry of files.slice(index, end)) {
              const body = bytes.subarray(position, position + entry.size);
              if (createHash("sha256").update(body).digest("hex") !== entry.sha256) throw invalid();
              position += entry.size;
            }
            await output.writeFile(bytes);
          }
          index = end;
        }
      } finally { await output.close(); }
    } finally { ranges.close(); }
  } catch (error) {
    await rm(input.targetPath, { force: true });
    input.signal?.throwIfAborted();
    if (isStorageUnavailableError(error) || (error as NodeJS.ErrnoException)?.code === "ENOSPC") throw error;
    throw new Error("remote_workspace_snapshot_git_base_invalid", { cause: error });
  }
}
