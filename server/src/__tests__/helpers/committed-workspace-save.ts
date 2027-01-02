import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import { getStorageService } from "../../storage/index.js";
import type { StorageService } from "../../storage/types.js";
import { beginWorkspaceSnapshot, uploadWorkspaceSnapshot } from "../../services/remote-workspace-snapshot-storage.js";

/** A committed save with a real encrypted object, by default in the server's own store. The workspace row is not needed. */
export async function committedWorkspaceSave(db: Db, input: {
  companyId: string; workspaceId: string; operationId?: string; runId?: string; generation?: number; epoch?: number;
}, storage: StorageService = getStorageService()) {
  const { id: snapshotId } = await beginWorkspaceSnapshot(db, { operationId: randomUUID(), generation: 1, epoch: 1, ...input });
  const scratch = await mkdtemp(path.join(tmpdir(), "committed-save-"));
  try {
    const archivePath = path.join(scratch, "archive");
    await writeFile(archivePath, randomBytes(64));
    await uploadWorkspaceSnapshot({ db, storage, ...input, snapshotId, archivePath, manifestDigest: "a".repeat(64) });
  } finally { await rm(scratch, { recursive: true, force: true }); }
  await db.update(executionWorkspaceSnapshots).set({ status: "committed", deleteAfter: null }).where(eq(executionWorkspaceSnapshots.id, snapshotId));
  return snapshotId;
}
