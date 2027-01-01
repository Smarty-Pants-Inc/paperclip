import { access, mkdir, readdir, rm } from "node:fs/promises";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { closeRegisteredClients, createDb, executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { restoreRemoteWorkspaceArchive } from "../src/services/remote-workspace-snapshot-archive.js";
import { loadWorkspaceSnapshotArchive, recoverWorkspaceSnapshotUpload } from "../src/services/remote-workspace-snapshot-storage.js";
import { assertRemoteWorkspacePersistence } from "../src/services/remote-workspaces.js";
import { getStorageService } from "../src/storage/index.js";

// Writes the files of an unfinished workspace upload that needs a base into an empty folder. It only reads the database
// and the store, and opens no other save. doc/workspace-storage.md says who may run it and what to do with the files.
const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
const args = process.argv.slice(2), given = new Map<string, string>();
const fail = (reason: string): never => { throw new Error(`remote_workspace_recovery_${reason}`); };

async function recover(companyId: string, snapshotId: string, folder: string) {
  const storage = getStorageService(), { databaseUrl } = assertRemoteWorkspacePersistence(storage), db = createDb(databaseUrl);
  try {
    const { row, reference } = await db.transaction(async tx => {
      const [row] = await tx.select().from(snapshots).where(and(eq(snapshots.companyId, companyId), eq(snapshots.id, snapshotId)));
      if (!row) return fail("save_not_found");
      if (row.status === "delete_requested" || row.status === "deleted") return fail("save_deleted");
      if (row.status !== "pending" && row.status !== "uploaded" || !row.baseSnapshotId) return fail("save_not_an_unfinished_upload");
      return { row, reference: await recoverWorkspaceSnapshotUpload({ db: tx as unknown as Db, storage, companyId, snapshotId, workspaceId: row.executionWorkspaceId })
        ?? fail("upload_not_complete") };
    }, { accessMode: "read only" });
    // Everything it writes, the decrypted archive too, is inside the given folder. Only the files stay there.
    const archivePath = path.join(folder, "archive.pcws"), files = path.join(folder, "files");
    try {
      await loadWorkspaceSnapshotArchive({ storage, reference, targetPath: archivePath, temporaryParent: folder, bypassCache: true });
      const { entries } = await restoreRemoteWorkspaceArchive({ archivePath, targetDir: files, expectedManifestDigest: reference.manifestDigest });
      return { snapshotId, workspaceId: row.executionWorkspaceId, baseSnapshotId: row.baseSnapshotId, begunAt: row.createdAt.toISOString(), entries, files };
    } finally { await rm(archivePath, { force: true }); }
  } finally { await closeRegisteredClients(databaseUrl, { scope: "database" }); }
}

try {
  for (let index = 0; index < args.length; index += 2) {
    if (!["--company-id", "--snapshot-id", "--folder"].includes(args[index]!) || !args[index + 1]) fail("arguments_invalid");
    given.set(args[index]!, args[index + 1]!);
  }
  const companyId = given.get("--company-id") ?? "", snapshotId = given.get("--snapshot-id") ?? "", folder = path.resolve(given.get("--folder") ?? fail("arguments_invalid"));
  if (!UUID.test(companyId) || !UUID.test(snapshotId)) fail("arguments_invalid");
  if (await access(folder).then(() => true, () => false)) { if ((await readdir(folder)).length) fail("folder_not_empty"); }
  else await mkdir(folder, { mode: 0o700 });
  process.stdout.write(`${JSON.stringify(await recover(companyId, snapshotId, folder), null, 2)}\n`);
} catch (error) {
  // Only our own names. A provider's or a database's text can hold a path or an address.
  const { message, code } = (error ?? {}) as { message?: unknown; code?: unknown };
  process.stderr.write(`${typeof message === "string" && /^remote_workspace_[a-z_]+$/.test(message) ? message
    : `remote_workspace_recovery_failed${typeof code === "string" && /^[A-Za-z0-9_]{1,64}$/.test(code) ? ` (${code})` : ""}`}\n`);
  process.exitCode = 1;
}
