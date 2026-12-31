// open.mts <folder of copies>: opens each save of which there is a copy, as a server that has just started, and compares every file. It needs nothing newer than the reader.
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { createDb, executionWorkspaceSnapshots as snapshots } from "@paperclipai/db";
const R = process.env.PLAY_REPO!, at = (file: string) => import(`${R}/server/src/${file}`);
const { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } = await at("services/remote-workspace-snapshot-storage.ts"), { restoreRemoteWorkspaceArchive } = await at("services/remote-workspace-snapshot-archive.ts"), { getStorageService } = await at("storage/index.ts");
const db = createDb(process.env.DATABASE_URL!), storage = getStorageService(), copies = process.argv[2]!, out: string[] = [];
const sums = async (root: string) => { const seen: string[] = []; for (const file of (await fs.readdir(root, { recursive: true, withFileTypes: true }))) if (file.isFile() && !file.parentPath.includes(".paperclip-runtime"))
  seen.push(`${path.relative(root, path.join(file.parentPath, file.name))} ${createHash("sha256").update(await fs.readFile(path.join(file.parentPath, file.name))).digest("hex")}`); return seen.sort().join("\n"); };
for (const id of await fs.readdir(copies)) {
  const [row] = await db.select().from(snapshots).where(eq(snapshots.id, id)), scratch = await fs.mkdtemp(path.join(os.tmpdir(), "open-"));
  try {
    const reference = await getWorkspaceSnapshot(db, { companyId: row!.companyId, workspaceId: row!.executionWorkspaceId, snapshotId: id });
    await loadWorkspaceSnapshotArchive({ storage, reference, targetPath: path.join(scratch, "a"), bypassCache: true });
    await restoreRemoteWorkspaceArchive({ archivePath: path.join(scratch, "a"), targetDir: path.join(scratch, "files"), expectedManifestDigest: reference.manifestDigest });
    out.push(`${id.slice(0, 8)} ${row!.format.slice(-2)} ${await sums(path.join(scratch, "files")) === await sums(path.join(copies, id)) ? "opens, every file the same" : "DIFFERS"}`);
  } catch (error) { out.push(`${id.slice(0, 8)} ${row!.format.slice(-2)} refused: ${(error as Error).message}`); } finally { await fs.rm(scratch, { recursive: true, force: true }); }
}
process.stdout.write(`\n@@${out.join("\n@@")}\n`); process.exit(0);
