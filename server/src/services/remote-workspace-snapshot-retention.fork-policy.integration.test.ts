// test-budget:allow-standalone-db: the real retention scan visits every company and needs an isolated ledger and object store.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { companies, createDb, executionWorkspaceSnapshots as snapshots, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { canRegisterSnapshotRetention, remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";

const mode = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION";
const exclusions = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES";

it("previews without claiming, then retires only the allowed company's encrypted snapshot", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("snapshot-retention-policy-", { localOnly: true });
  const db = createDb(postgres.connectionString);
  const root = await mkdtemp(path.join(tmpdir(), "snapshot-retention-"));
  try {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const storage = createStorageService(createLocalDiskStorageProvider(path.join(root, "objects")));
    const archivePath = path.join(root, "source");
    const bytes = randomBytes(128);
    await writeFile(archivePath, bytes);
    const manifestDigest = createHash("sha256").update(bytes).digest("hex");
    const now = new Date();
    const due = new Date(now.getTime() - 60_000);
    const save = async (companyId: string, status: "superseded" | "delete_requested" | "uploaded") => {
      const workspaceId = randomUUID();
      const { id: snapshotId } = await beginWorkspaceSnapshot(db, {
        companyId, workspaceId, operationId: randomUUID(), generation: 1, epoch: 1,
      });
      const scope = { companyId, workspaceId, snapshotId };
      const { objectKey } = await uploadWorkspaceSnapshot({ db, storage, ...scope, archivePath, manifestDigest });
      await db.update(snapshots).set({ status, deleteAfter: due }).where(eq(snapshots.id, snapshotId));
      return { ...scope, objectKey };
    };
    const keep = await save(randomUUID(), "superseded");
    const pending = await save(randomUUID(), "delete_requested");
    const remove = await save(randomUUID(), "uploaded");
    const records = () => db.select().from(snapshots).orderBy(snapshots.id);
    const initial = await records();
    const worker = () => remoteWorkspaceSnapshotRetentionService(db, {
      storage, now: () => now, ...loadConfig(null).remoteWorkspaceSnapshotRetention,
    });
    vi.stubEnv(mode, "on");
    for (const invalid of ["", "  ", `${keep.companyId},invalid`]) {
      vi.stubEnv(exclusions, invalid);
      expect(worker).toThrow(exclusions);
    }
    vi.stubEnv(exclusions, ` ${keep.companyId.toUpperCase()}, ${pending.companyId},${keep.companyId} `);
    const canRegister = () => canRegisterSnapshotRetention(db, loadConfig(null).remoteWorkspaceSnapshotRetention);
    await db.insert(companies).values({ id: keep.companyId, name: "Keep", issuePrefix: "KEEP" });
    expect(await canRegister()).toBe(false);
    await db.insert(companies).values({ id: pending.companyId, name: "Pending", issuePrefix: "PEND" });
    expect(await canRegister()).toBe(true);
    for (const invalid of ["", "  ", "preview"]) {
      vi.stubEnv(mode, invalid);
      expect(worker).toThrow(mode);
    }
    vi.stubEnv(mode, "off");
    expect(await canRegister()).toBe(false);
    expect((await worker().tick()).checked).toBe(0);
    expect(await records()).toEqual(initial);
    vi.stubEnv(mode, "dry-run");
    const preview = worker();
    expect(await preview.tick()).toMatchObject({ checked: 1, deleted: 0 });
    expect(await preview.nextDeadlineAt()).toBeNull();
    expect(await records()).toEqual(initial);
    expect((await storage.headObject(remove.companyId, remove.objectKey)).exists).toBe(true);

    vi.stubEnv(mode, undefined);
    expect(await canRegister()).toBe(false);
    expect((await worker().tick()).checked).toBe(0);
    expect(await records()).toEqual(initial);
    vi.stubEnv(mode, "on");
    const live = worker();
    expect(await live.tick()).toMatchObject({ checked: 1, deleted: 1, failed: 0 });
    expect(await live.nextDeadlineAt()).toBeNull();
    expect((await storage.headObject(remove.companyId, remove.objectKey)).exists).toBe(false);
    expect((await storage.headObject(pending.companyId, pending.objectKey)).exists).toBe(true);
    expect((await records()).filter(row => row.id !== remove.snapshotId)).toEqual(initial.filter(row => row.id !== remove.snapshotId));
    const reference = await getWorkspaceSnapshot(db, keep);
    expect(reference).not.toBeNull();
    const targetPath = path.join(root, "restored");
    await loadWorkspaceSnapshotArchive({ storage, reference: reference!, targetPath });
    expect(await readFile(targetPath)).toEqual(bytes);

    // Lifting exclusions cannot turn either legacy claim into proof of replacement.
    vi.stubEnv(exclusions, undefined);
    expect(await canRegister()).toBe(true);
    expect(await worker().tick()).toMatchObject({ checked: 2, deleted: 0, failed: 0 });
    for (const saved of [keep, pending]) {
      expect((await records()).find(row => row.id === saved.snapshotId)).toMatchObject({ status: "committed", deleteAfter: null });
      expect((await storage.headObject(saved.companyId, saved.objectKey)).exists).toBe(true);
    }
  } finally {
    vi.unstubAllEnvs();
    await postgres.cleanup();
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
