// Fork-only. A restore picks the newest save once and can then download for minutes. A save that lands meanwhile is newer:
// the restore must leave that one on the disk. Real database, the real S3 client over HTTP, the real save and restore;
// the store only answers one download later.
// test-budget:allow-standalone-db: one database for a restore that overlaps a save of the same session.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { cp, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "../../__tests__/helpers/maintenance/server-harness.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

describeEmbeddedPostgres("a restore that overlaps a newer save", () => {
  const environment = nativeRestartFixture();
  afterEach(() => vi.unstubAllEnvs());

  it.each([
    ["on this server's disk and in the store", true],
    ["in the store only, from another server", false],
  ])("leaves the newer save on the disk when it landed %s", async (_where, onThisDisk) => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-only");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-only");
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
    await mkdir(backupRoot, { recursive: true });

    // The first download asked for once `during` is set waits for it; every other request passes.
    let during: (() => Promise<void>) | undefined;
    const s3 = createMaintenanceS3Boundary({ beforeGet: async () => { const work = during; during = undefined; await work?.(); } });
    await withMaintenanceProvider(s3.server, async endpoint => {
      const storage = createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true }));
      const save = async (turns: string, publish: boolean) => {
        const root = join(runtimeRoot, randomUUID());
        await mkdir(join(root, "runner"), { recursive: true });
        await writeFile(join(root, "runner", "session.jsonl"), turns);
        await writeFile(join(root, "manifest.json"), JSON.stringify({ revision: randomUUID() }));
        await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest });
        if (!publish) return;
        const pendingRoot = join(backupRoot, `.pending-${randomUUID()}`);
        await cp(root, pendingRoot, { recursive: true });
        await publishNativeHarnessBackup({ db, companyId, scopeDigest, backupRoot, pendingRoot });
      };
      await save("turn 1\n", false);
      let landed = false;
      during = async () => { await save("turn 1\nturn 2\n", onThisDisk); landed = true; };
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot })).toBe(true);
      expect(landed).toBe(true);
    });
    expect(s3.snapshot().errors).toEqual([]);
    expect(await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8")).toBe("turn 1\nturn 2\n");
    // The disk holds the save that the database names, and nothing of the other one.
    const [row] = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.scopeDigest, scopeDigest),
      eq(nativeHarnessBackups.status, "current")));
    expect(row!.manifestSha256).toBe(`sha256:${createHash("sha256").update(await readFile(join(backupRoot, "current", "manifest.json"))).digest("hex")}`);
    expect(await readdir(backupRoot)).toEqual(["current"]);
  });
});
