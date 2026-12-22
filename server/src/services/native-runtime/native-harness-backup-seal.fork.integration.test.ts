// test-budget:allow-standalone-db: one database for a backup whose archive changes while it is sealed, or whose sealed file changes before its upload.
import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { digestFileOffThread, fileCryptoPoolLoad, FILE_CRYPTO_WORKER_LIMIT } from "../../storage/file-crypto-pool.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

describeEmbeddedPostgres("sealing a native harness backup", () => {
  const environment = nativeRestartFixture();
  afterEach(() => vi.unstubAllEnvs());

  async function fixture() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const root = join(runtimeRoot, randomUUID()), session = join("runner", "session.jsonl"), scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    await mkdir(join(root, "runner"), { recursive: true });
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "objects")));
    const save = async (target: StorageService, bytes: Buffer) => {
      await writeFile(join(root, session), bytes);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ revision: randomUUID() }));
      await persistNativeHarnessBackup({ db, owner, storage: target, root, scopeDigest });
    };
    // More than one read of the worker's buffer, and not a whole number of cipher blocks.
    const kept = randomBytes(2 * 1024 * 1024 + 7);
    await save(storage, kept);
    const expectKept = async (statuses: string[]) => {
      expect((await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
        .where(eq(nativeHarnessBackups.scopeDigest, scopeDigest))).map(row => row.status).sort()).toEqual(statuses);
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot })).toBe(true);
      expect((await readFile(join(backupRoot, "current", session))).equals(kept)).toBe(true);
    };
    return { runtimeRoot, storage, save, expectKept };
  }

  it("refuses an archive that changed while it was sealed, and keeps the last backup", async () => {
    const { runtimeRoot, storage, save, expectKept } = await fixture();
    const scratch = join(runtimeRoot, randomUUID());
    await mkdir(scratch);
    vi.stubEnv("TMPDIR", scratch);
    // Each worker opens a pipe nobody writes to yet, so the seal below waits its turn.
    const pipes = Array.from({ length: FILE_CRYPTO_WORKER_LIMIT }, (_, index) => join(scratch, `pipe-${index}`));
    execFileSync("mkfifo", pipes);
    const held = Promise.all(pipes.map(file => digestFileOffThread({ file, algorithm: "sha256" })));
    const outcome = save(storage, randomBytes(200_000)).then(() => "saved", (error: Error) => error.message);
    try {
      await vi.waitFor(() => expect(fileCryptoPoolLoad().waiting).toBe(1), { timeout: 20_000 });
      const upload = (await readdir(scratch)).find(name => name.startsWith("pc-harness-upload-"))!;
      const archive = join(scratch, upload, "archive"), bytes = await readFile(archive);
      bytes[bytes.length >> 1]! ^= 1;
      await writeFile(archive, bytes);
    } finally { for (const pipe of pipes) await writeFile(pipe, ""); }
    await held;
    expect(await outcome).toBe("native_harness_storage_archive_changed");
    await expectKept(["current"]);
  });

  it("refuses a sealed file that changed before its upload, and keeps the last backup", async () => {
    const { storage, save, expectKept } = await fixture();
    const changing: StorageService = { ...storage, async putFile(input) {
      const file = (input as { sourceFile: string }).sourceFile, bytes = await readFile(file);
      bytes[bytes.length >> 1]! ^= 1;
      await writeFile(file, bytes);
      return storage.putFile({ ...input, body: bytes });
    } };
    await expect(save(changing, randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    await expectKept(["current", "pending"]);
  });
});
