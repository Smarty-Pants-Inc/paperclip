// test-budget:allow-standalone-db: one database for saved conversations written through the real S3 client to an HTTP store.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { CHECKED_BUCKET, CheckedObjectStore, flipped } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyRecoverableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const SETTLED = ["PUT sum", "HEAD version sum"];
const LARGE = 17 * 1024 * 1024; // Over 16 MiB an upload goes in parts of 8 MiB.

describeEmbeddedPostgres("a saved conversation and the store's own SHA-256 of it", () => {
  const environment = nativeRestartFixture();
  const stores: CheckedObjectStore[] = [];
  afterEach(async () => {
    for (const store of stores.splice(0)) await store.stop();
    vi.unstubAllEnvs();
  });

  async function fixture() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    const store = new CheckedObjectStore();
    stores.push(store);
    const storage = await store.start();
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const session = join("runner", "session.jsonl"), sessionScopeId = randomUUID(), scopeDigest = createHash("sha256").update(sessionScopeId).digest("hex");
    const states = join(runtimeRoot, randomUUID()), root = join(states, scopeDigest, "failover-backups", "current");
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", states);
    await mkdir(join(root, "runner"), { recursive: true });
    const providerLeaseId = randomUUID(), identity = { normalizedSessionId: randomUUID(), runnerInstanceId: randomUUID(), completedAt: new Date().toISOString() };
    const save = async (bytes: Buffer, target: StorageService = storage, transferIdleTimeoutMs?: number) => {
      await writeFile(join(root, session), bytes);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity,
        sourceProviderLeaseId: providerLeaseId, revision: randomUUID() }));
      await persistNativeHarnessBackup({ db, owner, storage: target, root, scopeDigest, transferIdleTimeoutMs });
    };
    const rows = () => db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    const statuses = async () => (await rows()).map(row => row.status).sort();
    const current = async () => (await rows()).find(row => row.status === "current")!;
    const restored = async (target: StorageService = storage) => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      expect(await restoreDurableNativeHarnessBackup({ db, storage: target, companyId, scopeDigest, backupRoot })).toBe(true);
      return readFile(join(backupRoot, "current", session));
    };
    /** What the server asks right before it lets a sandbox go. */
    const beforeRemoval = async () => {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3"); vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.endpoint); vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", CHECKED_BUCKET);
      const stamp = createNativeHarnessBackupStamp({ manifestPath: join(root, "manifest.json"), sessionScopeId, authorizedProviderLeaseId: providerLeaseId, ...identity });
      return verifyRecoverableNativeHarnessBackup({ db, companyId, stamp, providerLeaseId });
    };
    return { store, storage, save, rows, statuses, current, restored, beforeRemoval, db, runtimeRoot };
  }

  it("does not fetch a save again after its upload, also not two in a row", async () => {
    const f = await fixture();
    // A warm close saves the sandbox's last state and right after it the copy that is kept.
    for (const bytes of [randomBytes(200_000), randomBytes(200_000)]) {
      await f.save(bytes);
      expect(f.store.sent()).toEqual(SETTLED);
      expect(f.store.bytesRead).toBe(0);
      expect((await f.restored()).equals(bytes)).toBe(true);
      f.store.sent(); f.store.bytesRead = 0;
    }
    expect(await f.statuses()).toEqual(["current", "superseded"]);
    expect(f.store.objects.size).toBe(2);
    const { reference } = await f.current(), object = [...f.store.objects.values()].at(-1)!;
    expect(reference).toMatchObject({ storeCheck: { versionId: object.version, byteSize: object.bytes.length,
      sha256: Buffer.from(createHash("sha256").update(object.bytes).digest("hex"), "hex").toString("base64") } });
  });

  it("does not fetch a save that went up in parts, and compares the sum of the parts' sums", async () => {
    const f = await fixture(), bytes = randomBytes(LARGE);
    await f.save(bytes);
    const sent = f.store.sent();
    expect([sent[0], ...sent.slice(1, -2).sort(), ...sent.slice(-2)]).toEqual(["POST start sum", "PUT part sum", "PUT part sum", "PUT part sum", "POST complete", "HEAD version sum"]);
    expect(f.store.bytesRead).toBe(0);
    expect((await f.restored()).equals(bytes)).toBe(true);
    expect((await f.current()).reference).toMatchObject({ storeCheck: { sha256: [...f.store.objects.values()][0]!.sum } });
  }, 60_000);

  it("goes on with a slow upload for as long as the store takes bytes, and ends one that stands still", async () => {
    // All 17 MiB are one part, so nothing is answered before its last byte, and that takes much longer than the limit. This slow,
    // the last blocks alone take longer than the limit, too: nothing is read from the file any more while they go out.
    const f = await fixture(), kept = randomBytes(LARGE), limitMs = 5_000, bytesPerMs = 0.6 * 1024 * 1024 / 1000;
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FILE_PART_MIB", "128");
    let first = 0, last = 0;
    f.store.taking = async (taken, part) => {
      if (part === null) return;
      first ||= performance.now(); last = performance.now();
      await delay(Math.max(0, taken / bytesPerMs - (last - first)));
    };
    await f.save(kept, f.storage, limitMs);
    expect(last - first).toBeGreaterThan(limitMs);
    expect(f.store.sent()).toEqual(["POST start sum", "PUT part sum", "POST complete", "HEAD version sum"]);
    f.store.taking = (taken, part) => part !== null && taken > 4 * 1024 * 1024 ? new Promise(() => {}) : Promise.resolve();
    await expect(f.save(randomBytes(LARGE), f.storage, limitMs)).rejects.toThrow("native_harness_storage_upload_stalled");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored()).equals(kept)).toBe(true);
  }, 120_000);

  it.each([["whole", 200_000], ["in parts", LARGE]])("refuses a sealed file that changed on this server before it was sent: %s", async (_how, size) => {
    const f = await fixture(), kept = randomBytes(1000);
    await f.save(kept);
    const changing: StorageService = { ...f.storage, async putFile(input) {
      const file = (input as { sourceFile: string }).sourceFile;
      await writeFile(file, flipped(await readFile(file)));
      return f.storage.putFile(input);
    } };
    await expect(f.save(randomBytes(size), changing)).rejects.toThrow(size === LARGE ? "changed" : "BadDigest");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect(f.store.sent()).not.toContain("GET");
    expect((await f.restored()).equals(kept)).toBe(true);
  }, 60_000);

  it.each([["whole", 200_000, null], ["in one of its parts", LARGE, 2]])("refuses a save that arrives with one wrong byte: %s", async (_how, size, wrongPart) => {
    const f = await fixture(), kept = randomBytes(1000);
    await f.save(kept);
    f.store.damage = (body, part) => part === wrongPart ? flipped(body) : body;
    await expect(f.save(randomBytes(size))).rejects.toThrow("BadDigest");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect(f.store.objects.size).toBe(1);
    expect((await f.restored()).equals(kept)).toBe(true);
  }, 60_000);

  it.each([
    ["another sum", { "x-amz-checksum-sha256": createHash("sha256").update("other").digest("base64") }],
    ["another size", { "Content-Length": 7 }],
  ])("refuses a save of which the store then reports %s", async (_what, wrong) => {
    const f = await fixture(), kept = randomBytes(1000);
    await f.save(kept);
    f.store.head = truth => ({ ...truth, ...wrong });
    await expect(f.save(randomBytes(200_000))).rejects.toThrow("native_harness_storage_store_check_mismatch");
    f.store.head = null;
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored()).equals(kept)).toBe(true);
  });

  it("fetches a save from a store that does not answer with its sum, or not for that version", async () => {
    const f = await fixture();
    const fetched = async (requests: string[]) => {
      const bytes = randomBytes(200_000);
      f.store.bytesRead = 0;
      await f.save(bytes);
      expect(f.store.sent()).toEqual(requests);
      expect(f.store.bytesRead).toBeGreaterThan(bytes.length);
      expect((await f.current()).reference).not.toHaveProperty("storeCheck");
      expect((await f.restored()).equals(bytes)).toBe(true);
      f.store.sent();
    };
    f.store.head = truth => Object.fromEntries(Object.entries(truth).filter(([name]) => !name.includes("sha256")));
    await fetched([...SETTLED, "GET"]);
    f.store.head = truth => ({ ...truth, "x-amz-version-id": "another" });
    await fetched([...SETTLED, "GET"]);
    f.store.head = () => null; // Not allowed to ask.
    await fetched([...SETTLED, "GET"]);
    f.store.head = null; f.store.versioned = false;
    await fetched(["PUT sum", "GET"]);
    f.store.versioned = true; f.store.sums = "ignores";
    await fetched([...SETTLED, "GET"]);
    f.store.sums = "refuses";
    await fetched(["PUT sum", "DELETE", "PUT", "GET"]);
    // What such a store damaged is still found.
    f.store.damageStored = flipped;
    await expect(f.save(randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
  });

  it("fetches a save from a store without that check, and refuses what it damaged", async () => {
    const f = await fixture(), disk = createLocalDiskStorageProvider(join(f.runtimeRoot, randomUUID()));
    let read = 0, damage = false;
    const storage = createStorageService({ ...disk,
      async putObject(input) { await disk.putObject(damage ? { ...input, body: flipped(await readFile(input.sourceFile!)), sourceFile: undefined } : input); },
      async getObject(input) { const object = await disk.getObject(input); read += object.contentLength ?? 0; return object; } });
    const kept = randomBytes(200_000);
    await f.save(kept, storage);
    expect(read).toBeGreaterThan(kept.length);
    damage = true;
    await expect(f.save(randomBytes(200_000), storage)).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });

  it("fetches and opens a save once before the last other copy goes, and not again while it is the same", async () => {
    const f = await fixture();
    await f.save(randomBytes(200_000)); f.store.sent();
    expect(await f.beforeRemoval()).toBe(true);
    expect(f.store.sent()).toEqual(["GET"]);
    const object = [...f.store.objects.values()][0]!;
    expect((await f.current()).reference).toMatchObject({ fullRead: { versionId: object.version, byteSize: object.bytes.length } });
    f.store.bytesRead = 0;
    expect(await f.beforeRemoval()).toBe(true);
    expect(f.store.sent()).toEqual(["HEAD sum"]);
    expect(f.store.bytesRead).toBe(0);
    // Another version under the same name is not the one that was read.
    object.version = randomUUID();
    expect(await f.beforeRemoval()).toBe(true);
    expect(f.store.sent()).toEqual(["HEAD sum", "GET"]);
    object.version = randomUUID(); object.bytes = flipped(object.bytes);
    await expect(f.beforeRemoval()).rejects.toThrow("native_harness_storage_hash_mismatch");
    // The next save has not been read yet.
    await f.save(randomBytes(200_000)); f.store.sent();
    expect(await f.beforeRemoval()).toBe(true);
    expect(f.store.sent()).toEqual(["GET"]);
  });

  it("does not let the last other copy go when the save can't be opened with this server's key", async () => {
    const f = await fixture();
    await f.save(randomBytes(200_000));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    await expect(f.beforeRemoval()).rejects.toThrow();
    expect((await f.current()).reference).not.toHaveProperty("fullRead");
  });
});
