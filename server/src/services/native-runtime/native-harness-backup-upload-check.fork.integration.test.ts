// test-budget:allow-standalone-db: one database for backups written through the real S3 client to an HTTP store.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const digestOf = (algorithm: string, bytes: Buffer) => createHash(algorithm).update(bytes).digest("base64");
const flipped = (bytes: Buffer) => { const copy = Buffer.from(bytes); copy[copy.length >> 1] ^= 1; return copy; };

/**
 * An HTTP object store with S3's documented checks: it refuses a body that its
 * Content-MD5 or x-amz-checksum-sha256 does not name, keeps the SHA-256 it
 * checked beside the object, and reports it on a HEAD that asks for it.
 */
class ObjectStore {
  readonly objects = new Map<string, Buffer>();
  readonly requests: string[] = [];
  bytesOut = 0;
  /** What the network does to an upload before the store checks it. */
  damage: ((body: Buffer) => Buffer) | null = null;
  /** What a faulty store does to the bytes after it checked them. */
  damageStored: ((body: Buffer) => Buffer) | null = null;
  /** False for a store that takes the SHA-256 header but neither checks nor keeps it. */
  keepsSha256 = true;
  reportedSize: ((size: number) => number) | null = null;
  silentHead = false;
  private readonly sha256 = new Map<string, string>();
  private readonly parts: Buffer[] = [];
  private readonly server: Server = createServer((request, response) => {
    const url = new URL(request.url!, "http://store"), key = decodeURIComponent(url.pathname);
    const chunks: Buffer[] = [];
    request.on("data", chunk => chunks.push(chunk));
    request.on("end", () => {
      this.requests.push(request.method!);
      const object = this.objects.get(key);
      if (request.method === "PUT") {
        const sent = Buffer.concat(chunks), body = this.damage ? this.damage(sent) : sent;
        const sha256 = request.headers["x-amz-checksum-sha256"] as string | undefined;
        if (digestOf("md5", body) !== request.headers["content-md5"] || this.keepsSha256 && sha256 && digestOf("sha256", body) !== sha256) {
          response.writeHead(400, { "Content-Type": "application/xml" })
            .end("<Error><Code>BadDigest</Code><Message>The digest you specified did not match what we received.</Message></Error>");
          return;
        }
        if (url.searchParams.has("partNumber")) this.parts[Number(url.searchParams.get("partNumber")) - 1] = body;
        else {
          this.objects.set(key, this.damageStored ? this.damageStored(body) : body);
          if (this.keepsSha256 && sha256) this.sha256.set(key, sha256);
        }
        response.writeHead(200, { ETag: '"stored"' }).end();
      } else if (request.method === "POST") {
        const starting = url.searchParams.has("uploads"), result = starting ? "InitiateMultipartUploadResult" : "CompleteMultipartUploadResult";
        if (!starting) this.objects.set(key, Buffer.concat(this.parts.splice(0)));
        response.writeHead(200, { "Content-Type": "application/xml" }).end(`<${result}><UploadId>upload</UploadId><ETag>stored</ETag></${result}>`);
      } else if (request.method === "DELETE") {
        this.objects.delete(key);
        response.writeHead(204).end();
      } else if (request.method === "HEAD") {
        if (this.silentHead) return;
        if (!object) { response.writeHead(404).end(); return; }
        const sha256 = request.headers["x-amz-checksum-mode"] === "ENABLED" ? this.sha256.get(key) : undefined;
        response.writeHead(200, { ETag: '"stored"', "Content-Length": this.reportedSize?.(object.length) ?? object.length,
          ...(sha256 ? { "x-amz-checksum-sha256": sha256, "x-amz-checksum-type": "FULL_OBJECT" } : {}) }).end();
      } else {
        if (!object) { response.writeHead(404, { "Content-Type": "application/xml" }).end("<Error><Code>NoSuchKey</Code></Error>"); return; }
        this.bytesOut += object.length;
        response.writeHead(200, { ETag: '"stored"', "Content-Length": object.length }).end(object);
      }
    });
  });
  async start(): Promise<StorageService> {
    await new Promise<void>((resolve, reject) => { this.server.once("error", reject); this.server.listen(0, "127.0.0.1", resolve); });
    return createStorageService(createS3StorageProvider({ bucket: "bucket", region: "us-east-1", forcePathStyle: true,
      endpoint: `http://127.0.0.1:${(this.server.address() as AddressInfo).port}` }));
  }
  async stop() {
    this.server.closeAllConnections();
    await new Promise<void>(resolve => this.server.close(() => resolve()));
  }
}

describeEmbeddedPostgres("the check of an uploaded native harness backup", () => {
  const environment = nativeRestartFixture();
  const stores: ObjectStore[] = [];
  afterEach(async () => {
    for (const store of stores.splice(0)) await store.stop();
    vi.unstubAllEnvs();
  });

  async function fixture() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const root = join(runtimeRoot, randomUUID()), session = join("runner", "pi-sessions", "session.jsonl");
    await mkdir(join(root, "runner", "pi-sessions"), { recursive: true });
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const save = async (storage: StorageService, bytes: Buffer, options: { transferIdleTimeoutMs?: number; readBack?: true } = {}) => {
      await writeFile(join(root, session), bytes);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ revision: randomUUID() }));
      await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest, ...options });
    };
    const statuses = async () => (await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.scopeDigest, scopeDigest))).map(row => row.status).sort();
    const restored = async (storage: StorageService) => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot })).toBe(true);
      return readFile(join(backupRoot, "current", session));
    };
    return { save, statuses, restored, db, companyId, scopeDigest, runtimeRoot };
  }
  async function objectStore() {
    const store = new ObjectStore();
    stores.push(store);
    return { store, storage: await store.start() };
  }

  it("downloads nothing when the store holds the backup's own SHA-256, and the backup restores byte for byte", async () => {
    const f = await fixture(), { store, storage } = await objectStore();
    const first = randomBytes(300_000), second = Buffer.concat([first, randomBytes(100_000)]);
    await f.save(storage, first);
    await f.save(storage, second);
    expect(store.bytesOut).toBe(0);
    expect(store.requests).toEqual(["PUT", "HEAD", "PUT", "HEAD"]);
    expect(await f.statuses()).toEqual(["current", "superseded"]);
    expect((await f.restored(storage)).equals(second)).toBe(true);
  });

  it("keeps the last backup when an upload is damaged in transit or stored short", async () => {
    const f = await fixture(), { store, storage } = await objectStore();
    const kept = randomBytes(200_000);
    await f.save(storage, kept);
    store.damage = flipped;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toMatchObject({ name: "BadDigest" });
    expect(store.objects.size).toBe(1);
    store.damage = null;
    store.reportedSize = size => size - 1;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toThrow("native_harness_storage_size_mismatch");
    store.reportedSize = null;
    expect(await f.statuses()).toEqual(["current", "pending", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });

  it("refuses an upload whose sealed file changed after it was sealed", async () => {
    const f = await fixture(), { store, storage } = await objectStore(), kept = randomBytes(200_000);
    await f.save(storage, kept);
    const changing: StorageService = { ...storage, async putFile(input) {
      const file = (input as { sourceFile: string }).sourceFile;
      await writeFile(file, flipped(await readFile(file)));
      return storage.putFile(input);
    } };
    await expect(f.save(changing, randomBytes(200_000))).rejects.toMatchObject({ name: "BadDigest" });
    // A store that keeps no SHA-256 takes the changed file: its MD5 matches. The read-back refuses it.
    store.keepsSha256 = false;
    await expect(f.save(changing, randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(await f.statuses()).toEqual(["current", "pending", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });

  it("reads the object back when the store reports no SHA-256, and refuses what it changed after its check", async () => {
    const f = await fixture(), { store, storage } = await objectStore(), kept = randomBytes(200_000);
    store.keepsSha256 = false;
    await f.save(storage, kept);
    expect(store.requests).toEqual(["PUT", "HEAD", "GET"]);
    store.damageStored = flipped;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });

  it("reads a multipart backup back, and any backup whose source may be removed", async () => {
    const f = await fixture(), { store, storage } = await objectStore();
    const large = randomBytes(17 * 1024 * 1024);
    await f.save(storage, large);
    expect(store.requests.slice(-3)).toEqual(["POST", "HEAD", "GET"]);
    expect((await f.restored(storage)).equals(large)).toBe(true);
    store.requests.length = 0;
    await f.save(storage, randomBytes(1000), { readBack: true });
    expect(store.requests).toEqual(["PUT", "GET"]);
    store.damageStored = flipped;
    await expect(f.save(storage, randomBytes(1000), { readBack: true })).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(await f.statuses()).toEqual(["current", "pending", "superseded"]);
  });

  it("names a store that never answers the size check", async () => {
    const f = await fixture(), { store, storage } = await objectStore();
    store.silentHead = true;
    await expect(f.save(storage, randomBytes(1000), { transferIdleTimeoutMs: 300 })).rejects.toThrow("native_harness_storage_download_stalled");
    expect(await f.statuses()).toEqual(["pending"]);
  });

  it("refuses a stored object that was damaged later, at restore", async () => {
    const f = await fixture(), { store, storage } = await objectStore();
    await f.save(storage, randomBytes(200_000));
    const [[key, object]] = [...store.objects], whole = Buffer.from(object);
    const refused = async (bytes: Buffer, reason: string) => {
      store.objects.set(key, bytes);
      const backupRoot = join(f.runtimeRoot, randomUUID(), "failover-backups");
      await expect(restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId: f.companyId, scopeDigest: f.scopeDigest, backupRoot }))
        .rejects.toThrow(reason);
      await expect(stat(join(backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
    };
    await refused(flipped(whole), "native_harness_storage_hash_mismatch");
    await refused(whole.subarray(0, whole.length - 1), "native_harness_storage_hash_mismatch");
  });

  it("still reads the whole object back from a store that gives no receipt", async () => {
    const f = await fixture(), disk = createLocalDiskStorageProvider(join(f.runtimeRoot, "objects"));
    let read = 0, damage = false;
    const storage = createStorageService({ ...disk,
      async putObject(input) {
        await disk.putObject(input);
        if (!damage) return;
        const file = join(f.runtimeRoot, "objects", input.objectKey);
        await writeFile(file, flipped(await readFile(file)));
      },
      async getObject(input) {
        const object = await disk.getObject(input);
        read += object.contentLength ?? 0;
        return object;
      } });
    const kept = randomBytes(200_000);
    await f.save(storage, kept);
    expect(read).toBeGreaterThan(kept.length);
    damage = true;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });
});
