// test-budget:allow-standalone-db: one database for backups written through the real S3 client to an HTTP store.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, stat, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { activityLog, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { instanceSettingsService } from "../instance-settings.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const digestOf = (algorithm: string, bytes: Buffer) => createHash(algorithm).update(bytes).digest("base64");
const flipped = (bytes: Buffer) => { const copy = Buffer.from(bytes); copy[copy.length >> 1] ^= 1; return copy; };

/**
 * An HTTP object store with S3's documented checks: it refuses a body that its
 * Content-MD5 or x-amz-checksum-sha256 does not name, keeps the SHA-256 it
 * checked beside the object version, and reports it on a HEAD that asks for it.
 */
class ObjectStore {
  readonly objects = new Map<string, Buffer>();
  /** Method, then what the request asked for: `sha256` on a PUT that carries one, the version on a HEAD. */
  readonly requests: string[] = [];
  /** What the network does to an upload before the store checks it. */
  damage: ((body: Buffer) => Buffer) | null = null;
  /** What a faulty store does to the bytes after it checked them. */
  damageStored: ((body: Buffer) => Buffer) | null = null;
  /** What the store answers to a HEAD, when it is not the truth. */
  head: ((headers: Record<string, string | number>) => Record<string, string | number> | null) | null = null;
  versioned = true;
  /** A store that does not know the SHA-256 header. */
  refusesDigest = false;
  private readonly sha256 = new Map<string, string>();
  private readonly versions = new Map<string, string>();
  private readonly parts: Buffer[] = [];
  private readonly server: Server = createServer((request, response) => {
    const url = new URL(request.url!, "http://store"), key = decodeURIComponent(url.pathname);
    const chunks: Buffer[] = [];
    request.on("data", chunk => chunks.push(chunk));
    request.on("end", () => {
      const object = this.objects.get(key), sha256 = request.headers["x-amz-checksum-sha256"] as string | undefined;
      const asked = url.searchParams.get("versionId");
      this.requests.push([request.method, ...(request.method === "PUT" && sha256 ? ["sha256"] : []),
        ...(request.method === "HEAD" ? [asked === this.versions.get(key) ? "version" : "latest"] : [])].join(" "));
      if (request.method === "PUT") {
        if (sha256 && this.refusesDigest) {
          response.writeHead(501, { "Content-Type": "application/xml" })
            .end("<Error><Code>NotImplemented</Code><Message>A header you provided implies functionality that is not implemented.</Message></Error>");
          return;
        }
        const sent = Buffer.concat(chunks), body = this.damage ? this.damage(sent) : sent;
        if (digestOf("md5", body) !== request.headers["content-md5"] || sha256 && digestOf("sha256", body) !== sha256) {
          response.writeHead(400, { "Content-Type": "application/xml" })
            .end("<Error><Code>BadDigest</Code><Message>The digest you specified did not match what we received.</Message></Error>");
          return;
        }
        const version = randomUUID();
        if (url.searchParams.has("partNumber")) this.parts[Number(url.searchParams.get("partNumber")) - 1] = body;
        else {
          this.objects.set(key, this.damageStored ? this.damageStored(body) : body);
          if (sha256) this.sha256.set(key, sha256);
          this.versions.set(key, version);
        }
        response.writeHead(200, { ETag: '"stored"', ...(this.versioned ? { "x-amz-version-id": version } : {}) }).end();
      } else if (request.method === "POST") {
        const starting = url.searchParams.has("uploads"), result = starting ? "InitiateMultipartUploadResult" : "CompleteMultipartUploadResult";
        if (!starting) this.objects.set(key, Buffer.concat(this.parts.splice(0)));
        response.writeHead(200, { "Content-Type": "application/xml" }).end(`<${result}><UploadId>upload</UploadId><ETag>stored</ETag></${result}>`);
      } else if (request.method === "DELETE") {
        this.objects.delete(key);
        response.writeHead(204).end();
      } else if (request.method === "HEAD") {
        if (!object) { response.writeHead(404).end(); return; }
        const known = request.headers["x-amz-checksum-mode"] === "ENABLED" ? this.sha256.get(key) : undefined;
        const truth = { ETag: '"stored"', "Content-Length": object.length, ...(this.versioned ? { "x-amz-version-id": this.versions.get(key)! } : {}),
          ...(known ? { "x-amz-checksum-sha256": known, "x-amz-checksum-type": "FULL_OBJECT" } : {}) };
        const answer = this.head ? this.head(truth) : truth;
        response.writeHead(answer ? 200 : 403, answer ?? {}).end();
      } else {
        if (!object) { response.writeHead(404, { "Content-Type": "application/xml" }).end("<Error><Code>NoSuchKey</Code></Error>"); return; }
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

const DOWNLOADED = ["PUT sha256", "HEAD version", "GET"], SETTLED = ["PUT sha256", "HEAD version"], OFF = ["PUT", "GET"];

// The cases run in order in one server process, as saves do: the count of saves since the last full download carries over.
describeEmbeddedPostgres("the check of an uploaded native harness backup", () => {
  const environment = nativeRestartFixture();
  const stores: ObjectStore[] = [];
  afterEach(async () => {
    for (const store of stores.splice(0)) await store.stop();
    vi.unstubAllEnvs();
  });

  async function fixture(providers: string[] = []) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const settings = instanceSettingsService(db);
    const trust = (storeCheckedBackupProviders: string[]) => settings.updateGeneral({ storeCheckedBackupProviders });
    const trusted = async () => (await settings.getGeneral()).storeCheckedBackupProviders ?? [];
    await trust(providers);
    const root = join(runtimeRoot, randomUUID()), session = join("runner", "pi-sessions", "session.jsonl");
    await mkdir(join(root, "runner", "pi-sessions"), { recursive: true });
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const save = async (storage: StorageService, bytes: Buffer, options: { readBack?: true; providerKind?: string } = {}) => {
      const { providerKind = "pi_rpc", ...rest } = options;
      await writeFile(join(root, session), bytes);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ revision: randomUUID(), providerKind }));
      await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest, ...rest });
    };
    const statuses = async () => (await db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.scopeDigest, scopeDigest))).map(row => row.status).sort();
    const restored = async (storage: StorageService) => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot })).toBe(true);
      return readFile(join(backupRoot, "current", session));
    };
    return { save, statuses, restored, trust, trusted, db, companyId, scopeDigest, runtimeRoot };
  }
  async function objectStore() {
    const store = new ObjectStore();
    stores.push(store);
    return { store, storage: await store.start(), sent: () => store.requests.splice(0) };
  }

  it("downloads and compares every backup until it is switched on", async () => {
    const f = await fixture(), { storage, sent } = await objectStore();
    for (let i = 0; i < 2; i++) { await f.save(storage, randomBytes(1000)); expect(sent()).toEqual(OFF); }
  });

  it("downloads the first backup after a server start, and one mismatch switches every backup back", async () => {
    const f = await fixture(["pi_rpc"]), { store, storage, sent } = await objectStore();
    await f.trust([]);
    const kept = randomBytes(200_000);
    await f.save(storage, kept); sent();
    await f.trust(["pi_rpc"]);
    // The store reports the right SHA-256 for bytes it then stored wrong. Only a download can find that.
    store.damageStored = flipped;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(sent()).toEqual(DOWNLOADED);
    store.damageStored = null;
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true); sent();
    expect(await f.trusted()).toEqual([]);
    expect(await f.db.select({ actor: activityLog.actorType }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "instance.settings.general_updated"), eq(activityLog.actorId, "native-harness-backup")))).toEqual([{ actor: "system" }]);
    await f.save(storage, randomBytes(1000));
    expect(sent()).toEqual(OFF);
  });

  it("then settles 99 in 100 on the store's own check of that exact version, and downloads one", async () => {
    const f = await fixture(["pi_rpc"]), { storage, sent } = await objectStore();
    await f.save(storage, randomBytes(1000));
    expect(sent()).toEqual(DOWNLOADED);
    let last = Buffer.alloc(0);
    for (let i = 0; i < 99; i++) {
      last = randomBytes(1000 + i);
      await f.save(storage, last);
      expect(sent()).toEqual(SETTLED);
    }
    expect((await f.restored(storage)).equals(last)).toBe(true); sent();
    await f.save(storage, randomBytes(1000));
    expect(sent()).toEqual(DOWNLOADED);
    await f.save(storage, randomBytes(1000));
    expect(sent()).toEqual(SETTLED);
    expect((await f.statuses()).filter(status => status === "current")).toHaveLength(1);
  });

  it("downloads when the harness is not listed, the source may be removed, or the backup goes up in parts", async () => {
    const f = await fixture(["pi_rpc"]), { storage, sent } = await objectStore();
    await f.save(storage, randomBytes(1000), { providerKind: "codex" });
    expect(sent()).toEqual(OFF);
    await f.save(storage, randomBytes(1000), { readBack: true });
    expect(sent()).toEqual(OFF);
    const large = randomBytes(17 * 1024 * 1024);
    await f.save(storage, large);
    expect(sent().slice(-2)).toEqual(["POST", "GET"]);
    expect((await f.restored(storage)).equals(large)).toBe(true);
  });

  it("downloads when the store's answer is not full proof", async () => {
    const f = await fixture(["pi_rpc"]), { store, storage, sent } = await objectStore();
    for (const head of [
      () => null,
      (truth: Record<string, string | number>) => Object.fromEntries(Object.entries(truth).filter(([name]) => !name.includes("sha256"))),
      (truth: Record<string, string | number>) => ({ ...truth, "x-amz-checksum-sha256": digestOf("sha256", Buffer.from("other")) }),
      (truth: Record<string, string | number>) => ({ ...truth, "x-amz-version-id": "another" }),
      (truth: Record<string, string | number>) => ({ ...truth, "Content-Length": Number(truth["Content-Length"]) - 1 }),
    ]) {
      store.head = head;
      const bytes = randomBytes(1000);
      await f.save(storage, bytes);
      expect(sent()).toEqual(DOWNLOADED);
      expect((await f.restored(storage)).equals(bytes)).toBe(true); sent();
    }
    store.head = null; store.versioned = false;
    await f.save(storage, randomBytes(1000));
    expect(sent()).toEqual(["PUT sha256", "GET"]);
    expect(await f.trusted()).toEqual(["pi_rpc"]);
  });

  it("does not let a save that began before the switch-off rely on the store after it", async () => {
    const f = await fixture(["pi_rpc"]), g = await fixture(["pi_rpc"]), { store, storage, sent } = await objectStore(), other = await objectStore();
    const kept = randomBytes(200_000);
    // Spend the first or sampled download, so that the next save would be settled on the store's word.
    do await f.save(storage, kept); while (sent().includes("GET"));
    const mismatchElsewhere = async () => {
      other.store.head = () => null; other.store.damageStored = flipped;
      await expect(g.save(other.storage, randomBytes(1000))).rejects.toThrow("native_harness_storage_hash_mismatch");
      expect(await g.trusted()).toEqual([]);
    };
    const saveAcross = (bytes: Buffer) => f.save({ ...storage, async headObject(...input) {
      const head = await storage.headObject(...input);
      await mismatchElsewhere();
      return head;
    } }, bytes);
    store.damageStored = flipped;
    await expect(saveAcross(randomBytes(200_000))).rejects.toThrow("native_harness_storage_hash_mismatch");
    expect(sent()).toEqual(DOWNLOADED);
    expect(await f.statuses()).toEqual(["current", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true); sent();
    // A good backup in the same position is downloaded once and becomes current.
    store.damageStored = null;
    await f.trust(["pi_rpc"]);
    const next = randomBytes(200_000);
    await saveAcross(next);
    expect(sent()).toEqual(DOWNLOADED);
    expect((await f.restored(storage)).equals(next)).toBe(true);
  });

  it("uploads again without the digest to a store that does not know it, and downloads", async () => {
    const f = await fixture(["pi_rpc"]), { store, storage, sent } = await objectStore(), bytes = randomBytes(1000);
    store.refusesDigest = true;
    await f.save(storage, bytes);
    expect(sent().filter(request => request !== "DELETE")).toEqual(["PUT sha256", "PUT", "HEAD version", "GET"]);
    expect((await f.restored(storage)).equals(bytes)).toBe(true);
    expect(await f.trusted()).toEqual(["pi_rpc"]);
  });

  it("keeps the last backup when an upload is damaged in transit, or its sealed file changes first", async () => {
    const f = await fixture(["pi_rpc"]), { store, storage } = await objectStore(), kept = randomBytes(200_000);
    await f.save(storage, kept);
    store.damage = flipped;
    await expect(f.save(storage, randomBytes(200_000))).rejects.toMatchObject({ name: "BadDigest" });
    store.damage = null;
    const changing: StorageService = { ...storage, async putFile(input) {
      const file = (input as { sourceFile: string }).sourceFile;
      await writeFile(file, flipped(await readFile(file)));
      return storage.putFile(input);
    } };
    await expect(f.save(changing, randomBytes(200_000))).rejects.toMatchObject({ name: "BadDigest" });
    expect(store.objects.size).toBe(1);
    expect(await f.statuses()).toEqual(["current", "pending", "pending"]);
    expect((await f.restored(storage)).equals(kept)).toBe(true);
  });

  it("refuses a stored object that was damaged later, at restore", async () => {
    const f = await fixture(["pi_rpc"]), { store, storage } = await objectStore();
    await f.save(storage, randomBytes(200_000));
    const [[key, object]] = [...store.objects], whole = Buffer.from(object);
    for (const bytes of [flipped(whole), whole.subarray(0, whole.length - 1)]) {
      store.objects.set(key, bytes);
      const backupRoot = join(f.runtimeRoot, randomUUID(), "failover-backups");
      await expect(restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId: f.companyId, scopeDigest: f.scopeDigest, backupRoot }))
        .rejects.toThrow("native_harness_storage_hash_mismatch");
      await expect(stat(join(backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
    }
  });

  it("downloads from a store that gives no receipt, and refuses what it damaged", async () => {
    const f = await fixture(["pi_rpc"]), disk = createLocalDiskStorageProvider(join(f.runtimeRoot, "objects"));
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
