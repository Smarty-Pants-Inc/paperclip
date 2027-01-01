// test-budget:allow-standalone-db: one database for packed and plain saves of one conversation, written through the real S3 client to an HTTP store.
// Fork: PAPERCLIP_HARNESS_BACKUP_ENCODING=zstd packs a saved conversation before it is encrypted. Real database, files, worker threads and
// S3 client. Only what no machine does on request is forced, inside the worker: a packer that makes a mistake, and a disk without room.
import { execFile } from "node:child_process";
import { createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, readdir, realpath, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { zstdDecompressSync } from "node:zlib";
import { eq } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { CheckedObjectStore, flipped } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { exportNativeHarnessPiSessions } from "./native-harness-session-export.js";

const FAULTS = ["none", "a wrong byte", "its end is missing", "whole, but of other bytes", "no room on the disk"] as const;
type Fault = (typeof FAULTS)[number];
/** [0] the fault of the next packing. [1] and [2] count the packings and the checks of a packed file that began. */
const worker = vi.hoisted(() => new Int32Array(new SharedArrayBuffer(12)));
// The worker's own program runs unchanged, behind these lines.
vi.mock("node:worker_threads", async original => {
  const real = await original<typeof import("node:worker_threads")>();
  const before = `{
    const zlib = require("node:zlib"), fs = require("node:fs"), { promisify } = require("node:util");
    const shared = require("node:worker_threads").workerData, began = at => { Atomics.add(shared, at, 1); Atomics.notify(shared, at); };
    const { createZstdCompress, createZstdDecompress } = zlib, really = promisify(fs.write), full = fs.openSync("/dev/full", "w");
    const replace = (name, value) => Object.defineProperty(zlib, name, { value });
    const flip = bytes => { const copy = Buffer.from(bytes); copy[copy.length >> 1] ^= 1; return copy; };
    replace("createZstdCompress", options => {
      const packer = createZstdCompress(options), push = packer.push.bind(packer), take = packer.write.bind(packer), fault = Atomics.load(shared, 0);
      let first = true, held;
      if (fault === 1) packer.push = part => { const sent = part && first ? flip(part) : part; first = false; return push(sent); };
      if (fault === 2) packer.push = part => {
        const last = held;
        held = part;
        if (part === null) { push(last.subarray(0, -20)); return push(null); }
        return last ? push(last) : true;
      };
      if (fault === 3) packer.write = (part, ...rest) => { const sent = first ? flip(part) : part; first = false; return take(sent, ...rest); };
      began(1);
      return packer;
    });
    replace("createZstdDecompress", options => { began(2); return createZstdDecompress(options); });
    // The kernel's own answer for a full disk, once the file has its first bytes.
    let written = 0;
    fs.write = () => { throw new Error("not used"); };
    fs.write[promisify.custom] = async (fd, ...rest) => {
      const answer = await really(Atomics.load(shared, 0) === 4 && written > 0 ? full : fd, ...rest);
      written = Atomics.load(shared, 0) === 4 ? written + answer.bytesWritten : 0;
      return answer;
    };
  }\n`;
  class Worker extends real.Worker {
    constructor(source: string, options: ConstructorParameters<typeof real.Worker>[1]) { super(before + source, { ...options, workerData: worker }); }
  }
  return { ...real, Worker };
});
const packings = () => Atomics.load(worker, 1);
/** The next packing (1), or the next check of a packed file (2), has begun. */
const begun = async (at: 1 | 2) => {
  const seen = Atomics.load(worker, at);
  await vi.waitUntil(() => Atomics.load(worker, at) > seen, { interval: 1, timeout: 30_000 });
};

const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";
const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
/** Half its size when packed: every second byte carries nothing. */
const halfEmpty = (size: number) => { const bytes = randomBytes(size); for (let at = 0; at < size; at += 2) bytes[at] = 0; return bytes; };

describeEmbeddedPostgres("a saved conversation that is packed before it is encrypted", () => {
  const environment = nativeRestartFixture();
  const stores: CheckedObjectStore[] = [];
  afterEach(async () => {
    Atomics.store(worker, 0, 0);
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
    const { runtimeRoot, companyId, agentId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const normalizedSessionId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId }).where(eq(heartbeatRuns.id, runId));
    const scratch = await mkdtemp(join(runtimeRoot, "scratch-"));
    vi.stubEnv("TMPDIR", scratch);
    const root = join(runtimeRoot, randomUUID()), member = join("runner", "pi-sessions", sha(normalizedSessionId), "session.jsonl");
    const tool = join("runner", "tool.sh"), blob = join("runner", "blob.bin"), scopeDigest = sha(randomUUID());
    await mkdir(join(root, "runner", "pi-sessions", sha(normalizedSessionId)), { recursive: true });
    const line = (entry: object) => `${JSON.stringify(entry)}\n`;
    const session = line({ type: "session", id: sessionId, timestamp: "2026-12-21T00:00:00.000Z" }) + Array.from({ length: 400 }, (_, turn) =>
      line({ type: "message", timestamp: "2026-12-21T00:01:00.000Z", turn, text: "The same words come back in every turn of a session." })).join("");
    await writeFile(join(root, member), session, { mode: 0o600 });
    await writeFile(join(root, tool), "#!/bin/sh\n");
    await chmod(join(root, tool), 0o750);

    const rows = () => db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    const current = async () => (await rows()).find(row => row.status === "current")!;
    /** One save of the folder as it is now, with these bytes beside the conversation. */
    const save = async (encoding: string, options: { bytes?: Buffer; signal?: AbortSignal; storage?: StorageService } = {}) => {
      vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", encoding);
      await rm(join(root, blob), { force: true });
      if (options.bytes) await writeFile(join(root, blob), options.bytes);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId,
        runnerInstanceId, providerKind: "pi_rpc", driverKind: "pi_rpc", revision: randomUUID(),
        providerSessionIdentity: { providerSessionId: sessionId, providerBackendSessionId: sessionId } }));
      await persistNativeHarnessBackup({ db, owner, storage: options.storage ?? storage, root, scopeDigest, signal: options.signal });
      return current();
    };
    /** What a server without a copy of its own gets back from the store. */
    const restored = async () => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      let sizes: { byteSize: number; archiveBytes: number } | undefined;
      expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot,
        onRestored: ({ byteSize, archiveBytes }) => { sizes = { byteSize, archiveBytes }; } })).toBe(true);
      const { reference } = await current(), file = (name: string) => readFile(join(backupRoot, "current", name));
      expect(sizes).toEqual({ byteSize: reference.byteSize, archiveBytes: reference.plaintextBytes ?? reference.byteSize });
      expect(await readdir(scratch)).toEqual([]);
      expect(await file(member)).toEqual(Buffer.from(session));
      expect((await stat(join(backupRoot, "current", tool))).mode & 0o777).toBe(0o750);
      return { manifest: `sha256:${sha(await file("manifest.json"))}`, blob: await file(blob).catch(() => null) };
    };
    const exported = async () => {
      const row = await current(), outDir = await realpath(await mkdtemp(join(runtimeRoot, "export-")));
      const result = await exportNativeHarnessPiSessions({ db, storage, cipher: createLocalEncryptedCipher("read"), outDir,
        requestSha256: sha("request"), signal: AbortSignal.timeout(20_000), downloadIdleTimeoutMs: 10_000, rowMaxMs: 20_000,
        request: { v: 1, schema: "paperclip.native-harness-session-export-request.v1", company: companyId, accessRef: "test",
          rows: [{ backupId: row.id, scopeDigest, manifestSha256: row.manifestSha256, objectVersionId: store.objects.get(String(row.reference.objectKey))!.version,
            objectBytes: Number(row.reference.byteSize), agent: agentId, sessionId }],
          runs: [{ runId, backupId: row.id, agent: agentId, sessionId, lastEntryAt: "2026-12-21T00:01:00.000Z" }] } });
      expect(result.rows.map(({ code }) => code)).toEqual(["ok"]);
      return readFile(join(outDir, "root", row.id, "session.jsonl"), "utf8");
    };
    /** The record of the stored file's key, and what the file holds once it is decrypted. Spelled out here, apart from the code that reads it. */
    const opened = async () => {
      const { id, reference } = await current();
      const record = JSON.parse(createLocalEncryptedCipher("read").decrypt(reference.material as never)) as Record<"key" | "iv" | "tag", string>
        & { plaintext: { sha256: string; byteSize: number } };
      const decipher = createDecipheriv("aes-256-gcm", Buffer.from(record.key, "base64"), Buffer.from(record.iv, "base64"));
      decipher.setAAD(Buffer.from(JSON.stringify([...reference.schema === V2 ? [V2, "zstd"] : [V1], companyId, scopeDigest, id])));
      decipher.setAuthTag(Buffer.from(record.tag, "base64"));
      return { record, bytes: Buffer.concat([decipher.update(store.objects.get(String(reference.objectKey))!.bytes), decipher.final()]) };
    };
    /** A save that must not take the last one's place. It sends nothing unless it says so, and leaves no file behind. */
    const refused = async (attempt: () => Promise<unknown>, reason: RegExp, sends = false) => {
      const last = await current(), before = await rows(), asked = store.log.length;
      await expect(attempt()).rejects.toThrow(reason);
      expect(await readdir(scratch)).toEqual([]);
      expect((await current()).id).toBe(last.id);
      if (!sends) {
        expect(store.log.slice(asked)).toEqual([]);
        expect(await rows()).toHaveLength(before.length);
      }
      expect((await restored()).manifest).toBe(last.manifestSha256);
    };
    return { db, root, storage, store, companyId, scopeDigest, session, save, current, rows, restored, exported, opened, refused };
  }

  it("is smaller in the store when it is on, and today's form without it. Both come back whole", async () => {
    const f = await fixture(), before = packings();
    for (const off of ["", "none"]) {
      const { reference } = await f.save(off), { record, bytes } = await f.opened();
      expect(reference.schema).toBe(V1);
      // Exactly what a server from before this setting writes and reads. Later additions (the store's own sum) are made in the row, not in the file.
      expect(Object.keys(reference).filter(name => name !== "storeCheck").sort()).toEqual(["byteSize", "companyId", "id", "manifestSha256", "material", "objectKey",
        "schema", "scopeDigest", "sha256"]);
      expect(Object.keys(record)).toEqual(["schema", "companyId", "scopeDigest", "id", "key", "iv", "tag", "plaintext"]);
      // The file is the tar archive itself: its first member's name stands at its beginning.
      expect(bytes.subarray(0, 13).toString()).toBe("manifest.json");
      expect({ sha256: sha(bytes), byteSize: bytes.length }).toEqual(record.plaintext);
      await f.restored();
      expect(await f.exported()).toBe(f.session);
    }
    expect(packings()).toBe(before);

    const plain = await f.current(), packed = await f.save("zstd");
    expect(packed.reference).toMatchObject({ schema: V2, encoding: "zstd", plaintextBytes: plain.reference.byteSize });
    expect(Number(packed.reference.byteSize)).toBeLessThan(Number(plain.reference.byteSize) / 4);
    expect(await verifyDurableNativeHarnessBackup({ ...f, manifestSha256: packed.manifestSha256 })).toBe(true);
    await f.restored();
    expect(await f.exported()).toBe(f.session);

    // Reading does not depend on the setting, and the next save is plain again.
    vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", "none");
    await f.restored();
    expect((await f.save("none")).reference.schema).toBe(V1);
    expect((await f.rows()).map(row => row.status).sort()).toEqual(["current", "superseded", "superseded", "superseded"]);
  }, 60_000);

  it("is one zstd frame with a checksum of its own, which needs no dictionary", async () => {
    const f = await fixture();
    await f.save("zstd");
    const { record, bytes } = await f.opened();
    // RFC 8878, 3.1.1: the magic number, then the descriptor. Bit 2 is the content checksum, bits 0 and 1 the dictionary id.
    expect(bytes.readUInt32LE(0)).toBe(0xfd2fb528);
    expect(bytes[4]! & 0b111).toBe(0b100);
    const archive = zstdDecompressSync(bytes);
    expect({ sha256: sha(archive), byteSize: archive.length }).toEqual(record.plaintext);
  }, 60_000);

  it("goes up in today's form, at its old size, when packing does not make it smaller", async () => {
    const f = await fixture(), bytes = randomBytes(64 * 1024 * 1024);
    // Nothing but random bytes: the frame would be larger than the archive.
    await rm(join(f.root, "runner"), { recursive: true });
    await mkdir(join(f.root, "runner"));
    const plain = await f.save("none", { bytes }), before = packings(), asked = await f.save("zstd", { bytes });
    expect(packings()).toBe(before + 1);
    expect(asked.reference).toMatchObject({ schema: V1, byteSize: plain.reference.byteSize });
    expect(Object.keys(asked.reference).sort()).toEqual(Object.keys(plain.reference).sort());
    const backupRoot = join(environment.current.runtimeRoot, randomUUID(), "failover-backups");
    expect(await restoreDurableNativeHarnessBackup({ ...f, backupRoot })).toBe(true);
    expect((await readFile(join(backupRoot, "current", "runner", "blob.bin"))).equals(bytes)).toBe(true);
  }, 60_000);

  it.each(["a wrong byte", "its end is missing", "whole, but of other bytes"] as const)("is refused before its upload when it was packed wrongly: %s", async fault => {
    const f = await fixture(), asked = halfEmpty(3 * 1024 * 1024);
    for (const good of ["none", "zstd"]) {
      await f.save(good);
      // The damage is done before the encryption: the file decrypts, and does not unpack to what was saved.
      Atomics.store(worker, 0, FAULTS.indexOf(fault satisfies Fault));
      await f.refused(() => f.save("zstd", { bytes: asked }), /^file_crypto_packed_copy_mismatch$/);
      Atomics.store(worker, 0, 0);
    }
    expect((await f.save("zstd", { bytes: asked })).reference.schema).toBe(V2);
    expect((await f.restored()).blob?.equals(asked)).toBe(true);
  }, 60_000);

  // Over 16 MiB an upload goes in parts.
  it.each([["whole", 3], ["in parts", 40]])("is refused when the sealed file changes between its check and its upload: %s", async (_how, megabytes) => {
    const f = await fixture();
    await f.save("zstd");
    const changing: StorageService = { ...f.storage, async putFile(input) {
      const file = (input as { sourceFile: string }).sourceFile;
      await writeFile(file, flipped(await readFile(file)));
      return f.storage.putFile(input);
    } };
    await f.refused(() => f.save("zstd", { bytes: halfEmpty(megabytes * 1024 * 1024), storage: changing }),
      /BadDigest|changed before it was sent|native_harness_storage_hash_mismatch/, true);
  }, 60_000);

  it.each([["while it is packed", 1], ["while the packed file is checked", 2]] as const)("leaves the last save and no file when it is stopped %s", async (_when, at) => {
    const f = await fixture();
    await f.save("zstd");
    const stop = new AbortController(), now = begun(at).then(() => stop.abort(new Error("stopped by a person")));
    await f.refused(() => f.save("zstd", { bytes: halfEmpty(64 * 1024 * 1024), signal: stop.signal }), /^The operation was aborted$/);
    await now;
  }, 60_000);

  it("leaves the last save and no file when the disk is full while it is packed", async () => {
    const f = await fixture();
    await f.save("zstd");
    const before = packings();
    Atomics.store(worker, 0, FAULTS.indexOf("no room on the disk"));
    await f.refused(() => f.save("zstd", { bytes: halfEmpty(3 * 1024 * 1024) }), /ENOSPC/);
    expect(packings()).toBe(before + 1);
    Atomics.store(worker, 0, 0);
    expect((await f.save("zstd")).reference.schema).toBe(V2);
  }, 60_000);

  it("closes each of its files once when it is stopped", async () => {
    const root = await mkdtemp(join(environment.current.runtimeRoot, "stop-"));
    await writeFile(join(root, "source"), halfEmpty(32 * 1024 * 1024));
    // Node reports a descriptor that is closed twice on the standard error of the process that did it.
    const { stdout, stderr } = await promisify(execFile)(process.execPath, ["--import", import.meta.resolve("tsx"), "--input-type=module", "-e", `
      import { watch } from "node:fs";
      import { encryptFileOffThread } from ${JSON.stringify(fileURLToPath(new URL("../../storage/file-crypto-pool.ts", import.meta.url)))};
      const outcomes = [];
      for (const name of ["one", "two", "three", "four"]) {
        const stop = new AbortController(), watcher = watch(".", (_event, file) => { if (file === name) stop.abort(); });
        await encryptFileOffThread({ source: "source", target: name, compress: "zstd", detachTag: true, prefix: new Uint8Array(),
          key: new Uint8Array(32), iv: new Uint8Array(12), aad: new Uint8Array(1) }, stop.signal)
          .then(() => outcomes.push("finished"), error => outcomes.push(error.name));
        watcher.close();
      }
      console.log(JSON.stringify(outcomes));`], { cwd: root, env: { PATH: process.env.PATH, HOME: root } });
    expect(JSON.parse(stdout)).toEqual(["AbortError", "AbortError", "AbortError", "AbortError"]);
    expect(stderr).toBe("");
  }, 60_000);

  it("is refused under a value that is not one, and the server does not start with it", async () => {
    const f = await fixture();
    await f.save("zstd");
    const said = 'PAPERCLIP_HARNESS_BACKUP_ENCODING must be "none" or "zstd"';
    await f.refused(() => f.save("gzip"), new RegExp(said));
    const home = await mkdtemp(join(environment.current.runtimeRoot, "home-"));
    const started = await promisify(execFile)(process.execPath, ["--import", import.meta.resolve("tsx"), fileURLToPath(new URL("../../index.ts", import.meta.url))], {
      cwd: fileURLToPath(new URL("../../..", import.meta.url)), timeout: 100_000,
      env: { PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, PAPERCLIP_HARNESS_BACKUP_ENCODING: "gzip", DO_NOT_TRACK: "1" },
    }).then(() => null, (error: { code: unknown; stderr: string }) => error);
    expect(started?.code).toBe(1);
    expect(started?.stderr).toContain(said);
  }, 120_000);
});
