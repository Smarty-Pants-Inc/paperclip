// test-budget:allow-standalone-db: one database for compressed and plain backups of one session, restored and exported.
import { execFile } from "node:child_process";
import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { watch } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { eq } from "drizzle-orm";
import { heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { exportNativeHarnessPiSessions } from "./native-harness-session-export.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";
const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");

describeEmbeddedPostgres("compressed native harness backups", () => {
  const environment = nativeRestartFixture();
  afterEach(() => vi.unstubAllEnvs());

  async function fixture() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, agentId, successor } = environment.current;
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const disk = createLocalDiskStorageProvider(join(runtimeRoot, "objects"));
    // The export pins an object version. The local store has none, so it names one here.
    const storage = createStorageService({ ...disk, getObject: async ({ versionId, ...input }) => ({ ...await disk.getObject(input), versionId }) });
    const normalizedSessionId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId }).where(eq(heartbeatRuns.id, runId));
    const root = join(runtimeRoot, randomUUID()), member = join("runner", "pi-sessions", sha(normalizedSessionId), "session.jsonl");
    await mkdir(join(root, "runner", "pi-sessions", sha(normalizedSessionId)), { recursive: true });
    const line = (entry: object) => `${JSON.stringify(entry)}\n`;
    let session = line({ type: "session", id: sessionId, timestamp: "2026-12-21T00:00:00.000Z" });
    for (let turn = 0; turn < 400; turn++) {
      session += line({ type: "message", timestamp: "2026-12-21T00:01:00.000Z", turn, text: "The same words come back in every turn of a session." });
    }
    await writeFile(join(root, member), session, { mode: 0o600 });
    await writeFile(join(root, "runner", "tool.sh"), "#!/bin/sh\n"); await chmod(join(root, "runner", "tool.sh"), 0o750);
    const scopeDigest = sha(randomUUID());
    const save = async (encoding: "none" | "zstd" | "gzip", signal?: AbortSignal) => {
      vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", encoding);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId,
        runnerInstanceId, providerKind: "pi_rpc", driverKind: "pi_rpc", revision: randomUUID(),
        providerSessionIdentity: { providerSessionId: sessionId, providerBackendSessionId: sessionId } }));
      await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest, signal });
      return current();
    };
    const current = async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest)))
      .find(row => row.status === "current")!;
    const restore = async () => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      let sizes: { byteSize: number; archiveBytes: number } | undefined;
      const restored = await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot,
        onRestored: ({ byteSize, archiveBytes }) => { sizes = { byteSize, archiveBytes }; } });
      return { backupRoot, restored, sizes };
    };
    const restoresWhole = async () => {
      const { backupRoot, restored, sizes } = await restore(), { reference } = await current();
      expect(restored).toBe(true);
      expect(sizes).toEqual({ byteSize: reference.byteSize, archiveBytes: reference.plaintextBytes ?? reference.byteSize });
      for (const file of [member, "manifest.json", join("runner", "tool.sh")]) {
        expect((await readFile(join(backupRoot, "current", file))).equals(await readFile(join(root, file)))).toBe(true);
      }
      expect((await stat(join(backupRoot, "current", "runner", "tool.sh"))).mode & 0o777).toBe(0o750);
    };
    const refuses = async (reason: string) => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      await expect(restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot })).rejects.toThrow(reason);
      await expect(stat(join(backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
    };
    const exported = async () => {
      const row = await current(), outDir = await realpath(await mkdtemp(join(runtimeRoot, "export-")));
      const result = await exportNativeHarnessPiSessions({ db, storage, cipher: createLocalEncryptedCipher("read") as never, outDir,
        requestSha256: sha("request"), signal: AbortSignal.timeout(20_000), downloadIdleTimeoutMs: 10_000, rowMaxMs: 20_000,
        request: { v: 1, schema: "paperclip.native-harness-session-export-request.v1", company: companyId, accessRef: "test",
          rows: [{ backupId: row.id, scopeDigest, manifestSha256: row.manifestSha256, objectVersionId: "v1",
            objectBytes: row.reference.byteSize as number, agent: agentId, sessionId }],
          runs: [{ runId, backupId: row.id, agent: agentId, sessionId, lastEntryAt: "2026-12-21T00:01:00.000Z" }] } });
      return { code: result.rows[0]!.code, coverage: result.coverage[0]!.status,
        session: result.rows[0]!.code === "ok" ? await readFile(join(outDir, "root", row.id, "session.jsonl"), "utf8") : null };
    };
    return { db, storage, companyId, scopeDigest, root, runtimeRoot, restore, member, session, save, current, restoresWhole, refuses, exported };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;
  const setReference = (f: Fixture, id: string, reference: Record<string, unknown>) =>
    f.db.update(nativeHarnessBackups).set({ reference }).where(eq(nativeHarnessBackups.id, id));

  /** Replace the current object by one sealed under the real master key, with contents a writer would never make. */
  async function reseal(f: Fixture, stored: Buffer, plaintext: { sha256: string; byteSize: number }) {
    const row = await f.current(), key = randomBytes(32), iv = randomBytes(12);
    const binding = { companyId: f.companyId, scopeDigest: f.scopeDigest, id: row.id }, format = { schema: V2, encoding: "zstd" };
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(Buffer.from(JSON.stringify([V2, "zstd", f.companyId, f.scopeDigest, row.id])));
    const object = Buffer.concat([cipher.update(stored), cipher.final()]);
    await f.storage.deleteObject(f.companyId, row.reference.objectKey as string);
    await f.storage.putFile({ companyId: f.companyId, namespace: "native-harness-backups", objectKey: row.reference.objectKey as string,
      originalFilename: null, contentType: "application/octet-stream", body: object });
    await setReference(f, row.id, { ...row.reference, ...format, sha256: sha(object), byteSize: object.length, plaintextBytes: plaintext.byteSize,
      material: createLocalEncryptedCipher("write").encrypt(JSON.stringify({ ...format, ...binding, key: key.toString("base64"),
        iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"), plaintext })) });
  }

  it("stores a fraction of the bytes when it is on, and restores and exports both forms alike", async () => {
    const f = await fixture();
    const plain = await f.save("none");
    expect(plain.reference).toMatchObject({ schema: V1 });
    // Exactly what the previous release writes and reads.
    expect(Object.keys(plain.reference).sort()).toEqual(["byteSize", "companyId", "id", "manifestSha256", "material", "objectKey", "schema",
      "scopeDigest", "sha256"]);
    await f.restoresWhole();
    expect(await f.exported()).toEqual({ code: "ok", coverage: "covered", session: f.session });

    const packed = await f.save("zstd");
    expect(packed.reference).toMatchObject({ schema: V2, encoding: "zstd", plaintextBytes: plain.reference.byteSize });
    expect(packed.reference.byteSize as number).toBeLessThan((plain.reference.byteSize as number) / 4);
    expect(await verifyDurableNativeHarnessBackup({ ...f, manifestSha256: packed.manifestSha256 })).toBe(true);
    await f.restoresWhole();
    expect(await f.exported()).toEqual({ code: "ok", coverage: "covered", session: f.session });

    // Reading does not depend on the setting: off again, the compressed backup still restores, and the next save is plain.
    vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", "none");
    await f.restoresWhole();
    expect((await f.save("none")).reference.schema).toBe(V1);
    expect((await f.save("zstd")).reference.schema).toBe(V2);
    await f.restoresWhole();
  });

  it("stores one plain zstd frame that carries its own checksum and needs no dictionary", async () => {
    const f = await fixture(), row = await f.save("zstd"), chunks: Buffer[] = [];
    for await (const chunk of (await f.storage.getObject(f.companyId, row.reference.objectKey as string)).stream) chunks.push(chunk as Buffer);
    const wrapped = JSON.parse(createLocalEncryptedCipher("read").decrypt(row.reference.material as never)) as Record<"key" | "iv" | "tag", string>
      & { plaintext: { sha256: string; byteSize: number } };
    const decipher = createDecipheriv("aes-256-gcm", Buffer.from(wrapped.key, "base64"), Buffer.from(wrapped.iv, "base64"));
    decipher.setAAD(Buffer.from(JSON.stringify([V2, "zstd", f.companyId, f.scopeDigest, row.id]))); decipher.setAuthTag(Buffer.from(wrapped.tag, "base64"));
    const frame = Buffer.concat([decipher.update(Buffer.concat(chunks)), decipher.final()]);
    // RFC 8878, 3.1.1: the magic number, then the descriptor. Bit 2 is the content checksum, bits 0 and 1 the dictionary id.
    expect(frame.readUInt32LE(0)).toBe(0xfd2fb528);
    expect(frame[4]! & 0b111).toBe(0b100);
    const archive = zstdDecompressSync(frame);
    expect({ sha256: sha(archive), byteSize: archive.length }).toEqual(wrapped.plaintext);
  });

  it("refuses by name a row whose format does not match its object, and a damaged object", async () => {
    const f = await fixture(), row = await f.save("zstd"), good = row.reference;
    const { encoding: _encoding, plaintextBytes: _plaintextBytes, ...bare } = good;
    for (const [reference, reason] of [
      [{ ...bare, schema: V1 }, "binding_mismatch"],
      [{ ...good, schema: V1 }, "reference_invalid"],
      [{ ...good, encoding: "gzip" }, "reference_invalid"],
      [{ ...good, plaintextBytes: undefined }, "reference_invalid"],
      [{ ...good, plaintextBytes: (good.plaintextBytes as number) + 1 }, "binding_mismatch"],
    ] as const) {
      await setReference(f, row.id, reference);
      await f.refuses(`native_harness_storage_${reason}`);
    }
    await setReference(f, row.id, good);
    await f.restoresWhole();
    const object = await f.storage.getObject(f.companyId, good.objectKey as string), chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(chunk as Buffer);
    const bytes = Buffer.concat(chunks); bytes[bytes.length >> 1] ^= 1;
    await f.storage.putFile({ companyId: f.companyId, namespace: "native-harness-backups", objectKey: good.objectKey as string,
      originalFilename: null, contentType: "application/octet-stream", body: bytes });
    await f.refuses("native_harness_storage_hash_mismatch");
  });

  it("stops at the recorded size, and names bytes that do not decompress", async () => {
    const f = await fixture();
    await f.save("zstd");
    const huge = Buffer.alloc(32 * 1024 * 1024);
    for (const [stored, plaintext] of [
      [zstdCompressSync(huge), { sha256: sha(huge), byteSize: 1024 }],
      [zstdCompressSync(huge.subarray(0, 512)), { sha256: sha(huge.subarray(0, 1024)), byteSize: 1024 }],
      [randomBytes(1024), { sha256: sha("other"), byteSize: 1024 }],
      [zstdCompressSync(huge).subarray(0, 100), { sha256: sha(huge), byteSize: huge.length }],
    ] as const) {
      await reseal(f, Buffer.from(stored), plaintext);
      await f.refuses("native_harness_storage_plaintext_mismatch");
      expect((await f.exported()).code).toBe("export_plaintext_mismatch");
    }
  });

  it("refuses a save under an unknown setting, and keeps the last backup", async () => {
    const f = await fixture(), row = await f.save("zstd");
    await expect(f.save("gzip")).rejects.toThrow('PAPERCLIP_HARNESS_BACKUP_ENCODING must be "none" or "zstd"');
    expect((await f.current()).id).toBe(row.id);
    expect(await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest))).toHaveLength(1);
  });

  it("stores a backup that compression does not make smaller in the old form, at its old size", async () => {
    const f = await fixture(), blob = join("runner", "blob.bin"), content = randomBytes(64 * 1024 * 1024);
    await rm(join(f.root, "runner"), { recursive: true });
    await mkdir(join(f.root, "runner")); await writeFile(join(f.root, blob), content);
    const plain = await f.save("none"), asked = await f.save("zstd");
    expect(Object.keys(asked.reference).sort()).toEqual(Object.keys(plain.reference).sort());
    expect(asked.reference).toMatchObject({ schema: V1, byteSize: plain.reference.byteSize });
    const { backupRoot, restored } = await f.restore();
    expect(restored).toBe(true);
    expect(sha(await readFile(join(backupRoot, "current", blob)))).toBe(sha(content));
  });

  it("keeps the last backup when a save is stopped while it compresses", async () => {
    const f = await fixture(), row = await f.save("zstd"), scratch = await mkdtemp(join(f.runtimeRoot, "scratch-"));
    await writeFile(join(f.root, "runner", "blob.bin"), randomBytes(64 * 1024 * 1024));
    vi.stubEnv("TMPDIR", scratch);
    const stop = new AbortController(), watcher = watch(scratch, { recursive: true }, (_event, name) => {
      if (name?.endsWith("encrypted")) stop.abort(new Error("stopped by the test"));
    });
    try { await expect(f.save("zstd", stop.signal)).rejects.toThrow(/aborted|stopped by the test/); }
    finally { watcher.close(); }
    expect(stop.signal.aborted).toBe(true);
    expect((await f.current()).id).toBe(row.id);
    await rm(join(f.root, "runner", "blob.bin"));
    expect((await f.restore()).restored).toBe(true);
  });

  it("closes each file once when compression is stopped", async () => {
    const root = await mkdtemp(join((await fixture()).runtimeRoot, "stop-"));
    await writeFile(join(root, "source"), randomBytes(32 * 1024 * 1024));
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
  });
});
