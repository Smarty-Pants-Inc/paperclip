// test-budget:allow-standalone-db: one database for a compressed backup that a later server wrote, and for this server's own.
import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readFile, readdir, realpath, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { agents, companies, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
// Written by the server that compresses, at 3e91a704c4968cfd104282576caf446a14da2c58: one row, its run and its stored object, unchanged.
import saved from "../../__tests__/fixtures/compressed-session-backup.fork.json" with { type: "json" };
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { exportNativeHarnessPiSessions } from "./native-harness-session-export.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";
const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const sealed = Buffer.from(saved.object, "base64");
type Reference = Record<string, unknown>;
type KeyRecord = { key: string; iv: string; tag: string; encoding?: string; plaintext: { sha256: string; byteSize: number } };

describeEmbeddedPostgres("compressed session backups from a later server", () => {
  const environment = nativeRestartFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", sha("compressed session backup fixture")); });
  afterEach(() => vi.unstubAllEnvs());

  async function store() {
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, agentId, successor } = environment.current;
    const disk = createLocalDiskStorageProvider(join(runtimeRoot, randomUUID(), "objects"));
    // The export pins an object version. The local store has none, so it names one here.
    const storage = createStorageService({ ...disk, getObject: async ({ versionId, ...input }) => ({ ...await disk.getObject(input), versionId }) });
    const restore = async (scope: { companyId: string; scopeDigest: string }) => {
      const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups");
      let sizes: { byteSize: number; archiveBytes: number } | undefined;
      const restored = await restoreDurableNativeHarnessBackup({ db, storage, ...scope, backupRoot,
        onRestored: ({ byteSize, archiveBytes }) => { sizes = { byteSize, archiveBytes }; } })
        .catch(async error => {
          await expect(stat(join(backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
          throw error;
        });
      return { current: join(backupRoot, "current"), restored, sizes };
    };
    const exported = async (row: { id: string; companyId: string; scopeDigest: string; manifestSha256: string; reference: Reference },
      run: { runId: string; agent: string; sessionId: string }) => {
      const outDir = await realpath(await mkdtemp(join(runtimeRoot, "export-")));
      const result = await exportNativeHarnessPiSessions({ db, storage, cipher: createLocalEncryptedCipher("read") as never, outDir,
        requestSha256: sha("request"), signal: AbortSignal.timeout(20_000), downloadIdleTimeoutMs: 10_000, rowMaxMs: 20_000,
        request: { v: 1, schema: "paperclip.native-harness-session-export-request.v1", company: row.companyId, accessRef: "test",
          rows: [{ backupId: row.id, scopeDigest: row.scopeDigest, manifestSha256: row.manifestSha256, objectVersionId: "v1",
            objectBytes: row.reference.byteSize as number, agent: run.agent, sessionId: run.sessionId }],
          runs: [{ runId: run.runId, backupId: row.id, agent: run.agent, sessionId: run.sessionId, lastEntryAt: "2026-12-21T00:01:00.000Z" }] } });
      const files = (await readdir(outDir, { recursive: true })).filter(file => file.endsWith("session.jsonl"));
      return { code: result.rows[0]!.code, coverage: result.coverage[0]!.status,
        sessions: await Promise.all(files.map(async file => sha(await readFile(join(outDir, file))))) };
    };
    return { db, runId, issueId, runtimeRoot, companyId, agentId, successor, storage, restore, exported };
  }

  /** The other server's row, run and object, in this server's database and store. */
  async function received() {
    const s = await store(), agent = randomUUID(), { row } = saved, companyId = row.companyId;
    await s.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, row.id));
    await s.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, row.runId));
    await s.db.insert(companies).values({ id: companyId, name: "Saved elsewhere", issuePrefix: "SVE" }).onConflictDoNothing();
    await s.db.insert(agents).values({ id: agent, companyId, name: "Saved elsewhere", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await s.db.insert(heartbeatRuns).values({ id: row.runId, companyId, agentId: agent, status: "succeeded", runtimeMode: "native",
      nativeIssueId: row.issueId, invocationSource: "assignment", ...saved.run });
    await s.db.insert(nativeHarnessBackups).values({ ...row, status: "current" });
    const put = async (body: Buffer) => {
      await s.storage.deleteObject(companyId, row.reference.objectKey);
      await s.storage.putFile({ companyId, namespace: "native-harness-backups", objectKey: row.reference.objectKey, originalFilename: null,
        contentType: "application/octet-stream", body });
    };
    await put(sealed);
    const set = async (reference: Reference, body = sealed) => {
      await s.db.update(nativeHarnessBackups).set({ reference }).where(eq(nativeHarnessBackups.id, row.id));
      await put(body);
      return { restore: () => s.restore(row),
        exported: () => s.exported({ ...row, reference }, { runId: row.runId, agent, sessionId: saved.sessionId }) };
    };
    return { ...s, set };
  }

  const unwrapped = () => JSON.parse(createLocalEncryptedCipher("read").decrypt(saved.row.reference.material as never)) as KeyRecord;
  /** The saved reference with its key record changed, wrapped again under the same master key. */
  const rewrapped = (change: (record: KeyRecord) => void, reference: Reference = {}) => {
    const record = unwrapped(); change(record);
    return { ...saved.row.reference, ...reference, material: createLocalEncryptedCipher("write").encrypt(JSON.stringify(record)) };
  };

  it("restores and exports the whole session", async () => {
    const f = await received(), { reference } = saved.row;
    expect(reference).toMatchObject({ schema: V2, encoding: "zstd" });
    expect(reference.byteSize).toBeLessThan(reference.plaintextBytes / 4);
    expect(await verifyDurableNativeHarnessBackup({ ...f, ...saved.row })).toBe(true);
    const { restore, exported } = await f.set(reference), { current, restored, sizes } = await restore();
    expect(restored).toBe(true);
    expect(sizes).toEqual({ byteSize: sealed.length, archiveBytes: reference.plaintextBytes });
    const member = join("runner", "pi-sessions", sha(saved.run.nativeSessionId), "session.jsonl");
    expect(sha(await readFile(join(current, member)))).toBe(saved.sessionSha256);
    expect(`sha256:${sha(await readFile(join(current, "manifest.json")))}`).toBe(saved.row.manifestSha256);
    expect(await readFile(join(current, "runner", "tool.sh"), "utf8")).toBe("#!/bin/sh\n");
    expect((await stat(join(current, "runner", "tool.sh"))).mode & 0o777).toBe(0o750);
    expect(await exported()).toEqual({ code: "ok", coverage: "covered", sessions: [saved.sessionSha256] });
  });

  it("refuses by name a backup whose format, key record or bytes are not what was saved, and publishes nothing", async () => {
    const f = await received(), good: Reference = saved.row.reference, size = saved.row.reference.plaintextBytes;
    const { encoding: _encoding, plaintextBytes: _plaintextBytes, ...bare } = good;
    const damaged = Buffer.from(sealed); damaged[damaged.length >> 1]! ^= 1;
    // Only here the test seals bytes itself: the saved frame without its end, which no server writes.
    const record = unwrapped(), key = Buffer.from(record.key, "base64"), iv = randomBytes(12);
    const aad = Buffer.from(JSON.stringify([V2, "zstd", saved.row.companyId, saved.row.scopeDigest, saved.row.id]));
    const opened = createDecipheriv("aes-256-gcm", key, Buffer.from(record.iv, "base64"));
    opened.setAAD(aad); opened.setAuthTag(Buffer.from(record.tag, "base64"));
    const frame = Buffer.concat([opened.update(sealed), opened.final()]), cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(aad);
    const cut = Buffer.concat([cipher.update(frame.subarray(0, -100)), cipher.final()]);
    for (const [name, reference, body, restoreReason, exportCode] of [
      ["a compressed backup marked as the old form", { ...bare, schema: V1 }, sealed, "native_harness_storage_binding_mismatch", "export_binding_mismatch"],
      ["the old form with the new fields", { ...good, schema: V1 }, sealed, "native_harness_storage_reference_invalid", "export_reference_invalid"],
      ["an unknown schema", { ...good, schema: "paperclip.native-harness-object.v3" }, sealed, "native_harness_storage_reference_invalid", "export_reference_invalid"],
      ["an unknown encoding", { ...good, encoding: "gzip" }, sealed, "native_harness_storage_reference_invalid", "export_reference_invalid"],
      ["no archive size", { ...bare, encoding: "zstd" }, sealed, "native_harness_storage_reference_invalid", "export_reference_invalid"],
      ["another archive size than the key record", { ...good, plaintextBytes: size + 1 }, sealed, "native_harness_storage_binding_mismatch", "export_binding_mismatch"],
      ["another encoding in the key record", rewrapped(r => { r.encoding = "gzip"; }), sealed, "native_harness_storage_binding_mismatch", "export_binding_mismatch"],
      ["a damaged object", good, damaged, "native_harness_storage_hash_mismatch", "export_object_hash_mismatch"],
      ["an object without its end", good, sealed.subarray(0, -1), "native_harness_storage_hash_mismatch", "export_object_size_mismatch"],
      ["an object with bytes added", good, Buffer.concat([sealed, Buffer.alloc(1)]), "native_harness_storage_size_mismatch", "export_object_size_mismatch"],
      ["a wrong tag", rewrapped(r => { r.tag = randomBytes(16).toString("base64"); }), sealed, "unable to authenticate data", "export_decrypt_failed"],
      ["an archive larger than recorded", rewrapped(r => { r.plaintext.byteSize = 1024; }, { plaintextBytes: 1024 }), sealed,
        "native_harness_storage_plaintext_mismatch", "export_plaintext_mismatch"],
      ["an archive smaller than recorded", rewrapped(r => { r.plaintext.byteSize = size + 1; }, { plaintextBytes: size + 1 }), sealed,
        "native_harness_storage_plaintext_mismatch", "export_plaintext_mismatch"],
      ["another archive", rewrapped(r => { r.plaintext.sha256 = sha("another"); }), sealed, "native_harness_storage_plaintext_mismatch", "export_plaintext_mismatch"],
      ["a frame without its end", rewrapped(r => { r.iv = iv.toString("base64"); r.tag = cipher.getAuthTag().toString("base64"); },
        { sha256: sha(cut), byteSize: cut.length }), cut, "native_harness_storage_plaintext_mismatch", "export_plaintext_mismatch"],
    ] as [string, Reference, Buffer, string, string][]) {
      const { restore, exported } = await f.set(reference, body);
      await expect(restore(), name).rejects.toThrow(restoreReason);
      expect(await exported(), name).toEqual({ code: exportCode, coverage: "unknown", sessions: [] });
    }
    // The same row and object, put back as they were, still open.
    expect((await (await f.set(good)).restore()).restored).toBe(true);
  });

  it("still saves in the form that every server reads, and restores and exports it", async () => {
    const s = await store(), normalizedSessionId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await s.db.update(nativeRunFinalizations).set({ controllerBootId: s.successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, s.runId));
    await s.db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId }).where(eq(heartbeatRuns.id, s.runId));
    const root = join(s.runtimeRoot, randomUUID()), folder = join("runner", "pi-sessions", sha(normalizedSessionId));
    await mkdir(join(root, folder), { recursive: true });
    const session = `${JSON.stringify({ type: "session", id: sessionId, timestamp: "2026-12-21T00:00:00.000Z" })}\n`
      + `${JSON.stringify({ type: "message", timestamp: "2026-12-21T00:01:00.000Z", text: "kept ".repeat(50_000) })}\n`;
    await writeFile(join(root, folder, "session.jsonl"), session, { mode: 0o600 });
    await writeFile(join(root, "runner", "tool.sh"), "#!/bin/sh\n"); await chmod(join(root, "runner", "tool.sh"), 0o750);
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId, runnerInstanceId,
      providerKind: "pi_rpc", driverKind: "pi_rpc", providerSessionIdentity: { providerSessionId: sessionId, providerBackendSessionId: sessionId } }));
    const scopeDigest = sha(randomUUID());
    await persistNativeHarnessBackup({ db: s.db, storage: s.storage, root, scopeDigest,
      owner: await nativeHarnessBackupOwner(s.db, { companyId: s.companyId, issueId: s.issueId, runId: s.runId, bootId: s.successor.bootId }) });
    const [row] = await s.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    expect(row!.reference.schema).toBe(V1);
    expect(Object.keys(row!.reference).sort()).toEqual(["byteSize", "companyId", "id", "manifestSha256", "material", "objectKey", "schema",
      "scopeDigest", "sha256"]);
    const { current, restored, sizes } = await s.restore({ companyId: s.companyId, scopeDigest });
    expect(restored).toBe(true);
    expect(sizes?.byteSize).toBe(row!.reference.byteSize);
    expect(await readFile(join(current, folder, "session.jsonl"), "utf8")).toBe(session);
    expect((await stat(join(current, "runner", "tool.sh"))).mode & 0o777).toBe(0o750);
    expect(await s.exported(row!, { runId: s.runId, agent: s.agentId, sessionId })).toEqual({ code: "ok", coverage: "covered", sessions: [sha(session)] });
  });
});
