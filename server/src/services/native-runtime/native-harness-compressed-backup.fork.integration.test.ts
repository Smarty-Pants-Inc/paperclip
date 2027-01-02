import { createCipheriv, createDecipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { statSync, watch } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, readdir, readlink, stat, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
// A row, its run and its object from the compressing server at 3e91a704c4968cfd104282576caf446a14da2c58.
import saved from "../../__tests__/fixtures/compressed-session-backup.fork.json" with { type: "json" };
import { CHECKED_BUCKET, CheckedObjectStore } from "../../__tests__/helpers/checked-object-store.fork.js";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { readBrokenOffTurn } from "./broken-off-turn.fork.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup,
  verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { exportNativeHarnessPiSessions } from "./native-harness-session-export.js";

// zlib asks the system for the decoder's memory. A full machine is the one thing here that a test can't bring about.
const memory = vi.hoisted(() => ({ full: false }));
vi.mock("node:zlib", async original => {
  const zlib = await original<typeof import("node:zlib")>();
  return { ...zlib, createZstdDecompress: (...options: Parameters<typeof zlib.createZstdDecompress>) => {
    if (memory.full) throw Object.assign(new Error("Initialization failed"), { code: "ERR_ZLIB_INITIALIZATION_FAILED" });
    return zlib.createZstdDecompress(...options);
  } };
});

const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";
const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const sealed = Buffer.from(saved.object, "base64");
const { row } = saved, { companyId, scopeDigest, reference: good } = row;
const { encoding, plaintextBytes: size, ...bare } = good;
const member = join("runner", "pi-sessions", sha(saved.run.nativeSessionId), "session.jsonl");
const disk = (root: string) => createStorageService(createLocalDiskStorageProvider(join(root, "objects")));

type Reference = Record<string, unknown>;
type KeyRecord = { key: string; iv: string; tag: string; encoding: string; plaintext: { sha256: string; byteSize: number } };
const unwrapped = (): KeyRecord => JSON.parse(createLocalEncryptedCipher("read").decrypt(good.material));
function rewrapped(change: (record: KeyRecord) => void, fields: Reference = {}) {
  const record = unwrapped();
  change(record);
  return { ...good, ...fields, material: createLocalEncryptedCipher("write").encrypt(JSON.stringify(record)) };
}

// Keep the receipt and tag valid so that the incomplete frame reaches the decoder.
function truncatedFrame() {
  const record = unwrapped(), key = Buffer.from(record.key, "base64"), iv = randomBytes(12);
  const aad = Buffer.from(JSON.stringify([V2, encoding, companyId, scopeDigest, row.id]));
  const opened = createDecipheriv("aes-256-gcm", key, Buffer.from(record.iv, "base64"));
  opened.setAAD(aad);
  opened.setAuthTag(Buffer.from(record.tag, "base64"));
  const frame = Buffer.concat([opened.update(sealed), opened.final()]);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(aad);
  const body = Buffer.concat([cipher.update(frame.subarray(0, -100)), cipher.final()]);
  const reference = rewrapped(r => {
    r.iv = iv.toString("base64");
    r.tag = cipher.getAuthTag().toString("base64");
  }, { sha256: sha(body), byteSize: body.length });
  return { reference, body };
}

const damaged = Buffer.from(sealed);
damaged[damaged.length >> 1]! ^= 1;
const invalid = "native_harness_storage_reference_invalid";
const binding = "native_harness_storage_binding_mismatch";
const plaintext = "native_harness_storage_plaintext_mismatch";
const refusals: [string, string, () => { reference: Reference; body?: Buffer }][] = [
  ["a compressed backup marked as the old form", binding, () => ({ reference: { ...bare, schema: V1 } })],
  ["the old form with the new fields", invalid, () => ({ reference: { ...good, schema: V1 } })],
  ["an unknown schema", invalid, () => ({ reference: { ...good, schema: "paperclip.native-harness-object.v3" } })],
  ["an unknown encoding", invalid, () => ({ reference: { ...good, encoding: "gzip" } })],
  ["no archive size", invalid, () => ({ reference: { ...bare, encoding } })],
  ["a size unlike the key record", binding, () => ({ reference: { ...good, plaintextBytes: size + 1 } })],
  ["another encoding in the key record", binding, () => ({ reference: rewrapped(r => { r.encoding = "gzip"; }) })],
  ["a damaged object", "native_harness_storage_hash_mismatch", () => ({ reference: good, body: damaged })],
  ["an object without its end", "native_harness_storage_hash_mismatch", () => ({ reference: good, body: sealed.subarray(0, -1) })],
  ["an object with bytes added", "native_harness_storage_size_mismatch", () => ({ reference: good, body: Buffer.concat([sealed, Buffer.alloc(1)]) })],
  ["a wrong tag", "unable to authenticate data", () => ({ reference: rewrapped(r => { r.tag = randomBytes(16).toString("base64"); }) })],
  ["an archive larger than recorded", plaintext, () => ({
    reference: rewrapped(r => { r.plaintext.byteSize = 1024; }, { plaintextBytes: 1024 }),
  })],
  ["an archive smaller than recorded", plaintext, () => ({
    reference: rewrapped(r => { r.plaintext.byteSize = size + 1; }, { plaintextBytes: size + 1 }),
  })],
  ["another archive digest", plaintext, () => ({ reference: rewrapped(r => { r.plaintext.sha256 = sha("another"); }) })],
  ["a frame without its end", plaintext, truncatedFrame],
];

describe("compressed session backups from a later server", () => {
  const environment = nativeRestartFixture();
  const database = () => createDb(environment.current.temporary.connectionString);
  beforeAll(async () => {
    const db = database(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Saved elsewhere", issuePrefix: "SVE" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Saved elsewhere", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(heartbeatRuns).values({ id: row.runId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: row.issueId, invocationSource: "assignment", ...saved.run });
    await db.insert(nativeHarnessBackups).values({ ...row, status: "current" });
  });
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", sha("compressed session backup fixture")); });
  afterEach(() => vi.unstubAllEnvs());

  async function received(reference: Reference = good, body: Buffer = sealed) {
    const db = database(), root = await mkdtemp(join(environment.current.runtimeRoot, "received-"));
    const storage = disk(root), backupRoot = join(root, "backups"), scratch = join(root, "scratch");
    await mkdir(scratch);
    vi.stubEnv("TMPDIR", scratch);
    await db.update(nativeHarnessBackups).set({ reference }).where(eq(nativeHarnessBackups.id, row.id));
    await storage.putFile({ companyId, namespace: "native-harness-backups", objectKey: good.objectKey,
      originalFilename: null, contentType: "application/octet-stream", body });
    return { input: { db, storage, companyId, scopeDigest, backupRoot }, current: join(backupRoot, "current"), scratch };
  }
  /** What was written of the unpacked archive, at any moment. Null: nothing, not even an empty file. */
  async function unpackedWhile(scratch: string, work: () => Promise<unknown>, onBytes?: (bytes: number) => void) {
    let most: number | null = null;
    const watcher = watch(scratch, { recursive: true }, (_event, name) => {
      if (!name || basename(name) !== "archive") return;
      const bytes = statSync(join(scratch, name), { throwIfNoEntry: false })?.size;
      most = Math.max(most ?? 0, bytes ?? 0);
      if (bytes) onBytes?.(bytes);
    });
    try { await work(); await new Promise(resolve => setImmediate(resolve)); } finally { watcher.close(); }
    return most as number | null;
  }

  // Use a different local copy so a successful restore could not pass for preservation.
  async function keepCurrent(current: string, scratch: string) {
    const manifest = Buffer.from(JSON.stringify({ revision: randomUUID() }));
    const session = Buffer.from(`${JSON.stringify({ type: "session", id: randomUUID() })}\n`);
    const folder = join("runner", "pi-sessions", sha(saved.run.nativeSessionId));
    await mkdir(join(current, folder), { recursive: true });
    await writeFile(join(current, "manifest.json"), manifest);
    await writeFile(join(current, member), session);
    return async () => {
      expect(await readdir(scratch)).toEqual([]);
      expect((await readdir(current, { recursive: true })).sort()).toEqual(
        ["manifest.json", "runner", join("runner", "pi-sessions"), folder, member].sort());
      expect(await readFile(join(current, "manifest.json"))).toEqual(manifest);
      expect(await readFile(join(current, member))).toEqual(session);
    };
  }

  it("restores the whole session and distinguishes downloaded bytes from archive bytes", async () => {
    const { input, current, scratch } = await received();
    expect(good).toMatchObject({ schema: V2, encoding: "zstd" });
    expect(good.byteSize).toBeLessThan(size / 4);
    let sizes: { byteSize: number; archiveBytes: number } | undefined;
    expect(await restoreDurableNativeHarnessBackup({ ...input,
      onRestored: ({ byteSize, archiveBytes }) => { sizes = { byteSize, archiveBytes }; } })).toBe(true);
    expect(sizes).toEqual({ byteSize: sealed.length, archiveBytes: size });
    expect(sha(await readFile(join(current, member)))).toBe(saved.sessionSha256);
    expect(`sha256:${sha(await readFile(join(current, "manifest.json")))}`).toBe(row.manifestSha256);
    expect(await readFile(join(current, "runner", "tool.sh"), "utf8")).toBe("#!/bin/sh\n");
    expect((await stat(join(current, "runner", "tool.sh"))).mode & 0o777).toBe(0o750);
    expect(await readdir(scratch)).toEqual([]);
    expect(await verifyDurableNativeHarnessBackup({ ...input, manifestSha256: row.manifestSha256, backupId: row.id })).toBe(true);
  });

  it.each(refusals)("keeps current and clears scratch on refusing %s", async (name, reason, make) => {
    const { reference, body } = make();
    const { input, current, scratch } = await received(reference, body);
    const check = await keepCurrent(current, scratch);
    const most = await unpackedWhile(scratch, () => expect(restoreDurableNativeHarnessBackup(input)).rejects.toThrow(reason));
    // Nothing is unpacked before the tag was checked, and never more than the record names.
    if (name === "a wrong tag") expect(most).toBeNull();
    if (name === "an archive larger than recorded") expect(most ?? 0).toBeLessThanOrEqual(1024);
    await check();
  });

  it.each([["a good save", null, () => ({ reference: good })], ...refusals] as [string, string | null, () => { reference: Reference; body?: Buffer }][])(
    "opens the save before its sandbox goes, and clears scratch: %s", async (_name, reason, make) => {
    const { reference, body } = make(), { input, scratch } = await received(reference, body);
    const asked = verifyDurableNativeHarnessBackup({ ...input, manifestSha256: row.manifestSha256, backupId: row.id, beforeRemoval: true });
    if (reason) await expect(asked).rejects.toThrow(reason); else expect(await asked).toBe(true);
    expect(await readdir(scratch)).toEqual([]);
  });

  it.skipIf(process.platform !== "linux")("waits for memory, and leaves no file open that is already deleted", async () => {
    const { input, current, scratch } = await received(), check = await keepCurrent(current, scratch);
    memory.full = true;
    try {
      await expect(restoreDurableNativeHarnessBackup(input)).rejects.toMatchObject({ code: "ENOMEM" });
      await expect(verifyDurableNativeHarnessBackup({ ...input, manifestSha256: row.manifestSha256, backupId: row.id, beforeRemoval: true })).rejects.toMatchObject({ code: "ENOMEM" });
    } finally { memory.full = false; }
    await check();
    const open = async () => (await Promise.all((await readdir("/proc/self/fd")).map(fd => readlink(`/proc/self/fd/${fd}`).catch(() => "")))).filter(file => file.startsWith(scratch));
    await expect.poll(open).toEqual([]);
  });

  it("asks the store for nothing if this server has no place to unpack", async () => {
    const { input, scratch } = await received(), get = vi.spyOn(input.storage, "getObject");
    vi.stubEnv("TMPDIR", join(scratch, "missing"));
    await expect(verifyDurableNativeHarnessBackup({ ...input, manifestSha256: row.manifestSha256, backupId: row.id, beforeRemoval: true })).rejects.toMatchObject({ code: "ENOENT" });
    expect(get).not.toHaveBeenCalled();
  });

  it("reads the record of a turn that broke off", async () => {
    const store = new CheckedObjectStore();
    try {
      for (const [name, value] of Object.entries({ AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture", PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
        PAPERCLIP_STORAGE_S3_BUCKET: CHECKED_BUCKET })) vi.stubEnv(name, value);
      const { input: { db }, scratch } = await received(), storage = await store.start(), target = join(await mkdtemp(join(environment.current.runtimeRoot, "record-")), "r");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.endpoint);
      await storage.putFile({ companyId, namespace: "native-harness-backups", objectKey: good.objectKey, originalFilename: null, contentType: "application/octet-stream", body: sealed });
      await db.update(nativeHarnessBackups).set({ status: "broken_off" }).where(eq(nativeHarnessBackups.id, row.id));
      try { expect(await readBrokenOffTurn(db, { companyId, runId: row.runId, target })).toMatchObject({ schema: "paperclip.native-harness-backup.v1" }); }
      finally { await db.update(nativeHarnessBackups).set({ status: "current" }).where(eq(nativeHarnessBackups.id, row.id)); }
      expect(sha(await readFile(join(target, member)))).toBe(saved.sessionSha256);
      expect(await readdir(scratch)).toEqual([]);
    } finally { await store.stop(); }
  });

  it.each([["a good save", "ok"], ["a wrong tag", "export_decrypt_failed"], ["a frame without its end", "export_plaintext_mismatch"]])(
    "exports the conversation, or nothing: %s", async (name, code) => {
    const { reference, body } = refusals.find(([refusal]) => refusal === name)?.[2]() ?? { reference: good as Reference, body: sealed };
    const store = new CheckedObjectStore();
    try {
      vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
      const { input: { db } } = await received(reference, body), storage = await store.start(), outDir = await mkdtemp(join(environment.current.runtimeRoot, "export-"));
      await storage.putFile({ companyId, namespace: "native-harness-backups", objectKey: good.objectKey, originalFilename: null, contentType: "application/octet-stream", body: body ?? sealed });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.runId)), agent = run!.agentId, backupId = row.id, sessionId = saved.sessionId;
      const { rows } = await exportNativeHarnessPiSessions({ db, storage, cipher: createLocalEncryptedCipher("read"), requestSha256: "0".repeat(64), outDir, signal: AbortSignal.timeout(20_000),
        downloadIdleTimeoutMs: 5_000, rowMaxMs: 20_000, request: { v: 1, schema: "paperclip.native-harness-session-export-request.v1", company: companyId, accessRef: "test",
          rows: [{ backupId, scopeDigest, manifestSha256: row.manifestSha256, objectVersionId: store.objects.get(good.objectKey)!.version, objectBytes: (body ?? sealed).length, agent, sessionId }],
          runs: [{ runId: row.runId, backupId, agent, sessionId, lastEntryAt: "2026-12-21T00:00:00.000Z" }] } });
      expect(rows.map(({ code }) => code)).toEqual([code]);
      const out = join(outDir, "root", backupId, "session.jsonl");
      if (code === "ok") expect(sha(await readFile(out))).toBe(saved.sessionSha256);
      else expect((await readdir(outDir, { recursive: true })).filter(file => file.endsWith(".jsonl") && file !== "report.jsonl")).toEqual([]);
    } finally { await store.stop(); }
  });

  it("stops during decompression, keeps current and clears scratch", async () => {
    const { input, current, scratch } = await received();
    const check = await keepCurrent(current, scratch);
    const stop = new AbortController();
    let partial = 0;
    // Only the decoder writes this file. Neither opening it nor a later unpack counts.
    const most = await unpackedWhile(scratch, () => expect(restoreDurableNativeHarnessBackup({ ...input, signal: stop.signal })).rejects.toMatchObject({ code: "ABORT_ERR" }), bytes => {
      if (stop.signal.aborted || bytes >= size) return;
      partial = bytes;
      stop.abort();
    });
    expect(partial).toBeGreaterThan(0);
    // The Stop reaches the unpacking itself: the archive never becomes whole.
    expect(most).toBeLessThan(size);
    await check();
  });

  it("still saves and restores today's uncompressed form", async () => {
    const { db, issueId, runId } = await environment.seedRun(randomUUID());
    const { runtimeRoot, successor, companyId } = environment.current;
    const storage = disk(runtimeRoot), normalizedSessionId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId }).where(eq(heartbeatRuns.id, runId));
    const root = join(runtimeRoot, randomUUID()), folder = join("runner", "pi-sessions", sha(normalizedSessionId));
    await mkdir(join(root, folder), { recursive: true });
    const session = `${JSON.stringify({ type: "session", id: sessionId, timestamp: "2026-12-21T00:00:00.000Z" })}\n`
      + `${JSON.stringify({ type: "message", timestamp: "2026-12-21T00:01:00.000Z", text: "kept ".repeat(50_000) })}\n`;
    await writeFile(join(root, folder, "session.jsonl"), session, { mode: 0o600 });
    await writeFile(join(root, "runner", "tool.sh"), "#!/bin/sh\n");
    await chmod(join(root, "runner", "tool.sh"), 0o750);
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId, runnerInstanceId,
      providerKind: "pi_rpc", driverKind: "pi_rpc", providerSessionIdentity: { providerSessionId: sessionId, providerBackendSessionId: sessionId } }));
    const scopeDigest = sha(randomUUID());
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    await persistNativeHarnessBackup({ db, storage, root, scopeDigest, owner });
    const [backup] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    expect(backup!.reference.schema).toBe(V1);
    expect(Object.keys(backup!.reference).sort()).toEqual(["byteSize", "companyId", "id", "manifestSha256", "material", "objectKey", "schema",
      "scopeDigest", "sha256"]);
    const backupRoot = join(runtimeRoot, "backups"), current = join(backupRoot, "current");
    let byteSize: number | undefined;
    expect(await restoreDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, backupRoot,
      onRestored: timings => { byteSize = timings.byteSize; } })).toBe(true);
    expect(byteSize).toBe(backup!.reference.byteSize);
    expect(await readFile(join(current, folder, "session.jsonl"), "utf8")).toBe(session);
    expect((await stat(join(current, "runner", "tool.sh"))).mode & 0o777).toBe(0o750);
  });
});
