// Component tests for the Pi session export on real boundaries: embedded
// Postgres, Paperclip's own backup writer (persistNativeHarnessBackup) over
// local disk, a manifest from buildNativeHarnessBackupManifest, a random test
// master key, real AES-GCM, and the real S3 provider (AWS SDK over HTTP)
// reading the same objects through a versioned S3-compatible endpoint.
import fs from "node:fs/promises";
import { createCipheriv, createHash, randomBytes, randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { chmod, lstat, mkdir, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import tar from "tar-stream";
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { startFakeVersionedS3 } from "../../__tests__/helpers/fake-versioned-s3.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { restoreNativeHarnessArchive } from "./native-harness-backup-archive.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { aad, NATIVE_HARNESS_OBJECT_SCHEMA } from "./native-harness-object.js";
import { buildNativeHarnessBackupManifest } from "./native-session-executor.js";
import { exportNativeHarnessPiSessions, nativeHarnessSessionExportDatabaseUrl, parseNativeHarnessSessionExportRequest,
  type NativeHarnessSessionExportRequest } from "./native-harness-session-export.js";
// @ts-expect-error The build script is plain ESM without declarations.
import { buildSessionExportTool } from "../../../scripts/build-native-harness-session-export-tool.mjs";

vi.mock("node:fs/promises", async importOriginal => {
  const original = await importOriginal<typeof import("node:fs/promises")>();
  const files = { ...original };
  return { ...original, default: files,
    open: (...args: Parameters<typeof original.open>) => files.open(...args),
    mkdir: (...args: Parameters<typeof original.mkdir>) => files.mkdir(...args),
    link: (...args: Parameters<typeof original.link>) => files.link(...args) };
});

const execFileAsync = promisify(execFile);
const TRANSCRIPT = "TRANSCRIPT-SENTINEL", ROUTE_TOKEN = "ROUTE-TOKEN-SENTINEL", IDENTITY = "IDENTITY-SENTINEL";
const sha256 = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");

describeEmbeddedPostgres("native harness Pi session export", () => {
  const environment = nativeRestartFixture();
  const testKey = randomBytes(32).toString("base64");
  let objects = "", fake: Awaited<ReturnType<typeof startFakeVersionedS3>>, tool = "";
  const owned: string[] = [];
  beforeAll(async () => {
    objects = await mkdtemp(join(environment.current.runtimeRoot, "objects-"));
    fake = await startFakeVersionedS3(objects);
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-access-key"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-secret-key");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const built = await buildSessionExportTool({ outdir: join(environment.current.runtimeRoot, "tool") });
    tool = built.tool;
  });
  afterAll(async () => { await fake?.close(); });
  afterEach(async () => {
    vi.restoreAllMocks();
    fake.setFaults({});
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", testKey);
    for (const path of owned.splice(0)) await removeNativeHarnessBackup(path);
  });

  const disk = () => createStorageService(createLocalDiskStorageProvider(objects));
  const s3 = () => createStorageService(createS3StorageProvider({ bucket: fake.bucket, region: "us-east-1", endpoint: fake.endpoint,
    forcePathStyle: true, prefix: "" }));

  function sessionBytes(piSessionId: string, lines = 1200, header?: string) {
    const start = Date.parse("2026-12-01T00:00:00.000Z");
    const entries = [header ?? JSON.stringify({ type: "session", version: 3, id: piSessionId, timestamp: new Date(start).toISOString(), cwd: "/workspace" })];
    for (let i = 1; i <= lines; i++) {
      entries.push(JSON.stringify({ type: "message", id: randomBytes(4).toString("hex"), timestamp: new Date(start + i * 1000).toISOString(),
        message: { role: i % 2 ? "user" : "assistant", content: `${TRANSCRIPT} ${i} ${"x".repeat(200)}` } }));
    }
    return { bytes: Buffer.from(`${entries.join("\n")}\n`), lastEntryAt: new Date(start + lines * 1000).toISOString() };
  }

  type Session = "valid" | "absent" | "symlink" | "legacy" | "not-header";
  async function piFixture(options: { session?: Session; headerId?: string } = {}) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", testKey);
    const f = await environment.seedRun(randomUUID());
    const { companyId, runtimeRoot, successor, agentId } = environment.current;
    await f.db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "backup-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    const owner = await nativeHarnessBackupOwner(f.db, { companyId, issueId: f.issueId, runId: f.runId, bootId: successor.bootId });
    const home = join(runtimeRoot, randomUUID()), root = join(home, "failover-backups", "current");
    owned.push(home);
    const normalizedSessionId = randomUUID(), runnerInstanceId = randomUUID(), piSessionId = randomUUID();
    const sessionDir = join(root, "runner", "pi-sessions", sha256(normalizedSessionId));
    await mkdir(join(sessionDir, "pi-home", "agent"), { recursive: true });
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId: f.runId, lifecycle: "suspended" }));
    await writeFile(join(sessionDir, "identity.json"), JSON.stringify({ sessionId: piSessionId, note: IDENTITY }));
    await writeFile(join(sessionDir, "pi-home", "agent", "models.json"), JSON.stringify({ providers: { paperclip: { apiKey: ROUTE_TOKEN } } }));
    const session = sessionBytes(options.headerId ?? piSessionId, 1200,
      options.session === "not-header" ? JSON.stringify({ type: "message", id: piSessionId }) : undefined);
    if (!options.session || options.session === "valid" || options.session === "not-header") await writeFile(join(sessionDir, "session.jsonl"), session.bytes);
    if (options.session === "symlink") await symlink("identity.json", join(sessionDir, "session.jsonl"));
    if (options.session === "legacy") {
      await mkdir(join(root, "runner", "pi"));
      await writeFile(join(root, "runner", "pi", `${piSessionId}.jsonl`), session.bytes);
    }
    const execution = { provider: { kind: "pi_rpc", model: "fixture-model" },
      binding: { companyId, issueId: f.issueId, runId: f.runId, agentId, executionWorkspaceId: randomUUID() },
      workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } } } as never;
    const manifest = buildNativeHarnessBackupManifest({ backupRoot: root, execution, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: piSessionId, providerBackendSessionId: null, providerSessionIdentity: null },
      sourceProviderLeaseId: randomUUID() });
    const manifestBytes = Buffer.from(JSON.stringify(manifest));
    await writeFile(join(root, "manifest.json"), manifestBytes);
    await f.db.update(heartbeatRuns).set({ nativeSessionId: normalizedSessionId, runnerInstanceId }).where(eq(heartbeatRuns.id, f.runId));
    const scopeDigest = sha256(randomUUID());
    await persistNativeHarnessBackup({ db: f.db, storage: disk(), owner, scopeDigest, root });
    const [row] = await f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
    return { ...f, companyId, agentId, row, scopeDigest, piSessionId, normalizedSessionId, runnerInstanceId, session, manifestBytes, root, owner };
  }
  type Fixture = Awaited<ReturnType<typeof piFixture>>;

  function rowOf(fx: Fixture, overrides: Partial<NativeHarnessSessionExportRequest["rows"][number]> = {}) {
    const objectKey = fx.row.reference.objectKey as string;
    return { backupId: fx.row.id, scopeDigest: fx.scopeDigest, manifestSha256: fx.row.manifestSha256,
      objectVersionId: fake.versionOf(objectKey), objectBytes: fx.row.reference.byteSize as number,
      agent: fx.agentId, sessionId: fx.piSessionId, ...overrides };
  }
  function requestOf(fixtures: Fixture[], options: { rows?: NativeHarnessSessionExportRequest["rows"]; lastEntryAt?: string } = {}) {
    const rows = options.rows ?? fixtures.map(fx => rowOf(fx));
    return { v: 1 as const, schema: "paperclip.native-harness-session-export-request.v1" as const, company: environment.current.companyId,
      accessRef: "https://evidence.example.invalid/approvals/session-export-fixture", rows,
      runs: fixtures.map((fx, index) => ({ runId: fx.runId, backupId: rows[index]!.backupId, agent: rows[index]!.agent,
        sessionId: rows[index]!.sessionId, lastEntryAt: options.lastEntryAt ?? fx.session.lastEntryAt })) };
  }
  async function outDir() {
    const dir = await mkdtemp(join(environment.current.runtimeRoot, "export-"));
    owned.push(dir); await chmod(dir, 0o700);
    return join(dir);
  }
  function exporterDb() {
    return createDb(nativeHarnessSessionExportDatabaseUrl(environment.current.temporary.connectionString), { maxConnections: 2 });
  }
  async function runExport(request: NativeHarnessSessionExportRequest, options: { storage?: StorageService; out?: string;
    rowStatuses?: ("current" | "superseded")[] } = {}) {
    const out = options.out ?? await outDir();
    const bytes = Buffer.from(JSON.stringify(request));
    const result = await exportNativeHarnessPiSessions({ db: exporterDb(), storage: options.storage ?? s3(),
      cipher: createLocalEncryptedCipher("read", { readOnly: true }), request: parseNativeHarnessSessionExportRequest(bytes),
      requestSha256: sha256(bytes), outDir: out, signal: AbortSignal.timeout(60_000), rowStatuses: options.rowStatuses,
      downloadIdleTimeoutMs: 30_000, rowMaxMs: 60_000 });
    return { ...result, out };
  }
  async function tree(root: string): Promise<string[]> {
    const found: string[] = [];
    const walk = async (relative: string) => {
      for (const entry of await readdir(join(root, relative), { withFileTypes: true })) {
        const path = relative ? `${relative}/${entry.name}` : entry.name;
        found.push(entry.isDirectory() ? `${path}/` : path);
        if (entry.isDirectory()) await walk(path);
      }
    };
    await walk("");
    return found.sort();
  }
  async function containsAnywhere(root: string, needle: string) {
    for (const path of await tree(root)) {
      if (path.endsWith("/")) continue;
      if ((await readFile(join(root, path))).includes(needle)) return true;
    }
    return false;
  }
  /** Record every open of a path in the output directory with write intent. */
  function recordWrites() {
    const writes: string[] = [];
    const original = fs.open.bind(fs);
    vi.spyOn(fs, "open").mockImplementation(async (path, flags, mode) => {
      const numeric = typeof flags === "number" ? flags : 0;
      if (numeric & (fs.constants.O_WRONLY | fs.constants.O_RDWR)) writes.push(String(path));
      return original(path, flags, mode);
    });
    return writes;
  }

  it("exports exactly the verified session.jsonl through a GET-only pinned read and leaves the store and rows unchanged", async () => {
    const fx = await piFixture();
    const [before] = await fx.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, fx.row.id));
    const objectBefore = await readFile(join(objects, fx.row.reference.objectKey as string));
    const touched: string[] = [];
    const base = s3();
    const spy = new Proxy(base, { get(target, property, receiver) {
      touched.push(String(property)); return Reflect.get(target, property, receiver);
    } }) as StorageService;
    fake.requests.length = 0;
    const writes = recordWrites();
    const { rows, summary, coverage, out } = await runExport(requestOf([fx]), { storage: spy });
    expect(rows).toEqual([{ type: "row", backupId: fx.row.id, status: "exported", code: "ok", rowStatus: "current", agent: fx.agentId,
      sessionId: fx.piSessionId, bytes: fx.session.bytes.length, sha256: sha256(fx.session.bytes) }]);
    expect(summary).toMatchObject({ total: 1, exported: 1, failed: 0, publication: "complete", codes: { ok: 1 },
      coverage: { runs: 1, covered: 1, stale: 0, unknown: 0 } });
    expect(coverage[0]).toMatchObject({ status: "covered", sessionLastEntryAt: fx.session.lastEntryAt, sessionEntries: 1201 });
    expect(await tree(out)).toEqual(["coverage.json", "inventory.json", "report.jsonl", "root/", `root/${fx.row.id}/`,
      `root/${fx.row.id}/session.jsonl`]);
    const published = join(out, "root", fx.row.id, "session.jsonl");
    expect(await readFile(published)).toEqual(fx.session.bytes);
    expect((await stat(published)).mode & 0o777).toBe(0o600);
    expect((await stat(join(out, "root", fx.row.id))).mode & 0o777).toBe(0o700);
    expect((await stat(join(out, "root"))).mode & 0o777).toBe(0o700);
    for (const name of ["inventory.json", "coverage.json", "report.jsonl"]) expect((await stat(join(out, name))).mode & 0o777).toBe(0o600);
    const inventory = await readFile(join(out, "inventory.json"));
    expect(summary.inventorySha256).toBe(sha256(inventory));
    expect(JSON.parse(inventory.toString())).toEqual({ v: 1, source: "native-harness-backup", scope: "org", company: fx.companyId,
      sessions: [{ agent: fx.agentId, sessionId: fx.piSessionId, backupId: fx.row.id, scopeDigest: fx.scopeDigest,
        manifestSha256: fx.row.manifestSha256, accessRef: expect.any(String), bytes: fx.session.bytes.length, sha256: sha256(fx.session.bytes) }] });
    expect(Object.keys(JSON.parse(inventory.toString()).sessions[0])).toEqual(["agent", "sessionId", "backupId", "scopeDigest",
      "manifestSha256", "accessRef", "bytes", "sha256"]);
    // Only the session carries transcript bytes; no other member exists anywhere in the output.
    for (const name of ["inventory.json", "coverage.json", "report.jsonl"]) {
      const text = await readFile(join(out, name), "utf8");
      expect(text).not.toContain(TRANSCRIPT); expect(text).not.toContain(ROUTE_TOKEN); expect(text).not.toContain(IDENTITY);
    }
    expect(await containsAnywhere(out, ROUTE_TOKEN)).toBe(false);
    expect(await containsAnywhere(out, IDENTITY)).toBe(false);
    // Plaintext was opened for writing at exactly one path: this row's staged session.
    const plaintextWrites = writes.filter(path => !path.endsWith(".pchn") && !path.endsWith(".part"));
    expect(plaintextWrites).toEqual([join(out, ".staging", `${fx.row.id}.jsonl`)]);
    expect(writes.some(path => /pi-home|identity|runner-state|manifest/.test(path))).toBe(false);
    // The exporter used only getObject, and every store request was a GET of the pinned version.
    expect(new Set(touched.filter(property => typeof property === "string" && property !== "then"))).toEqual(new Set(["getObject"]));
    expect(fake.requests.length).toBeGreaterThan(0);
    for (const request of fake.requests) {
      expect(request).toMatchObject({ method: "GET", key: fx.row.reference.objectKey, versionId: fake.versionOf(fx.row.reference.objectKey as string) });
    }
    const [after] = await fx.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, fx.row.id));
    expect(after).toEqual(before);
    expect(await readFile(join(objects, fx.row.reference.objectKey as string))).toEqual(objectBefore);
  });

  it("resumes an interrupted pinned download with the same version and still exports the session", async () => {
    const fx = await piFixture();
    fake.requests.length = 0;
    fake.setFaults({ cutFirstBodyAfter: 4096 });
    const { rows } = await runExport(requestOf([fx]));
    expect(rows[0]).toMatchObject({ status: "exported", code: "ok" });
    const version = fake.versionOf(fx.row.reference.objectKey as string);
    expect(fake.requests.length).toBeGreaterThanOrEqual(2);
    expect(fake.requests.every(request => request.versionId === version)).toBe(true);
    expect(fake.requests.slice(1).every(request => request.range?.startsWith("bytes=4096-") && request.ifMatch)).toBe(true);
  });

  it.each([
    ["a different served version", { servedVersion: "v9.other" }, "export_object_version_mismatch"],
    ["no version header", { servedVersion: null }, "export_object_version_mismatch"],
    ["a resumed range from another version", { cutFirstBodyAfter: 4096, resumedVersion: "v9.other" }, "export_object_version_mismatch"],
  ] as const)("refuses %s from the store and writes nothing", async (_label, faults, code) => {
    const fx = await piFixture();
    fake.setFaults(faults);
    const { rows, summary, out } = await runExport(requestOf([fx]));
    expect(rows[0]).toMatchObject({ status: "failed", code });
    expect(summary.publication).toBe("none");
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it("refuses a pinned version the store no longer has, a size pin that disagrees and replaced bytes", async () => {
    const gone = await piFixture(), pinned = await piFixture(), corrupt = await piFixture();
    fake.bumpVersion(gone.row.reference.objectKey as string);
    const key = join(objects, corrupt.row.reference.objectKey as string), original = await readFile(key);
    const damaged = Buffer.from(original); damaged[damaged.length - 1] ^= 0xff;
    await writeFile(key, damaged);
    const { rows, out } = await runExport(requestOf([gone, pinned, corrupt],
      { rows: [rowOf(gone, { objectVersionId: "v1.stale" }), rowOf(pinned, { objectBytes: (pinned.row.reference.byteSize as number) + 1 }), rowOf(corrupt)] }));
    expect(rows.map(row => row.code)).toEqual(["export_object_version_unavailable", "export_object_pin_mismatch", "export_object_hash_mismatch"]);
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it("exports current rows only for the operator, and superseded rows only when a caller asks for them", async () => {
    const fx = await piFixture();
    await persistNativeHarnessBackup({ db: fx.db, storage: disk(), owner: fx.owner, scopeDigest: fx.scopeDigest, root: fx.root });
    const [older] = await fx.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, fx.row.id));
    expect(older.status).toBe("superseded");
    const request = requestOf([fx]);
    expect((await runExport(request)).rows[0]).toMatchObject({ status: "failed", code: "export_row_status_invalid", rowStatus: null });
    expect((await runExport(request, { rowStatuses: ["current", "superseded"] })).rows[0]).toMatchObject({ status: "exported", rowStatus: "superseded" });
  });

  it.each(["pending", "retired"])("refuses a %s row before reading the store", async status => {
    const fx = await piFixture();
    await fx.db.update(nativeHarnessBackups).set({ status }).where(eq(nativeHarnessBackups.id, fx.row.id));
    fake.requests.length = 0;
    const { rows, out } = await runExport(requestOf([fx]));
    expect(rows[0]).toMatchObject({ status: "failed", code: "export_row_status_invalid" });
    expect(fake.requests).toHaveLength(0);
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it("finds a row only by its exact company, backup, scope and manifest", async () => {
    const fx = await piFixture();
    const base = rowOf(fx);
    const cases = [{ ...base, backupId: randomUUID() }, { ...base, scopeDigest: sha256("other scope") },
      { ...base, manifestSha256: `sha256:${sha256("other manifest")}` }];
    for (const row of cases) {
      const { rows } = await runExport(requestOf([fx], { rows: [row] }));
      expect(rows[0]).toMatchObject({ status: "failed", code: "export_row_not_found" });
    }
    const other = { ...requestOf([fx]), company: randomUUID() };
    expect((await runExport(other)).rows[0]).toMatchObject({ status: "failed", code: "export_row_not_found" });
  });

  it("writes no plaintext when the GCM tag fails, even transiently", async () => {
    const fx = await piFixture();
    const material = fx.row.reference.material as never;
    const wrapped = JSON.parse(createLocalEncryptedCipher("read").decrypt(material));
    const tag = Buffer.from(wrapped.tag, "base64"); tag[0] ^= 0x01;
    const rewrapped = createLocalEncryptedCipher("write").encrypt(JSON.stringify({ ...wrapped, tag: tag.toString("base64") }));
    await fx.db.update(nativeHarnessBackups).set({ reference: { ...fx.row.reference, material: rewrapped } }).where(eq(nativeHarnessBackups.id, fx.row.id));
    const writes = recordWrites();
    const { rows, out } = await runExport(requestOf([fx]));
    expect(rows[0]).toMatchObject({ status: "failed", code: "export_decrypt_failed" });
    expect(writes.filter(path => path.endsWith(".jsonl"))).toEqual([]);
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it("names a wrong master key and a key record of another backup by code only", async () => {
    const fx = await piFixture(), other = await piFixture();
    await fx.db.update(nativeHarnessBackups).set({ reference: { ...fx.row.reference, material: other.row.reference.material } })
      .where(eq(nativeHarnessBackups.id, fx.row.id));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    const wrongKey = await runExport(requestOf([other]));
    expect(wrongKey.rows[0]).toMatchObject({ status: "failed", code: "export_key_unwrap_failed" });
    expect(await readFile(join(wrongKey.out, "report.jsonl"), "utf8")).not.toMatch(/fingerprint|Secret decryption/i);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", testKey);
    expect((await runExport(requestOf([fx]))).rows[0]).toMatchObject({ status: "failed", code: "export_binding_mismatch" });
  });

  it("refuses an archive whose manifest is not the row's even when row and reference agree", async () => {
    const fx = await piFixture();
    const manifestSha256 = `sha256:${sha256("a different manifest")}`;
    await fx.db.update(nativeHarnessBackups).set({ manifestSha256, reference: { ...fx.row.reference, manifestSha256 } })
      .where(eq(nativeHarnessBackups.id, fx.row.id));
    const { rows, out } = await runExport(requestOf([fx], { rows: [rowOf(fx, { manifestSha256 })] }));
    expect(rows[0]).toMatchObject({ status: "failed", code: "export_manifest_mismatch" });
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it.each([
    ["absent", "export_session_missing"], ["symlink", "export_session_not_regular"], ["legacy", "export_session_missing"],
    ["not-header", "export_session_header_invalid"],
  ] as const)("refuses a backup whose parent session is %s", async (session, code) => {
    const fx = await piFixture({ session });
    const { rows, out } = await runExport(requestOf([fx]));
    expect(rows[0]).toMatchObject({ status: "failed", code });
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
  });

  it("binds the session to Paperclip's recorded identity and to the operator's mapping", async () => {
    const wrongHeader = await piFixture({ headerId: randomUUID() }), mapped = await piFixture();
    const { rows } = await runExport(requestOf([wrongHeader, mapped], { rows: [rowOf(wrongHeader), rowOf(mapped, { sessionId: randomUUID() })] }));
    expect(rows.map(row => row.code)).toEqual(["export_session_identity_conflict", "export_session_mapping_conflict"]);
    const rebound = await piFixture();
    await rebound.db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() }).where(eq(heartbeatRuns.id, rebound.runId));
    expect((await runExport(requestOf([rebound]))).rows[0]).toMatchObject({ code: "export_run_binding_mismatch" });
  });

  /** A hostile archive the real writer refuses to produce, encrypted in the writer's own format with real AES-GCM. */
  async function craftedObject(fx: Fixture, entries: Array<{ name: string; type?: "file" | "directory" | "symlink"; body?: Buffer; linkname?: string }>) {
    const pack = tar.pack(), chunks: Buffer[] = [];
    pack.on("data", chunk => chunks.push(chunk as Buffer));
    const ended = new Promise(resolve => pack.on("end", resolve));
    for (const entry of entries) {
      const header = { name: entry.name, type: entry.type ?? "file", mode: entry.type === "directory" ? 0o700 : 0o600,
        ...(entry.linkname ? { linkname: entry.linkname } : {}) } as const;
      await new Promise<void>((resolve, reject) => {
        const done = (error?: Error | null) => error ? reject(error) : resolve();
        if (header.type === "file") pack.entry(header, entry.body ?? Buffer.alloc(0), done); else pack.entry(header, done);
      });
    }
    pack.finalize(); await ended;
    const archive = Buffer.concat(chunks);
    const binding = { companyId: fx.companyId, scopeDigest: sha256(randomUUID()), id: randomUUID() };
    const key = randomBytes(32), iv = randomBytes(12), cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(aad(binding));
    const encrypted = Buffer.concat([cipher.update(archive), cipher.final()]);
    const objectKey = `${binding.companyId}/native-harness-backups/${binding.scopeDigest}/${binding.id}.pchn`;
    await mkdir(join(objects, binding.companyId, "native-harness-backups", binding.scopeDigest), { recursive: true });
    await writeFile(join(objects, objectKey), encrypted);
    const manifestSha256 = `sha256:${sha256(fx.manifestBytes)}`;
    const reference = { schema: NATIVE_HARNESS_OBJECT_SCHEMA, ...binding, manifestSha256, objectKey, sha256: sha256(encrypted),
      byteSize: encrypted.length, material: createLocalEncryptedCipher("write").encrypt(JSON.stringify({ schema: NATIVE_HARNESS_OBJECT_SCHEMA,
        ...binding, key: key.toString("base64"), iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64"),
        plaintext: { sha256: sha256(archive), byteSize: archive.length } })) };
    await fx.db.insert(nativeHarnessBackups).values({ ...binding, issueId: fx.issueId, runId: fx.runId, manifestSha256, status: "current", reference });
    const archiveFile = join(objects, `${binding.id}.tar`); await writeFile(archiveFile, archive);
    return { archiveFile, row: { ...rowOf(fx), backupId: binding.id, scopeDigest: binding.scopeDigest, manifestSha256,
      objectVersionId: fake.versionOf(objectKey), objectBytes: encrypted.length } };
  }
  const piEntries = (fx: Fixture) => {
    const dir = `runner/pi-sessions/${sha256(fx.normalizedSessionId)}`;
    return { dir, base: [{ name: "manifest.json", body: fx.manifestBytes }, { name: "runner", type: "directory" as const },
      { name: "runner/pi-sessions", type: "directory" as const }, { name: dir, type: "directory" as const },
      { name: `${dir}/session.jsonl`, body: fx.session.bytes }] };
  };

  it.each([
    ["a link that escapes the archive", (dir: string) => [{ name: `${dir}/zz-escape`, type: "symlink" as const, linkname: "../../../../../etc" }]],
    ["a child before its parent", (dir: string) => [{ name: `${dir}/orphan/file`, body: Buffer.from("x") }]],
    ["a duplicate session member", (dir: string) => [{ name: `${dir}/session.jsonl`, body: Buffer.from("dup") }]],
    ["a path through a link", (dir: string) => [{ name: `${dir}/zlink`, type: "symlink" as const, linkname: "pi-home" },
      { name: `${dir}/zlink/inner`, body: Buffer.from("x") }]],
    ["a link through another link, found only at the end", (dir: string) => [
      { name: `${dir}/zl1`, type: "symlink" as const, linkname: "zl2/target" }, { name: `${dir}/zl2`, type: "symlink" as const, linkname: "pi-home" }]],
  ])("rejects %s after a valid manifest and session, as restore does, and keeps nothing", async (_label, late) => {
    const fx = await piFixture();
    const { dir, base } = piEntries(fx);
    const crafted = await craftedObject(fx, [...base, ...late(dir)]);
    const writes = recordWrites();
    const { rows, out } = await runExport(requestOf([fx], { rows: [crafted.row] }));
    expect(rows[0]).toMatchObject({ status: "failed", code: "export_archive_invalid" });
    expect(await tree(out)).toEqual(["report.jsonl", "root/"]);
    expect(writes.some(path => path.endsWith(".jsonl"))).toBe(true);
    const target = join(await outDir(), "restored");
    await expect(restoreNativeHarnessArchive(crafted.archiveFile, target)).rejects.toThrow("native_harness_archive_invalid");
  });

  it("drains entries before the manifest and refuses a session member that precedes it", async () => {
    const fx = await piFixture();
    const { base } = piEntries(fx);
    const early = await craftedObject(fx, [{ name: "a-extra.txt", body: Buffer.from(ROUTE_TOKEN) }, ...base]);
    const ok = await runExport(requestOf([fx], { rows: [early.row] }));
    expect(ok.rows[0]).toMatchObject({ status: "exported" });
    expect(await containsAnywhere(ok.out, ROUTE_TOKEN)).toBe(false);
    const fx2 = await piFixture();
    const order = await craftedObject(fx2, [{ name: "a", type: "directory" }, { name: "a/session-first", type: "directory" },
      ...piEntries(fx2).base.slice(1), { name: "manifest.json", body: fx2.manifestBytes }]);
    expect((await runExport(requestOf([fx2], { rows: [order.row] }))).rows[0]).toMatchObject({ code: "export_archive_order_unexpected" });
  });

  it("publishes add-only: an existing destination is never replaced and blocks the output", async () => {
    const fx = await piFixture();
    // Another writer creates the destination file right after the exporter creates its directory.
    const original = fs.mkdir.bind(fs);
    vi.spyOn(fs, "mkdir").mockImplementation(async (path, options) => {
      const made = await original(path, options);
      if (String(path).endsWith(`/root/${fx.row.id}`)) await writeFile(join(String(path), "session.jsonl"), "someone else's bytes", { flag: "wx" });
      return made;
    });
    const { rows, summary, out } = await runExport(requestOf([fx]));
    expect(summary.publication).toBe("incomplete");
    expect(rows[0]).toMatchObject({ status: "failed", code: "export_publication_incomplete" });
    expect(await readFile(join(out, "root", fx.row.id, "session.jsonl"), "utf8")).toBe("someone else's bytes");
    await expect(lstat(join(out, "inventory.json"))).rejects.toMatchObject({ code: "ENOENT" });
    // The verified copy stays staged for reconciliation.
    expect(await readFile(join(out, ".staging", `${fx.row.id}.jsonl`))).toEqual(fx.session.bytes);
  });

  it("refuses a non-empty, shared or aliased output directory without touching it", async () => {
    const fx = await piFixture();
    const busy = await outDir(); await writeFile(join(busy, "keep"), "existing evidence");
    const before = await stat(join(busy, "keep"));
    await expect(runExport(requestOf([fx]), { out: busy })).rejects.toMatchObject({ code: "export_output_invalid" });
    expect(await readFile(join(busy, "keep"), "utf8")).toBe("existing evidence");
    expect((await stat(join(busy, "keep"))).mtimeMs).toBe(before.mtimeMs);
    expect(await readdir(busy)).toEqual(["keep"]);
    const shared = await outDir(); await chmod(shared, 0o755);
    await expect(runExport(requestOf([fx]), { out: shared })).rejects.toMatchObject({ code: "export_output_invalid" });
    const real = await outDir(), alias = `${real}-alias`; await symlink(real, alias); owned.push(alias);
    await expect(runExport(requestOf([fx]), { out: alias })).rejects.toMatchObject({ code: "export_output_invalid" });
    expect(await readdir(real)).toEqual([]);
  });

  it("reports a run whose session ends before the run's last entry as stale, never covered", async () => {
    const fx = await piFixture();
    const { coverage, summary } = await runExport(requestOf([fx], { lastEntryAt: "2026-12-31T00:00:00.000Z" }));
    expect(coverage[0]).toMatchObject({ status: "stale", reason: "session_earlier" });
    expect(summary.coverage).toEqual({ runs: 1, covered: 0, stale: 1, unknown: 0 });
  });

  it("rejects duplicate rows, pairs and runs, mixed fields and credential-shaped evidence in the request", () => {
    const fx = { row: { id: randomUUID(), reference: { objectKey: "k", byteSize: 10 }, manifestSha256: `sha256:${"a".repeat(64)}` },
      scopeDigest: "b".repeat(64), agentId: randomUUID(), piSessionId: randomUUID(), runId: randomUUID(),
      session: { lastEntryAt: "2026-12-01T00:00:00.000Z" } } as unknown as Fixture;
    const good = requestOf([fx]);
    const parse = (value: unknown) => () => parseNativeHarnessSessionExportRequest(Buffer.from(JSON.stringify(value)));
    expect(parse(good)).not.toThrow();
    expect(parse({ ...good, rows: [good.rows[0], { ...good.rows[0], scopeDigest: "c".repeat(64), sessionId: randomUUID() }] }))
      .toThrow("export_request_duplicate");
    expect(parse({ ...good, rows: [good.rows[0], { ...good.rows[0], backupId: randomUUID(), scopeDigest: "c".repeat(64) }] }))
      .toThrow("export_request_duplicate");
    expect(parse({ ...good, runs: [good.runs[0], good.runs[0]] })).toThrow("export_request_duplicate");
    expect(parse({ ...good, rows: [{ ...good.rows[0], company: randomUUID() }] })).toThrow("export_request_invalid");
    expect(parse({ ...good, rows: [] })).toThrow("export_request_invalid");
    expect(parse({ ...good, accessRef: "https://bucket.s3.amazonaws.com/x?X-Amz-Signature=abc" })).toThrow("export_request_invalid");
    expect(parse({ ...good, runs: [{ ...good.runs[0], sessionId: randomUUID() }] })).toThrow("export_request_invalid");
  });

  // Cross-repository contract on test data, not in CI: set PAPERCLIP_SESSION_IMPORT_AUDIT to an executable that runs
  // the external importer's audit as `AUDIT ROOT INVENTORY_JSON INVENTORY_SHA256`, printing JSON lines
  // ({"type":"session",...} per file, then {"type":"summary",...}) and exiting 0 only when every file verifies.
  const importAudit = process.env.PAPERCLIP_SESSION_IMPORT_AUDIT;
  it.runIf(Boolean(importAudit))("passes the external importer's audit, which catches one changed byte and one extra byte", async () => {
    const first = await piFixture(), second = await piFixture();
    const { out, summary } = await runExport(requestOf([first, second]));
    expect(summary).toMatchObject({ exported: 2, publication: "complete" });
    const audit = async (root: string) => {
      const inventory = join(root, "..", "inventory.json");
      try {
        const { stdout } = await execFileAsync(importAudit!, [root, inventory, sha256(await readFile(inventory))],
          { env: { PATH: process.env.PATH ?? "" }, timeout: 60_000 });
        return { code: 0, lines: stdout.trim().split("\n").map(line => JSON.parse(line)) };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string };
        return { code: failure.code ?? -1, lines: (failure.stdout ?? "").trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) };
      }
    };
    const verified = await audit(join(out, "root"));
    expect(verified.code).toBe(0);
    expect(verified.lines.at(-1)).toMatchObject({ type: "summary", source: "native-harness-backup", total: 2,
      inventorySha256: summary.inventorySha256, counts: { verified: 0, present: 0, ready: 2, pending: 0, mismatch: 0 } });
    expect(verified.lines.filter(line => line.type === "session").map(line => [line.backupId, line.status, line.reason]).sort())
      .toEqual([first.row.id, second.row.id].sort().map(id => [id, "ready", "backup_readback_verified"]));
    // Negative controls on a separate copy: one flipped byte, one appended byte.
    const custody = await outDir();
    await fs.cp(join(out, "root"), join(custody, "root"), { recursive: true });
    await fs.copyFile(join(out, "inventory.json"), join(custody, "inventory.json"));
    const flipped = join(custody, "root", first.row.id, "session.jsonl"), bytes = await readFile(flipped);
    bytes[bytes.length - 2] ^= 0x01; await writeFile(flipped, bytes);
    await fs.appendFile(join(custody, "root", second.row.id, "session.jsonl"), "x");
    const damaged = await audit(join(custody, "root"));
    expect(damaged.code).toBe(2);
    expect(damaged.lines.at(-1)).toMatchObject({ counts: { ready: 0, mismatch: 2 } });
  });

  it("opens database sessions that refuse writes", async () => {
    const db = exporterDb();
    const fx = await piFixture();
    await expect(db.update(nativeHarnessBackups).set({ status: "retired" }).where(eq(nativeHarnessBackups.id, fx.row.id)))
      .rejects.toMatchObject({ cause: { code: "25006" } });
    const [row] = await fx.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, fx.row.id));
    expect(row.status).toBe("current");
  });

  describe_tool();
  function describe_tool() {
    async function runTool(args: string[], env: Record<string, string | undefined>) {
      const childEnv: Record<string, string> = {};
      for (const name of ["PATH", "HOME", "TMPDIR"]) if (process.env[name]) childEnv[name] = process.env[name]!;
      for (const [name, value] of Object.entries(env)) if (value !== undefined) childEnv[name] = value;
      try {
        const { stdout, stderr } = await execFileAsync(process.execPath, [tool, ...args], { env: childEnv, timeout: 120_000, maxBuffer: 16 << 20 });
        return { code: 0, stdout, stderr };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string; stderr?: string };
        return { code: failure.code ?? -1, stdout: failure.stdout ?? "", stderr: failure.stderr ?? "" };
      }
    }
    async function toolSetup(fixtures: Fixture[], options: { keyMode?: number; key?: string } = {}) {
      const work = await outDir();
      const keyFile = join(work, "master.key");
      await writeFile(keyFile, options.key ?? testKey, { mode: 0o600 });
      if (options.keyMode !== undefined) await chmod(keyFile, options.keyMode);
      const requestFile = join(work, "request.json"), bytes = Buffer.from(JSON.stringify(requestOf(fixtures)));
      await writeFile(requestFile, bytes, { mode: 0o600 });
      const out = join(work, "out"); await mkdir(out, { mode: 0o700 });
      const env = { PAPERCLIP_NATIVE_HARNESS_SESSION_EXPORT: "true", DATABASE_URL: environment.current.temporary.connectionString,
        PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: fake.bucket, PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
        PAPERCLIP_STORAGE_S3_ENDPOINT: fake.endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", PAPERCLIP_STORAGE_S3_PREFIX: "",
        AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key", AWS_EC2_METADATA_DISABLED: "true",
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: keyFile } as Record<string, string | undefined>;
      return { work, keyFile, requestFile, requestSha256: sha256(bytes), out, env };
    }

    it("the bundled tool needs its mode gate and refuses before reading anything", async () => {
      const fx = await piFixture();
      const setup = await toolSetup([fx]);
      const result = await runTool([setup.requestFile, setup.requestSha256, setup.out], { ...setup.env, PAPERCLIP_NATIVE_HARNESS_SESSION_EXPORT: undefined });
      expect(result.code).toBe(1);
      expect(result.stdout).toBe("");
      expect(JSON.parse(result.stderr)).toEqual({ schema: "paperclip.native-harness-session-export.v1", state: "blocked", failure: "export_mode_required" });
      expect(await readdir(setup.out)).toEqual([]);
    });

    it("the bundled tool exports with the file key read in place and prints ids, sizes and hashes only", async () => {
      const fx = await piFixture();
      const setup = await toolSetup([fx]);
      const keyBefore = await stat(setup.keyFile), keyBytes = await readFile(setup.keyFile);
      const result = await runTool([setup.requestFile, setup.requestSha256, setup.out], setup.env);
      expect(result.stderr).toBe("");
      expect(result.code).toBe(0);
      const records = result.stdout.trim().split("\n").map(line => JSON.parse(line));
      expect(records).toHaveLength(2);
      expect(records[0]).toEqual({ type: "row", backupId: fx.row.id, status: "exported", code: "ok", rowStatus: "current", agent: fx.agentId,
        sessionId: fx.piSessionId, bytes: fx.session.bytes.length, sha256: sha256(fx.session.bytes) });
      expect(records[1]).toMatchObject({ type: "summary", total: 1, exported: 1, publication: "complete",
        inventorySha256: sha256(await readFile(join(setup.out, "inventory.json"))) });
      expect(await readFile(join(setup.out, "report.jsonl"), "utf8")).toBe(result.stdout);
      expect(await readFile(join(setup.out, "root", fx.row.id, "session.jsonl"))).toEqual(fx.session.bytes);
      for (const text of [result.stdout, result.stderr]) {
        for (const secret of [TRANSCRIPT, ROUTE_TOKEN, IDENTITY, testKey, "fingerprint"]) expect(text).not.toContain(secret);
      }
      const keyAfter = await stat(setup.keyFile);
      expect(keyAfter.mode).toBe(keyBefore.mode); expect(keyAfter.mtimeMs).toBe(keyBefore.mtimeMs);
      expect(await readFile(setup.keyFile)).toEqual(keyBytes);
    });

    it("the bundled tool reports a wrong master key by code with exit 2 and nothing on stderr", async () => {
      const fx = await piFixture();
      const setup = await toolSetup([fx], { key: randomBytes(32).toString("base64") });
      const result = await runTool([setup.requestFile, setup.requestSha256, setup.out], setup.env);
      expect(result.code).toBe(2);
      expect(result.stderr).toBe("");
      expect(result.stdout).not.toMatch(/fingerprint|decryption|Secret/i);
      expect(JSON.parse(result.stdout.split("\n")[0]!)).toMatchObject({ status: "failed", code: "export_key_unwrap_failed" });
    });

    it.each([
      ["a request that does not match its pin", "pin", "export_request_pin"],
      ["a key file readable by others", "key-mode", "export_key_file_unsafe"],
      ["a missing key file", "key-missing", "export_key_file_unsafe"],
      ["no key binding", "key-unset", "export_key_binding_unset"],
      ["a local storage provider", "storage", "export_storage_not_s3"],
      ["an unreachable database (its error text stays private)", "database", "export_database_not_read_only"],
      ["a non-empty output directory", "out", "export_output_invalid"],
    ] as const)("the bundled tool refuses %s with only a fixed code and writes nothing", async (_label, mode, failure) => {
      const fx = await piFixture();
      const setup = await toolSetup([fx], mode === "key-mode" ? { keyMode: 0o644 } : {});
      const env = { ...setup.env };
      let sha = setup.requestSha256;
      if (mode === "pin") sha = "0".repeat(64);
      if (mode === "key-missing") env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(setup.work, "absent.key");
      if (mode === "key-unset") env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = undefined;
      if (mode === "storage") env.PAPERCLIP_STORAGE_PROVIDER = "local_disk";
      if (mode === "database") env.DATABASE_URL = "postgres://fixture:not-a-secret@127.0.0.1:1/absent";
      if (mode === "out") await writeFile(join(setup.out, "existing"), "kept");
      const result = await runTool([setup.requestFile, sha, setup.out], env);
      expect(result.code).toBe(1);
      expect(result.stdout).toBe("");
      expect(JSON.parse(result.stderr)).toEqual({ schema: "paperclip.native-harness-session-export.v1", state: "blocked", failure });
      expect(result.stderr).not.toContain("127.0.0.1");
      expect(await readdir(setup.out)).toEqual(mode === "out" ? ["existing"] : []);
      if (mode === "key-mode") expect((await stat(setup.keyFile)).mode & 0o777).toBe(0o644);
    });
  }
});
