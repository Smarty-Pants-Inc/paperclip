// test-budget:allow-standalone-db: two independent processes, real grants, and a schema-read fence on a private database.
import { fork, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { companies, companySecretBindings, createDb, databaseStatementCount, environmentLeases, environments,
  plugins, secretAccessEvents, type Db } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { cacheInvalidationBus } from "../services/cache-invalidation-bus.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { resolveEnvironmentDriverConfigForRuntime } from "../services/environment-config.js";
import { createPluginWorkerManager, type PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { registerDbPluginWorkerManager } from "../services/plugin-worker-registry.js";
import { secretService } from "../services/secrets.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { GrantReply, GrantWrite } from "./helpers/sandbox-grant-peer.js";

const loader = createRequire(import.meta.url).resolve("tsx");
const material = () => randomBytes(32).toString("hex");
const ref = { type: "string", format: "secret-ref" };
const driver = "grant-test";
const pluginId = randomUUID();
const schema = { type: "object", properties: { apiKey: ref, piHistoryConfig: ref } };
const pluginDriver = (driverKey: string, configSchema: Record<string, unknown>) => ({
  driverKey, kind: "sandbox_provider" as const, displayName: driverKey, configSchema,
  sandboxCapabilities: { persistentProcessSessions: true },
});

// The worker is the repository's local sandbox plugin. It executes a real command via the real
// worker manager. Only this test's generated inputs reach it; no external sandbox or account.
const worker = fileURLToPath(new URL("../../../packages/plugins/paperclip-plugin-fake-sandbox/src/worker.ts", import.meta.url));
const manager = createPluginWorkerManager();
type Params = { config?: Record<string, unknown> };
let observe: (config: Record<string, unknown>) => void = () => {};
// Observe the actual handoff, not a cloned copy on the other side of the RPC boundary. Always
// forward the request and return the worker's own result, including failures.
const observed: PluginWorkerManager = {
  ...manager,
  call(id, method, params, ...rest) {
    const result = manager.call(id, method, params, ...rest);
    if (method === "environmentExecute" || method === "environmentRealizeWorkspace") observe((params as Params).config!);
    return result;
  },
};

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: Db, peer: ChildProcess, root: string;
let runtime: ReturnType<typeof environmentRuntimeService>;
let inspection: ReturnType<typeof environmentRuntimeService>;

async function write(request?: GrantWrite) {
  const response = once(peer, "message", { signal: AbortSignal.timeout(30_000) });
  if (request) peer.send(request);
  const [reply] = await response as [GrantReply];
  expect(reply.failed).toBe(false);
  expect(reply.pid).toBe(peer.pid);
  expect(reply.pid).not.toBe(process.pid);
  return reply.events;
}
function deliver(events: GrantReply["events"]) {
  expect(events.length).toBeGreaterThan(0);
  for (const event of events) expect(cacheInvalidationBus.receivePeerInvalidation(event).applied).toBe(true);
}

beforeAll(async () => {
  root = await mkdtemp(path.join(os.tmpdir(), "grant-runtime-"));
  temporary = await startEmbeddedPostgresTestDatabase("grant-freshness-", { localOnly: true });
  const key = material();
  vi.stubEnv("DATABASE_URL", temporary.connectionString);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key);
  db = createDb(temporary.connectionString);
  const boat = process.env.PAPERCLIP_TEST_BOAT_MANIFEST;
  const boatDriver = boat ? JSON.parse(await readFile(boat, "utf8")).environmentDrivers.find((item: { driverKey: string }) => item.driverKey === "boat")
    : pluginDriver("boat", schema);
  expect(boatDriver.configSchema.properties).toMatchObject({ apiKey: ref, piHistoryConfig: ref });
  const manifest: PaperclipPluginManifestV1 = {
    id: "test.grant-runtime", version: "1.0.0", apiVersion: 1, displayName: "Grant controls", author: "Test",
    description: "Disposable local sandbox", categories: ["automation"], capabilities: ["environment.drivers.register"],
    entrypoints: { worker: "./worker.js" }, environmentDrivers: [
      // Over the schema cache's 64 KiB limit: one schema SQL statement distinguishes a fresh
      // runtime resolution from a cache hit without patching Drizzle, timers or either cache.
      pluginDriver(driver, { type: "object", description: "x".repeat(65_537), properties: { apiKey: ref,
        nested: { allOf: [{ properties: { key: ref } }] }, list: { type: "array", items: ref } } }), boatDriver,
    ],
  };
  await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "@test/grant-runtime",
    version: manifest.version, manifestJson: manifest, status: "ready", installOrder: 1 });
  await manager.startWorker(pluginId, { entrypointPath: worker, manifest, config: {}, apiVersion: 1,
    instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, hostHandlers: {}, execArgv: ["--import", loader], autoRestart: false });
  registerDbPluginWorkerManager(db, observed);
  runtime = environmentRuntimeService(db);
  inspection = environmentRuntimeService(db, { readOnlyInspection: true });
  peer = fork(fileURLToPath(new URL("./helpers/sandbox-grant-peer.ts", import.meta.url)), [], {
    execArgv: ["--import", loader], stdio: ["ignore", "ignore", "ignore", "ipc"],
    env: { PATH: process.env.PATH, HOME: root, TMPDIR: root, NODE_ENV: "test", PAPERCLIP_SECRETS_MASTER_KEY: key,
      SANDBOX_GRANT_TEST_DB: temporary.connectionString, DATABASE_URL: temporary.connectionString },
  });
  await write();
  console.info("Grant controls: writer A", peer.pid, "resolver B", process.pid, "schema", boat ? "supplied" : "synthetic");
}, 120_000);

afterAll(async () => {
  try {
    if (peer?.connected) {
      const exited = once(peer, "exit", { signal: AbortSignal.timeout(10_000) });
      peer.send({ kind: "stop" });
      try { await exited; } finally { if (peer.exitCode === null) peer.kill(); }
    }
  } finally {
    await manager.stopAll();
    await db?.$client.end();
    await temporary?.cleanup();
    vi.unstubAllEnvs();
    if (root) await rm(root, { recursive: true, force: true });
  }
});

async function fixture(field?: "apiKey" | "nested.key" | "list" | "piHistoryConfig", provider = driver) {
  const companyId = randomUUID(), environmentId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Grant controls", issuePrefix: `G${companyId.slice(0, 7).toUpperCase()}` });
  const original = material();
  const secret = await secretService(db).create(companyId, { name: `test-${randomUUID()}`, provider: "local_encrypted", value: original });
  const secretId = secret.id;
  const binding = { type: "secret_ref", secretId, version: "latest" };
  const config = { provider, image: "first", settings: { option: 1 }, ...(field === "nested.key" ? { nested: { key: binding } }
    : field === "list" ? { list: [binding] } : field ? { [field]: secretId } : {}) };
  const [row] = await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`,
    driver: "sandbox", status: "active", config }).returning();
  if (field) await db.insert(companySecretBindings).values({ companyId, secretId, targetType: "environment",
    targetId: environmentId, configPath: field });
  const createLease = async () => {
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, status: "active", leasePolicy: "ephemeral",
      provider, providerLeaseId: randomUUID(), metadata: { ...config, pluginId, sandboxProviderPlugin: true } }).returning();
    return lease! as EnvironmentLease;
  };
  const lease = await createLease(), environment = row! as Environment;
  const execute = async (selected = lease, reader = runtime, env = environment) => {
    let observedConfig: Record<string, unknown> | undefined;
    observe = value => { observedConfig = value; };
    const before = databaseStatementCount();
    try {
      const result = await reader.execute({ lease: selected, environment: env, command: process.execPath, args: ["-e", "process.exit(0)"], cwd: root });
      expect(result.exitCode).toBe(0);
      expect(Boolean(observedConfig)).toBe(true);
      return { config: observedConfig!, statements: databaseStatementCount() - before };
    } finally { observe = () => {}; }
  };
  const audit = async () => db.select({ version: secretAccessEvents.version, outcome: secretAccessEvents.outcome })
    .from(secretAccessEvents).where(and(eq(secretAccessEvents.companyId, companyId), eq(secretAccessEvents.secretId, secretId)));
  const change = (kind: "rotate" | "unbind") => write({ kind, companyId, environmentId, secretId });
  const readable = async () => (await runtime.resolveCapabilities({ environment, lease }))?.persistentProcessSessions;
  return { companyId, environmentId, environment, lease, secretId, original, execute, audit, change, readable, createLease };
}

// Block a real schema SELECT after the runtime has taken its cache version. Only the embedded
// database is locked. Wait for PostgreSQL to report the waiter, not a scheduling delay.
async function duringResolution(f: Awaited<ReturnType<typeof fixture>>, action: "end" | "local" | "peer") {
  let inFlight: ReturnType<typeof f.execute> | undefined;
  let ending: Promise<EnvironmentLease | null> | undefined;
  await db.transaction(async tx => {
    await tx.execute(sql`lock table plugins in access exclusive mode`);
    const waitFor = async (count: number) => {
      const limit = Date.now() + 10_000;
      while (Date.now() < limit) {
        const [row] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
          where relation = 'plugins'::regclass and not granted and mode = 'AccessShareLock'`);
        if (row!.waiting >= count) return;
      }
      throw new Error("The config read never reached its database fence");
    };
    inFlight = f.execute();
    await waitFor(1);
    if (action === "end") {
      ending = runtime.getDriver("sandbox")!.releaseRunLease({ environment: f.environment, lease: f.lease, status: "released" });
      await waitFor(2);
    } else if (action === "local") {
      await secretService(db).rotate(f.secretId, { value: material() });
    } else {
      deliver(await f.change("rotate"));
    }
  });
  await inFlight;
  return ending;
}

async function withDelivery(work: () => Promise<void>) {
  await write({ kind: "transport", enabled: true });
  try { await work(); } finally { await write({ kind: "transport", enabled: false }); }
}

describe("sandbox runtime grants across processes", () => {
  it("8: a rotation is visible immediately on a leased command without peer delivery", async () => {
    const f = await fixture("apiKey");
    expect((await f.execute()).config.apiKey === f.original).toBe(true);
    expect(await f.change("rotate")).toHaveLength(0);
    const next = await f.execute();
    const current = await secretService(db).resolveSecretValueForReadOnlyEnvironmentInspection(f.companyId, f.secretId, "latest",
      { environmentId: f.environmentId, configPath: "apiKey" });
    expect(next.config.apiKey === current && current !== f.original).toBe(true);
    expect((await f.audit()).map(row => row.version).sort()).toEqual([1, 2]);
  });

  it("9: unbinding immediately denies confirmReadable and execution without peer delivery", async () => {
    const f = await fixture("apiKey");
    expect(await f.readable()).toBe(true);
    await f.execute();
    // A lease without a provider field uses the environment config instead of the metadata key.
    const realize = () => runtime.realizeWorkspace({ environment: f.environment,
      lease: { ...f.lease, metadata: { pluginId, sandboxProviderPlugin: true } }, workspace: { remotePath: root } });
    await realize();
    expect(await f.change("unbind")).toHaveLength(0);
    expect(await f.readable()).toBe(false);
    await expect(f.execute()).rejects.toThrow(/not bound/i);
    await expect(realize()).rejects.toThrow(/not bound/i);
  });

  it("1: inspection bypasses a warm entry and never fills a cold one", async () => {
    const f = await fixture();
    expect((await f.execute(f.lease, inspection)).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBe(0);
    expect((await f.execute(f.lease, inspection)).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBe(0);
  });

  it("4: nested data is isolated after insertion and after every hit", async () => {
    const f = await fixture();
    const first = await f.execute();
    (first.config.settings as { option: number }).option = 2;
    const next = await f.execute({ ...f.lease, metadata: { ...f.lease.metadata, settings: { option: 1 } } });
    expect(next.statements).toBe(0);
    expect(next.config.settings).toEqual({ option: 1 });
    (next.config.settings as { option: number }).option = 3;
    const last = await f.execute({ ...f.lease, metadata: { ...f.lease.metadata, settings: { option: 1 } } });
    expect(last.statements).toBe(0);
    expect(last.config.settings).toEqual({ option: 1 });
  });

  it("2: ending evicts prior entries, fences a pending fill, and ended reads do not populate", async () => {
    const f = await fixture();
    const otherKey = { ...f.lease, metadata: { ...f.lease.metadata, image: "other" } };
    await f.execute(otherKey);
    expect((await f.execute(otherKey)).statements).toBe(0);
    const ended = await duringResolution(f, "end");
    expect(ended?.status).toBe("released");
    // Replay the original active descriptors to detect a surviving entry, then the actual ended row.
    expect((await f.execute(otherKey)).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBe(0);
    for (let i = 0; i < 2; i++) expect((await f.execute(ended!)).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBeGreaterThan(0);
  });

  it("3: confirmReadable validates again even after a cache hit", async () => {
    const f = await fixture();
    const check = async () => {
      const before = databaseStatementCount();
      expect(await f.readable()).toBe(true);
      return databaseStatementCount() - before;
    };
    const cold = await check();
    expect((await f.execute()).statements).toBe(0);
    expect(cold).toBeGreaterThan(1);
    expect(await check()).toBe(cold);
  });

  it("5: a local secret write fences an in-flight fill without peer transport", async () => {
    const f = await fixture();
    await duringResolution(f, "local");
    expect((await f.execute()).statements).toBeGreaterThan(0);
    expect((await f.execute()).statements).toBe(0);
  });

  it("5: a secret-only peer writer invalidates a warm lease and fences a pending fill", () => withDelivery(async () => {
    const f = await fixture(), sibling = await f.createLease();
    await f.execute(sibling);
    expect((await f.execute(sibling)).statements).toBe(0);
    await duringResolution(f, "peer");
    expect((await f.execute()).statements).toBeGreaterThan(0);
    expect((await f.execute(sibling)).statements).toBeGreaterThan(0);
  }));

  it("6: an invalid environment's metadata fallback is not kept as a resolved config", async () => {
    // The built-in provider has no usable metadata config without image. Keep the metadata key
    // identical while correcting the invalid environment, and exercise the real fallback branch.
    const f = await fixture();
    const lease = { ...f.lease, metadata: { provider: "fake", pluginId, sandboxProviderPlugin: true } };
    const env = { ...f.environment, config: { provider: "fake", image: "" } };
    expect((await f.execute(lease, runtime, env)).config.image).toBeUndefined();
    expect((await f.execute(lease, runtime, { ...env, config: { provider: "fake", image: "valid" } })).config.image).toBe("valid");
  });

  it("7: lease-specific hits and the first environment read after IPC delivery", () => withDelivery(async () => {
    const f = await fixture(), other = await f.createLease();
    const realize = async (lease: EnvironmentLease, environment = f.environment) => {
      let image: unknown;
      observe = config => { image = config.image; };
      const before = databaseStatementCount();
      try {
        // No metadata provider: resolve against the actual environment, not a pinned lease config.
        await runtime.realizeWorkspace({ environment, lease: { ...lease, metadata: { pluginId, sandboxProviderPlugin: true } },
          workspace: { remotePath: root } });
        return { image, statements: databaseStatementCount() - before };
      } finally { observe = () => {}; }
    };
    expect((await realize(f.lease)).statements).toBeGreaterThan(0);
    expect(await realize(f.lease)).toEqual({ image: "first", statements: 0 });
    expect((await realize(other)).statements).toBeGreaterThan(0);
    expect((await realize(other)).statements).toBe(0);
    const started = Date.now();
    deliver(await write({ kind: "change", environmentId: f.environmentId }));
    const [changed] = await db.select().from(environments).where(eq(environments.id, f.environmentId));
    expect((await realize(f.lease, changed! as Environment)).image).toBe("second");
    // The changed value has a different cache key. Also check a previously warm, unchanged key.
    expect((await realize(other)).statements).toBeGreaterThan(0);
    expect(Date.now() - started).toBeLessThan(15_000);
  }));

  it("10: every repeated grant reads mutable rows; five leased commands produce five access events", async () => {
    const f = await fixture("apiKey", "boat");
    const counts: number[] = [];
    for (let i = 0; i < 5; i++) {
      const { config, statements } = await f.execute();
      expect(config.apiKey === f.original).toBe(true);
      expect(statements).toBeGreaterThan(1);
      counts.push(statements);
    }
    const successes = (await f.audit()).filter(row => row.outcome === "success").length;
    expect(successes).toBe(5);
    console.info("Synthetic leased commands: SQL statements per call", counts, "successful access events", successes);
    const read = () => secretService(db).resolveSecretValue(f.companyId, f.secretId, "latest", {
      consumerType: "environment", consumerId: f.environmentId, actorType: "system", actorId: null, configPath: "apiKey",
    });
    await read();
    const before = databaseStatementCount();
    expect(await read() === f.original).toBe(true);
    // The access-event insert alone would account for one statement, not a mutable grant read.
    const repeated = databaseStatementCount() - before;
    expect(repeated).toBeGreaterThan(1);
    expect(await f.audit()).toHaveLength(7);
    console.info("Repeated direct resolution: SQL statements", repeated);
  });

  it.each(["apiKey", "piHistoryConfig", "nested.key", "list"] as const)("10: secret coverage for %s", async field => {
    const supported = field !== "list";
    const f = await fixture(field, field === "apiKey" || field === "piHistoryConfig" ? "boat" : driver);
    let flagged = false;
    await resolveEnvironmentDriverConfigForRuntime(db, f.companyId, f.environment, {
      onSandboxSecretInput: () => { flagged = true; },
    });
    expect(flagged).toBe(supported);
    for (let i = 0; i < 2; i++) {
      const { config } = await f.execute();
      if (field === "list") {
        expect((config.list as Array<{ secretId: string }>)[0]?.secretId === f.secretId).toBe(true);
        expect(JSON.stringify(config).includes(f.original)).toBe(false);
      } else {
        const value = field === "nested.key" ? (config.nested as { key: string }).key : config[field];
        expect(value === f.original).toBe(true);
      }
    }
    expect(await f.audit()).toHaveLength(supported ? 3 : 0);
  });

  it("13: another company's delivered change invalidates a non-secret entry", () => withDelivery(async () => {
    const f = await fixture(), other = await fixture();
    await f.execute();
    expect((await f.execute()).statements).toBe(0);
    deliver(await other.change("rotate"));
    expect((await f.execute()).statements).toBeGreaterThan(0);
  }));

  it("13: without a transport the same non-secret key expires at the 15 second boundary", async () => {
    const f = await fixture();
    expect(cacheInvalidationBus.getAttachedPeerTransport()).toBeNull();
    await f.execute();
    const populated = Date.now();
    const expiresBy = populated + 15_000;
    expect(await f.change("rotate")).toHaveLength(0);
    expect((await f.execute()).statements).toBe(0);
    // test-budget:allow-sleep: observe the real cache expiry under a missed delivery, without changing the clock.
    await once(AbortSignal.timeout(Math.max(1, expiresBy - Date.now())), "abort");
    const elapsed = Date.now() - populated;
    expect((await f.execute()).statements).toBeGreaterThan(0);
    console.info("First no-transport expiry check (ms after fill):", elapsed);
    expect((await f.execute()).statements).toBe(0);
  }, 30_000);
});
