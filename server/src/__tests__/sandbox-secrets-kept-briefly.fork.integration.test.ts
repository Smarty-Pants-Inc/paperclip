import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { companies, companySecretBindings, companySecrets, companySecretVersions, createDb, environments, plugins, secretAccessEvents } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { secretService } from "../services/secrets.js";

// Each step in a sandbox used to read the environment's secrets anew: six statements and two rows in the access log for
// every step. Now a server keeps what it read for a lease for at most 15 seconds. A connection to the sandbox's runner
// takes nothing that is kept: its secrets are read when it is opened, and again at each renewal.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the secrets of a sandbox from step to step", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let otherServer: ReturnType<typeof createDb>;
  const provider = "made-up-sandbox", pluginId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-secrets-kept-");
    db = createDb(database.connectionString, { maxConnections: 4 });
    otherServer = createDb(database.connectionString, { maxConnections: 1 });
    await db.insert(plugins).values({ id: pluginId, pluginKey: "test.made-up-sandbox", packageName: "@test/made-up-sandbox", version: "1.0.0",
      installOrder: 0, status: "ready", manifestJson: {
        id: "test.made-up-sandbox", apiVersion: 1, version: "1.0.0", displayName: "Made up", description: "Made up", author: "Test",
        categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" },
        environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Made up",
          sandboxCapabilities: { runnerWebSocketIngress: true }, configSchema: { type: "object", properties: {
          apiKey: { type: "string", format: "secret-ref" }, historyConfig: { type: "string", format: "secret-ref" },
        } } }],
      } as unknown as PaperclipPluginManifestV1 });
  }, 90_000);
  afterEach(() => { vi.useRealTimers(); });
  afterAll(async () => {
    await otherServer?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function company() {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "Made up", issuePrefix: `K${id.slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    return id;
  }

  /** An environment with two secrets, and one lease of a sandbox in it. */
  async function sandbox() {
    const companyId = await company(), environmentId = randomUUID();
    const create = (name: string) => secretService(db).create(companyId, { name, provider: "local_encrypted", value: `${name} 1` });
    const [apiKey, historyConfig] = [await create("api key"), await create("history config")];
    const config = { provider, apiKey: apiKey.id, historyConfig: historyConfig.id };
    const [environment] = await db.insert(environments).values({ id: environmentId, name: `Made up ${environmentId}`, driver: "sandbox", config }).returning();
    await db.insert(companySecretBindings).values([[apiKey.id, "apiKey"], [historyConfig.id, "historyConfig"]].map(([secretId, configPath]) => ({
      companyId, secretId: secretId!, targetType: "environment", targetId: environmentId, configPath: configPath! })));
    const keys: unknown[] = [], connectionKeys: unknown[] = [];
    const path = "/api/runner/v1/connect/run-1";
    const worker = {
      isRunning: () => true,
      getWorker: () => ({ supportedMethods: ["environmentExecute", "environmentReleaseLease", "environmentRunnerIngressEndpoint"] }),
      call: async (_plugin: string, method: string, params: { config: Record<string, unknown> }) => {
        if (method === "environmentRunnerIngressEndpoint") {
          connectionKeys.push(params.config.apiKey);
          return { kind: "authenticated_websocket", websocketUrl: `wss://made-up.test${path}`, secretHeaders: [], generation: "1" };
        }
        keys.push(params.config.apiKey);
        return { exitCode: 0, signal: null, timedOut: false, stdout: "", stderr: "" };
      },
    } as unknown as PluginWorkerManager;
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });
    const newLease = () => ({ id: randomUUID(), companyId, environmentId, provider, providerLeaseId: "made-up-1", status: "active", releasedAt: null,
      metadata: { ...config, remoteCwd: "/workspace", driver: "sandbox", pluginId, pluginKey: "test.made-up-sandbox", sandboxProviderPlugin: true } }) as unknown as EnvironmentLease;
    const lease = newLease();
    const step = (of: EnvironmentLease = lease, on = runtime) => on.execute({ environment: environment as unknown as Environment, lease: of,
      command: "true", args: [], cwd: "/workspace", env: {} });
    /** A step of an inspection, which only reads. */
    const inspect = () => step(lease, environmentRuntimeService(db, { pluginWorkerManager: worker, readOnlyInspection: true }));
    const check = () => runtime.resolveCapabilities({ environment: environment as unknown as Environment, lease });
    /** Opens a connection to the sandbox's runner. */
    const open = () => runtime.getRunnerIngressEndpoint({ environment: environment as unknown as Environment, lease, port: 43_127, path, runId: "run-1" });
    const reads = async () => (await db.select().from(secretAccessEvents).where(eq(secretAccessEvents.companyId, companyId)))
      .filter(row => row.configPath === "apiKey").length;
    return { companyId, environmentId, apiKey, lease, newLease, step, inspect, check, open, keys, connectionKeys, reads };
  }

  it("are read once for the steps of 15 seconds, and then anew", async () => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    for (let step = 0; step < 10; step++) await f.step();
    expect(f.keys).toEqual(Array(10).fill("api key 1"));
    expect(await f.reads()).toBe(1);
    vi.setSystemTime(Date.now() + 15_000);
    await f.step();
    expect(await f.reads()).toBe(2);
    // Another lease reads for itself.
    await f.step(f.newLease());
    expect(await f.reads()).toBe(3);
  });

  it("have a new value at the very next step", async () => {
    const f = await sandbox();
    await f.step();
    await secretService(db).rotate(f.apiKey.id, { value: "api key 2" });
    await f.step();
    expect(f.keys).toEqual(["api key 1", "api key 2"]);
  });

  const withdrawals: Array<[string, string, (target: ReturnType<typeof createDb>, f: Awaited<ReturnType<typeof sandbox>>) => Promise<unknown>]> = [
    ["a secret set inactive", "Secret is not active", (target, f) =>
      target.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, f.apiKey.id))],
    ["a deleted secret", "Secret not found", (target, f) =>
      target.update(companySecrets).set({ status: "deleted" }).where(eq(companySecrets.id, f.apiKey.id))],
    ["a withdrawn version", "Secret version is not active", (target, f) =>
      target.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.apiKey.id))],
    ["a binding taken away", "Secret is not bound to environment:", (target, f) =>
      target.delete(companySecretBindings).where(eq(companySecretBindings.secretId, f.apiKey.id))],
  ];
  it.each(withdrawals)("stop at the very next step after %s on this server", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    await f.step();
    await withdraw(db, f);
    await expect(f.step()).rejects.toThrow(refusal);
    expect(f.keys).toEqual(["api key 1"]);
  });

  it.each(withdrawals)("stop within 15 seconds after %s on another server", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    await f.step();
    await withdraw(otherServer, f);
    vi.setSystemTime(Date.now() + 14_999);
    await f.step();
    vi.setSystemTime(Date.now() + 1);
    await expect(f.step()).rejects.toThrow(refusal);
    // The refusal isn't kept either: it holds for as long as the secret is away.
    await expect(f.step()).rejects.toThrow(refusal);
    expect(f.keys).toEqual(["api key 1", "api key 1"]);
  });

  it("are dropped when the lease ends", async () => {
    const f = await sandbox();
    await f.step();
    await f.step({ ...f.lease, status: "released", releasedAt: new Date() } as EnvironmentLease);
    await f.step();
    expect(await f.reads()).toBe(3);
  });

  /** Takes a step and holds up its read, at the row it writes into the access log, while `meanwhile` runs. */
  async function slowStep(f: Awaited<ReturnType<typeof sandbox>>, meanwhile: () => Promise<unknown>, take: () => Promise<unknown> = () => f.step()) {
    const holder = createDb(database.connectionString, { maxConnections: 1 });
    try {
      let step!: Promise<unknown>;
      await holder.transaction(async (tx) => {
        await tx.execute(sql`lock table ${secretAccessEvents} in exclusive mode`);
        step = take();
        step.catch(() => undefined); // It is awaited below.
        const giveUpAt = performance.now() + 20_000;
        while (!(await otherServer.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and wait_event_type = 'Lock' and query like 'insert into "secret_access_events"%'`)).length) {
          if (performance.now() > giveUpAt) throw new Error("The read never came to the access log.");
        }
        await meanwhile();
      });
      await step;
    } finally {
      await holder.$client.end({ timeout: 1 });
    }
  }

  it("aren't handed to a later step when their read took longer than 15 seconds", async () => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    await slowStep(f, async () => {
      await otherServer.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, f.apiKey.id));
      vi.setSystemTime(start + 60_000);
    });
    // The step that waited for the read got what it read.
    expect(f.keys).toEqual(["api key 1"]);
    vi.setSystemTime(start + 74_000);
    await expect(f.step()).rejects.toThrow("Secret is not active");
    expect(f.keys).toEqual(["api key 1"]);
    // Nor is the refusal kept: once the other server has switched the secret on again, the next step has it.
    await otherServer.update(companySecrets).set({ status: "active" }).where(eq(companySecrets.id, f.apiKey.id));
    await f.step();
    expect(f.keys).toEqual(["api key 1", "api key 1"]);
  });

  it("have their 15 seconds from before a slow read, not from its end", async () => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    await slowStep(f, async () => {
      await otherServer.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, f.apiKey.id));
      vi.setSystemTime(start + 10_000);
    });
    vi.setSystemTime(start + 14_999);
    await f.step();
    vi.setSystemTime(start + 15_000);
    await expect(f.step()).rejects.toThrow("Secret is not active");
    expect(f.keys).toEqual(["api key 1", "api key 1"]);
  });

  it.each(withdrawals)("open no connection to the runner after %s on another server", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    await f.step();
    await withdraw(otherServer, f);
    vi.setSystemTime(Date.now() + 14_000);
    await expect(f.open()).rejects.toThrow(refusal);
    expect(f.connectionKeys).toEqual([]);
    // This server has now seen the refusal, so the next step doesn't get what was kept either.
    await expect(f.step()).rejects.toThrow(refusal);
    expect(f.keys).toEqual(["api key 1"]);
  });

  it.each(withdrawals)("open no connection after %s on another server while the check before it reads them", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    await expect(slowStep(f, () => withdraw(otherServer, f), f.open)).rejects.toThrow(refusal);
    expect(f.connectionKeys).toEqual([]);
  });

  it.each(withdrawals)("renew no connection after %s on another server, neither at once nor an hour later", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const connection = await f.open();
    await withdraw(otherServer, f);
    await expect(connection.refresh()).rejects.toThrow(refusal);
    vi.setSystemTime(Date.now() + 3_600_000);
    await expect(connection.refresh()).rejects.toThrow(refusal);
    expect(f.connectionKeys).toEqual(["api key 1"]);
  });

  it("have a new value when a connection is renewed an hour later", async () => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const connection = await f.open();
    await secretService(db).rotate(f.apiKey.id, { value: "api key 2" });
    vi.setSystemTime(Date.now() + 3_600_000);
    const renewed = await connection.refresh();
    await secretService(db).rotate(f.apiKey.id, { value: "api key 3" });
    await renewed.refresh();
    expect(f.connectionKeys).toEqual(["api key 1", "api key 2", "api key 3"]);
  });

  it("aren't kept again when a connection is renewed after its lease has ended", async () => {
    const f = await sandbox();
    const connection = await f.open();
    await f.step({ ...f.lease, status: "released", releasedAt: new Date() } as EnvironmentLease);
    await connection.refresh();
    const before = await f.reads();
    await f.step();
    expect(await f.reads()).toBe(before + 1);
  });

  it("are dropped when a check of the sandbox is refused them", async () => {
    const f = await sandbox();
    await f.step();
    await otherServer.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, f.apiKey.id));
    // The check itself passes the refusal over: it only answers what the sandbox can do.
    expect(await f.check()).toMatchObject({ persistentProcessSessions: false });
    await expect(f.step()).rejects.toThrow("Secret is not active");
    expect(f.keys).toEqual(["api key 1"]);
  });

  it("aren't kept by a slow read when a later one was refused meanwhile", async () => {
    const f = await sandbox(), otherCompanyId = await company();
    await slowStep(f, async () => {
      // A read that is refused for this reason doesn't come to the access log, where the slow one stands.
      await otherServer.update(companySecrets).set({ companyId: otherCompanyId }).where(eq(companySecrets.companyId, f.companyId));
      expect(await f.check()).toMatchObject({ persistentProcessSessions: false });
    });
    await expect(f.step()).rejects.toThrow("Secret must belong to same company");
    expect(f.keys).toEqual(["api key 1"]);
  });

  it.each(withdrawals)("stop at the very next step after %s on this server during a slow read", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    await slowStep(f, () => withdraw(db, f));
    await expect(f.step()).rejects.toThrow(refusal);
    expect(f.keys).toEqual(["api key 1"]);
  });

  it("have a new value at the very next step when it came during a slow read", async () => {
    const f = await sandbox();
    await slowStep(f, () => secretService(db).rotate(f.apiKey.id, { value: "api key 2" }));
    await f.step();
    expect(f.keys).toEqual(["api key 1", "api key 2"]);
  });

  it("aren't kept by a slow read when the lease ends meanwhile", async () => {
    const f = await sandbox();
    let last!: Promise<unknown>;
    await slowStep(f, async () => { last = f.step({ ...f.lease, status: "released", releasedAt: new Date() } as EnvironmentLease); });
    await last;
    const before = await f.reads();
    await f.step();
    expect(await f.reads()).toBe(before + 1);
  });

  it("aren't kept by an inspection", async () => {
    const f = await sandbox();
    await f.inspect();
    expect(f.keys).toEqual(["api key 1"]);
    expect(await f.reads()).toBe(0);
    await f.step();
    expect(await f.reads()).toBe(1);
  });

  // No step gets settings whose time is over. Only with the clock set back does a step show whether they are still there.
  it("don't stay when their time is over before they are read", async () => {
    const f = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    await slowStep(f, async () => { vi.setSystemTime(start + 15_000); });
    vi.setSystemTime(start + 1_000);
    await f.step();
    expect(await f.reads()).toBe(2);
  });

  it("don't stay when their time is over and another sandbox takes a step", async () => {
    const f = await sandbox(), other = await sandbox();
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    await f.step();
    vi.setSystemTime(start + 15_000);
    await other.step();
    vi.setSystemTime(start + 1_000);
    await f.step();
    expect(await f.reads()).toBe(2);
  });
});
