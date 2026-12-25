import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  companySecretBindings,
  companySecrets,
  companySecretVersions,
  createDb,
  environments,
  heartbeatRuns,
  issues,
  plugins,
  secretAccessEvents,
} from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveEnvironmentDriverConfigForRuntime } from "../services/environment-config.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { secretService } from "../services/secrets.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the secrets of a sandbox environment", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const provider = "made-up-sandbox";
  const pluginId = randomUUID();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-sandbox-secrets-");
    db = createDb(database.connectionString, { maxConnections: 4 });
    await db.insert(plugins).values({ id: pluginId, pluginKey: "test.made-up-sandbox", packageName: "@test/made-up-sandbox", version: "1.0.0",
      installOrder: 0, status: "ready", manifestJson: {
        id: "test.made-up-sandbox", apiVersion: 1, version: "1.0.0", displayName: "Made up", description: "Made up", author: "Test",
        categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" },
        environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Made up", configSchema: { type: "object", properties: {
          apiKey: { type: "string", format: "secret-ref" }, historyConfig: { type: "string", format: "secret-ref" },
        } } }],
      } as unknown as PaperclipPluginManifestV1 });
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function company() {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "Made up", issuePrefix: `S${id.slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    return id;
  }

  /** One environment with two secrets. */
  async function sandbox() {
    const companyId = await company();
    const create = (name: string) => secretService(db).create(companyId, { name, provider: "local_encrypted", value: `${name} 1` });
    const [apiKey, historyConfig] = [await create("api key"), await create("history config")];
    const environmentId = randomUUID();
    const config = { provider, apiKey: apiKey.id, historyConfig: historyConfig.id };
    await db.insert(environments).values({ id: environmentId, name: `Made up ${environmentId}`, driver: "sandbox", config });
    await db.insert(companySecretBindings).values([[apiKey.id, "apiKey"], [historyConfig.id, "historyConfig"]].map(([secretId, configPath]) => ({
      companyId, secretId: secretId!, targetType: "environment", targetId: environmentId, configPath: configPath! })));
    const use = async (used: Record<string, unknown> = config) => (await resolveEnvironmentDriverConfigForRuntime(
      db, companyId, { id: environmentId, driver: "sandbox", config: used })).config as unknown as Record<string, unknown>;
    // The log says who read what, and what came of it.
    const log = async () => (await db.select().from(secretAccessEvents).where(eq(secretAccessEvents.companyId, companyId)))
      .map(row => `${row.configPath} ${row.version} ${row.outcome}${row.errorCode ? ` ${row.errorCode}` : ""}`).sort();
    expect(await use()).toMatchObject({ apiKey: "api key 1", historyConfig: "history config 1" });
    expect(await log()).toEqual(["apiKey 1 success", "historyConfig 1 success"]);
    await db.delete(secretAccessEvents).where(eq(secretAccessEvents.companyId, companyId));
    return { companyId, environmentId, config, apiKey, historyConfig, use, log };
  }

  const changeSecret = (id: string, patch: Partial<typeof companySecrets.$inferInsert>) =>
    db.update(companySecrets).set(patch).where(eq(companySecrets.id, id));

  // Each change is made past the service, as another server makes it: nothing in this process is told of it.
  it.each([
    ["a secret set inactive", { code: "secret_inactive", message: "Secret is not active" },
      (f: Awaited<ReturnType<typeof sandbox>>) => changeSecret(f.apiKey.id, { status: "disabled" })],
    ["a deleted secret", { code: "secret_deleted", message: "Secret not found" },
      (f: Awaited<ReturnType<typeof sandbox>>) => changeSecret(f.apiKey.id, { status: "deleted" })],
    ["a withdrawn version", { code: "version_inactive", message: "Secret version is not active" },
      (f: Awaited<ReturnType<typeof sandbox>>) => db.update(companySecretVersions).set({ revokedAt: new Date() })
        .where(eq(companySecretVersions.secretId, f.apiKey.id))],
    ["a version that is gone", { code: "version_missing", message: "Secret version not found" },
      (f: Awaited<ReturnType<typeof sandbox>>) => db.delete(companySecretVersions).where(eq(companySecretVersions.secretId, f.apiKey.id))],
    ["a binding taken away", { code: "binding_missing", message: "Secret is not bound to environment:" },
      (f: Awaited<ReturnType<typeof sandbox>>) => db.delete(companySecretBindings).where(eq(companySecretBindings.secretId, f.apiKey.id))],
    ["a secret that moved to 1Password", { code: "provider_unavailable", message: "The 1Password provider is not ready on this server" },
      (f: Awaited<ReturnType<typeof sandbox>>) => changeSecret(f.apiKey.id, { provider: "onepassword", externalRef: `op://${"v".repeat(26)}/${"i".repeat(26)}/credential` })],
  ])("%s stops working at the next use", async (_name, refusal, withdraw) => {
    const f = await sandbox();
    await withdraw(f);
    const error = await f.use().then(() => new Error("The secret was served"), (thrown: Error & { code?: string; details?: { code?: string } }) => thrown);
    expect(error.message).toContain(refusal.message);
    expect("code" in error ? error.code : "details" in error && error.details?.code).toBe(refusal.code);
    // The other secret of the same use was read, and the log says so.
    await expect.poll(f.log).toEqual([`apiKey 1 failure ${refusal.code}`, "historyConfig 1 success"]);
  });

  it("uses a new value at the next use", async () => {
    const f = await sandbox();
    const [version] = await db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, f.historyConfig.id));
    await secretService(db).rotate(f.historyConfig.id, { value: "history config 2" });
    expect(version!.version).toBe(1);
    expect(await f.use()).toMatchObject({ apiKey: "api key 1", historyConfig: "history config 2" });
    expect(await f.log()).toEqual(["apiKey 1 success", "historyConfig 2 success"]);
  });

  it("refuses another company's secret, a secret that doesn't exist, and a secret at another's place", async () => {
    const f = await sandbox();
    const foreign = await secretService(db).create(await company(), { name: "foreign", provider: "local_encrypted", value: "foreign" });
    await expect(f.use({ ...f.config, apiKey: foreign.id })).rejects.toThrow("Secret must belong to same company");
    await expect(f.use({ ...f.config, apiKey: randomUUID() })).rejects.toThrow("Secret not found");
    await expect(f.use({ ...f.config, apiKey: f.historyConfig.id })).rejects.toThrow("Secret is not bound to environment:");
  });

  it("reads both secrets with one question and writes the log with one insert", async () => {
    const f = await sandbox();
    const calls: string[] = [];
    const client = db.$client as unknown as { unsafe: (...args: unknown[]) => unknown };
    const unsafe = client.unsafe;
    client.unsafe = function (this: unknown, ...args: unknown[]) { calls.push(String(args[0])); return unsafe.apply(client, args); };
    try {
      for (let use = 0; use < 10; use++) await f.use();
    } finally { client.unsafe = unsafe; }
    const ofSecrets = calls.filter(query => /"company_secret|"secret_access_events"/.test(query));
    console.info(`[ten uses of two secrets] ${ofSecrets.length} calls`);
    expect(await f.log()).toHaveLength(20);
    expect(ofSecrets).toHaveLength(20);
  });

  it("lets a step in the sandbox finish while others hold the run and the task, and gives the step after a withdrawal no secret", async () => {
    const f = await sandbox();
    const agentId = randomUUID();
    const runId = randomUUID();
    const issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId: f.companyId, name: "Made up", role: "engineer", status: "active",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId: f.companyId, title: "Made up", status: "in_progress", priority: "medium" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId, status: "running", invocationSource: "manual" });
    const steps: Array<Record<string, unknown>> = [];
    const worker = {
      isRunning: () => true,
      getWorker: () => ({ supportedMethods: ["environmentExecute", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"] }),
      call: vi.fn(async (_plugin: string, method: string, params: { config: Record<string, unknown> }) => {
        if (method === "environmentAcquireLease") return { providerLeaseId: "made-up-1", metadata: { ...f.config, remoteCwd: "/workspace" } };
        if (method !== "environmentExecute") throw new Error(`Unexpected method: ${method}`);
        steps.push(params.config);
        return { exitCode: 0, signal: null, timedOut: false, stdout: "", stderr: "" };
      }),
    } as unknown as PluginWorkerManager;
    const environment = (await db.select().from(environments).where(eq(environments.id, f.environmentId)))[0] as unknown as Environment;
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });
    const { lease } = await runtime.acquireRunLease({ companyId: f.companyId, environment, issueId, heartbeatRunId: runId,
      persistedExecutionWorkspace: null });
    expect(lease).toMatchObject({ issueId, heartbeatRunId: runId });
    const step = () => runtime.execute({ environment, lease, command: "true", args: [], cwd: "/workspace", env: {} });

    // A log row that named the run or the task would wait here: its foreign keys lock their rows.
    const other = createDb(database.connectionString, { maxConnections: 1 });
    try {
      await other.transaction(async tx => {
        await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        await step();
      });
    } finally { await other.$client.end({ timeout: 1 }); }
    expect(steps).toEqual([expect.objectContaining({ apiKey: "api key 1", historyConfig: "history config 1" })]);

    await changeSecret(f.apiKey.id, { status: "disabled" });
    await expect(step()).rejects.toThrow("Secret is not active");
    expect(steps).toHaveLength(1);
  });
});
