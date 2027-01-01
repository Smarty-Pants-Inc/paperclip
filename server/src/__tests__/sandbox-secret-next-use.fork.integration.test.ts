import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, companySecretBindings, companySecrets, createDb, environmentLeases, environments, plugins, secretAccessEvents } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Somebody changes or takes away the key of a sandbox provider while a box is in use. The very next command uses the
// new key or is refused, also when the change was made on another server and no message about it arrives: the key is
// read anew for each command, and each reading is on record. secret-binding-and-sandbox-config-cache.test.ts expects
// the value to be remembered between commands and read from the database no more.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the key of a sandbox in use", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  /** Two servers on one database. They share no memory, and nothing tells one what the other changed. */
  let here: ReturnType<typeof createDb>, elsewhere: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-secret-next-use-");
    here = createDb(database.connectionString, { maxConnections: 4 });
    elsewhere = createDb(database.connectionString, { maxConnections: 2 });
  }, 90_000);
  afterAll(async () => {
    await here?.$client.end({ timeout: 1 });
    await elsewhere?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function box() {
    const companyId = randomUUID(), pluginId = randomUUID(), environmentId = randomUUID();
    await here.insert(companies).values({ id: companyId, name: "Box", issuePrefix: `B${companyId.slice(0, 6).toUpperCase()}` });
    await here.insert(plugins).values({ id: pluginId, pluginKey: `test.box-${pluginId}`, packageName: "@test/box", version: "1.0.0", apiVersion: 1,
      installOrder: 1, status: "ready", categories: ["connector"], manifestJson: { id: `test.box-${pluginId}`, apiVersion: 1, version: "1.0.0",
        displayName: "Box", description: "Box", author: "Test", categories: ["connector"], capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "worker.js" }, environmentDrivers: [{ driverKey: "box", kind: "sandbox_provider", displayName: "Box",
          configSchema: { type: "object", properties: { apiKey: { type: "string", format: "secret-ref" } } } }] } as unknown as PaperclipPluginManifestV1 });
    const secret = await secretService(here).create(companyId, { name: "box key", provider: "local_encrypted", value: "key 1" });
    const config = { provider: "box", apiKey: secret.id, reuseLease: false };
    const [environment] = await here.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox",
      status: "active", config }).returning();
    await here.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "environment", targetId: environmentId, configPath: "apiKey" });
    const [lease] = await here.insert(environmentLeases).values({ companyId, environmentId, status: "active", leasePolicy: "ephemeral",
      provider: "box", providerLeaseId: `box-${environmentId}`, metadata: { ...config, sandboxProviderPlugin: true, pluginId } }).returning();

    // The provider is the outside party: it notes the key each command came with.
    const keys: unknown[] = [];
    const runtime = environmentRuntimeService(here, { pluginWorkerManager: {
      isRunning: () => true,
      getWorker: () => ({ status: "running", supportedMethods: ["environmentExecute"] }),
      call: async (_plugin: string, _method: string, params: { config?: { apiKey?: string } }) => {
        keys.push(params.config?.apiKey);
        return { exitCode: 0, timedOut: false, stdout: "ok", stderr: "" };
      },
    } as unknown as PluginWorkerManager });
    const command = () => runtime.execute({ environment: environment as unknown as Environment, lease: lease as unknown as EnvironmentLease,
      command: "echo", args: ["hello"] });
    const readings = async () => (await here.select().from(secretAccessEvents)
      .where(and(eq(secretAccessEvents.companyId, companyId), eq(secretAccessEvents.secretId, secret.id)))).map((row) => row.outcome);
    return { companyId, environmentId, secret, keys, command, readings };
  }

  it("uses a key changed on another server with the next command, and records every reading", async () => {
    const f = await box();
    await f.command();
    await f.command();
    await secretService(elsewhere).rotate(f.secret.id, { value: "key 2" });
    await f.command();
    await secretService(here).rotate(f.secret.id, { value: "key 3" });
    await f.command();
    expect(f.keys).toEqual(["key 1", "key 1", "key 2", "key 3"]);
    expect(await f.readings()).toEqual(["success", "success", "success", "success"]);
  });

  it.each(["binding removed", "key disabled"] as const)("sends no command after the %s on another server", async (change) => {
    const f = await box();
    await f.command();
    if (change === "binding removed") await elsewhere.delete(companySecretBindings).where(eq(companySecretBindings.targetId, f.environmentId));
    else await elsewhere.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, f.secret.id));
    const refused = await f.command().then(() => null, (error: Error) => error.message);
    expect(refused).toMatch(change === "binding removed" ? /not bound/i : /not active|disabled/i);
    expect(refused).not.toContain("key 1");
    expect(f.keys).toEqual(["key 1"]);
  });
});
