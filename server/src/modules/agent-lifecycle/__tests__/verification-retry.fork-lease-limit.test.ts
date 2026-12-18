// test-budget:allow-standalone-db: real lifecycle scans and ad-hoc lease accounting, isolated from other workers
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { agents, companies, createDb, environmentLeases, environments, plugins, type Db } from "@paperclipai/db";
import manifest from "../../../../../packages/plugins/paperclip-plugin-fake-sandbox/src/manifest.js";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createAgentLifecycle, configureAgentLifecycle, startAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../../../services/agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../../../services/plugin-worker-manager.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("automatic verification leases", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const manager = createPluginWorkerManager();
  const companyId = randomUUID(), pluginId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-verification-leases-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Verification", issuePrefix: "VER" });
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "paperclip-plugin-fake-sandbox",
      version: manifest.version, status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: fileURLToPath(new URL("../../../../../packages/plugins/paperclip-plugin-fake-sandbox/src/worker.ts", import.meta.url)),
      manifest, config: {}, instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: {}, execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")], env: { TMPDIR: tmpdir() },
    });
  }, 90_000);
  afterAll(async () => { await manager.stopAll(); await database?.cleanup(); });

  async function fixture(holds: string[] = [], pauseReason: string | null = null) {
    // The first-party offline sandbox plugin grants a real ad-hoc lease. The process
    // adapter cannot use a remote target; verification releases it as failed.
    const id = randomUUID(), environmentId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: id, driver: "sandbox",
      status: "active", config: { provider: "fake-plugin", image: "local" } });
    await db.insert(agents).values({ companyId, id, name: id, adapterType: "process",
      defaultEnvironmentId: environmentId, adapterConfig: { command: process.execPath }, status: "paused",
      lifecycleState: "verifying", lifecycleHolds: holds, pauseReason, lifecycleRequiredPluginIds: [],
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 0 } });
    const driver = createLifecycleDriver(db, manager);
    const processOnce = async () => {
      const worker = configureAgentLifecycle(db, driver);
      try { await worker.process(id); } finally { await worker.stop(); }
    };
    const current = async () => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;
    const leases = () => db.select({ run: environmentLeases.heartbeatRunId, status: environmentLeases.status })
      .from(environmentLeases).where(eq(environmentLeases.environmentId, environmentId));
    return { id, driver, processOnce, current, leases };
  }

  it.each([
    { holds: ["manual"], reason: null },
    { holds: [], reason: "manual" },
    { holds: ["setup"], reason: "setup" },
  ])("does not verify a paused hire ($holds / $reason) by scan or direct claim", async ({ holds, reason }) => {
    const f = await fixture(holds, reason);
    const scheduler = startAgentLifecycle(db, f.driver, () => true);
    try {
      expect.soft(await scheduler.hasPending()).toBe(false);
      await scheduler.sweep();
      await f.processOnce();
      expect(await f.leases()).toEqual([]);
      expect((await f.current()).lifecycleOperation?.attempts).toBe(0);
    } finally { await scheduler.stop(); }
  });

  it("verifies an unheld hire despite compatibility status paused, then honors a board pause", async () => {
    const f = await fixture();
    await f.processOnce();
    expect(await f.leases()).toEqual([{ run: null, status: "failed" }]);
    await createAgentLifecycle(db).pauseAgent(f.id);
    await f.processOnce();
    expect((await f.current()).lifecycleState).toBe("paused");
    expect(await f.leases()).toHaveLength(1);
  });
});
