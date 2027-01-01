// test-budget:allow-standalone-db: real lifecycle scans and ad-hoc lease accounting, isolated from other workers
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { agents, companies, createDb, environmentLeases, environments, plugins, type Db } from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createAgentLifecycle, configureAgentLifecycle, startAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../../../services/agent-lifecycle-driver.js";
import { agentService } from "../../../services/agents.js";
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
    const source = new URL("../../../../../packages/plugins/paperclip-plugin-fake-sandbox/src/", import.meta.url);
    const { default: manifest }: { default: PaperclipPluginManifestV1 } = await import(new URL("manifest.ts", source).href);
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "paperclip-plugin-fake-sandbox",
      version: manifest.version, status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: fileURLToPath(new URL("./fixtures/unavailable-sandbox-worker.ts", import.meta.url)),
      manifest, config: {}, instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: {}, execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")], env: { TMPDIR: tmpdir() },
    });
  }, 90_000);
  afterAll(async () => { await manager.stopAll(); await database?.cleanup(); });

  async function fixture(holds: string[] = [], pauseReason: string | null = null) {
    // The first-party offline sandbox plugin grants a real ad-hoc lease, then its box does not
    // come up: verification releases the lease as failed, and the outage may end by itself.
    const id = randomUUID(), environmentId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: id, driver: "sandbox",
      status: "active", config: { provider: "fake-plugin", image: "unavailable" } });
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
    // Make only the saved deadline due. Keep the operation id and its progress across worker restarts.
    const due = () => db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} - 'retryAt'` }).where(eq(agents.id, id));
    return { id, environmentId, driver, processOnce, current, leases, due };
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
    expect(await f.current()).toMatchObject({ lifecycleState: "paused", lifecycleOperation: { attempts: 0, resumeState: "verifying" } });
    expect(await f.leases()).toHaveLength(1);
  });

  it("backs off, stops creating boxes across restarts and exposes an actionable Retry", async () => {
    const f = await fixture();
    for (const minutes of [1, 2, 4, 8, 10]) {
      await f.processOnce();
      const row = await f.current();
      expect(Date.parse(row.lifecycleOperation!.retryAt!) - row.updatedAt.getTime()).toBe(minutes * 60_000);
      expect(await agentService(db).getById(f.id)).toHaveProperty("lifecycleEnvironmentRetryAt", row.lifecycleOperation!.retryAt);
      await f.processOnce();
      expect((await f.current()).lifecycleOperation).toEqual(row.lifecycleOperation);
      await f.due();
    }
    await f.processOnce();
    const held = await f.current();
    await f.due();
    await f.processOnce();
    expect(await f.leases()).toEqual(Array(6).fill({ run: null, status: "failed" }));
    expect(held.lifecycleOperation).toMatchObject({ retryRequired: true, failureCode: "test_environment_unavailable" });
    expect(held.lifecycleOperation).not.toHaveProperty("retryAt");
    const detail = await agentService(db).getById(f.id);
    expect(detail?.lifecycleError).toContain("Retry now");
    expect(detail?.lifecycleError).not.toContain("retry automatically");
    expect(detail).not.toHaveProperty("lifecycleEnvironmentRetryAt");
    expect(detail).not.toHaveProperty("lifecycleOperation");
    await createAgentLifecycle(db).retry(f.id);
    await f.processOnce();
    expect(await f.leases()).toHaveLength(7);
    expect((await f.current()).lifecycleOperation).toMatchObject({ unavailablePasses: 1 });
  });

  it("parks an already exhausted outage before another lease, then honors configuration repair", async () => {
    const f = await fixture();
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} ||
      '{"attempts":79,"unavailablePasses":79,"retryAt":"2000-01-01T00:00:00Z"}'::jsonb` }).where(eq(agents.id, f.id));
    await f.processOnce();
    expect(await f.leases()).toEqual([]);
    expect((await f.current()).lifecycleOperation?.retryRequired).toBe(true);
    await createAgentLifecycle(db).updateConfiguration(f.id, { adapterConfig: { command: process.execPath, cwd: process.cwd() } });
    await f.processOnce();
    expect((await f.current()).lifecycleOperation).toMatchObject({ unavailablePasses: 1 });
    expect(await f.leases()).toHaveLength(1);
  });

  it.each(["repair", "retry"])("honors a %s committed by an older server just before upgrade", async action => {
    const f = await fixture();
    // Old servers cleared the error and deadline but kept the outage counter.
    // An execution edit started a new operation; Retry retained the claim count.
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} ||
      jsonb_build_object('attempts', ${action === "repair" ? 0 : 79}::int, 'unavailablePasses', 79)` }).where(eq(agents.id, f.id));
    await f.processOnce();
    expect(await f.leases()).toEqual([{ run: null, status: "failed" }]);
    const row = await f.current();
    expect(row.lifecycleOperation).toMatchObject({ unavailablePasses: 1 });
    expect(row.lifecycleOperation?.retryRequired).toBeUndefined();
    expect(Date.parse(row.lifecycleOperation!.retryAt!) - row.updatedAt.getTime()).toBe(60_000);
  });

  it("survives a short outage even with two prior generic failures, and completes the hire", async () => {
    const f = await fixture();
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} ||
      '{"attempts":79,"verificationFailures":2}'::jsonb` }).where(eq(agents.id, f.id));
    for (let attempt = 0; attempt < 5; attempt++) {
      await f.processOnce();
      expect((await f.current()).lifecycleOperation?.verificationFailures).toBe(2);
      await f.due();
    }
    expect(await f.leases()).toHaveLength(5);
    // Restore a usable target without starting a new lifecycle operation.
    await db.update(agents).set({ defaultEnvironmentId: null }).where(eq(agents.id, f.id));
    await f.processOnce();
    expect(await f.current()).toMatchObject({ status: "idle", lifecycleState: "ready", lifecycleError: null });
  });

  it("also bounds an environment that is refused before any box, without spending generic test failures", async () => {
    const f = await fixture();
    // The built-in probe-only provider is refused by environment selection before allocation.
    await db.update(environments).set({ config: { provider: "fake", image: "local" } }).where(eq(environments.id, f.environmentId));
    for (let attempt = 0; attempt < 6; attempt++) {
      await f.processOnce();
      await f.due();
    }
    await f.processOnce();
    const row = await f.current();
    expect(row.lifecycleOperation).toMatchObject({ attempts: 6, retryRequired: true });
    expect(row.lifecycleOperation?.verificationFailures).toBeUndefined();
    expect(row.lifecycleError).toContain("Retry now");
    expect(row.lifecycleError).not.toContain("retry automatically");
  });

  it("stops after six checks that time out, and after six unknown faults, and shows no environment wait for them", async () => {
    const folder = await fs.mkdtemp(path.join(tmpdir(), "paperclip-slow-check-"));
    await fs.writeFile(path.join(folder, "claude"), `#!/bin/sh\ncase " $* " in *" --version "*) echo "99.0.0 (Claude Code)"; exit;; esac\nexec sleep 60\n`, { mode: 0o755 });
    vi.stubEnv("PATH", `${folder}:${process.env.PATH}`);
    try {
      for (const [adapterType, adapterConfig, error] of [
        ["claude_local", { engine: "cli", command: "claude", cwd: folder, helloProbeTimeoutSec: 1, env: { ANTHROPIC_API_KEY: "made-up" } }, "timed out each time"],
        // A secret that is gone: the check throws before it starts.
        ["process", { command: process.execPath, env: { TOKEN: { type: "secret_ref", secretId: randomUUID() } } }, "could not be completed"],
      ] as const) {
        const f = await fixture();
        await db.update(agents).set({ adapterType, adapterConfig, defaultEnvironmentId: null }).where(eq(agents.id, f.id));
        for (let attempt = 0; attempt < 7; attempt++) {
          await f.processOnce();
          expect.soft(await agentService(db).getById(f.id)).not.toHaveProperty("lifecycleEnvironmentRetryAt");
          await f.due();
        }
        const { lifecycleOperation, lifecycleError } = await f.current();
        expect(lifecycleOperation, `${adapterType}: ${lifecycleError}`).toMatchObject({ attempts: 6, retryRequired: true });
        expect(lifecycleError).toContain(error);
        expect(lifecycleError).toContain("Retry now");
      }
    } finally { vi.unstubAllEnvs(); await fs.rm(folder, { recursive: true, force: true }); }
  }, 120_000);

  it("lets Resume lift a hold saved during the check, and then checks the agent", async () => {
    const f = await fixture(["manual"], "manual");
    await f.processOnce();
    expect(await f.leases()).toEqual([]);
    await createAgentLifecycle(db).resumeAgent(f.id);
    expect(await f.current()).toMatchObject({ lifecycleState: "verifying", lifecycleHolds: [], pauseReason: null });
    await f.processOnce();
    expect(await f.leases()).toHaveLength(1);
  });

  it.each(["budget", "company_paused", "setup"])("keeps a %s pause that only its reason records", async reason => {
    const f = await fixture([], reason);
    await createAgentLifecycle(db).resumeAgent(f.id).catch(() => null);
    expect(await f.current()).toMatchObject({ lifecycleState: "verifying", pauseReason: reason });
    await f.processOnce();
    expect(await f.leases()).toEqual([]);
  });
});
