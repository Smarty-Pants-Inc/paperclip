import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { agents, companies, environmentLeases, environments, plugins } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it } from "vitest";
import manifest from "../../../packages/plugins/paperclip-plugin-fake-sandbox/src/manifest.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { agentEnvironmentTestService } from "../services/agent-environment-test.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("verification with inherited environments", () => {
  const ctx = useEmbeddedPostgres("lifecycle-inherited-environment-");
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  beforeAll(async () => {
    // The bundled provider runs in a child process and allocates only temporary directories.
    await ctx.db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: manifest.id, version: manifest.version,
      status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: fileURLToPath(new URL("../../../packages/plugins/paperclip-plugin-fake-sandbox/src/worker.ts", import.meta.url)),
      execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      manifest, config: {}, instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1, hostHandlers: {}, autoRestart: false, env: { TMPDIR: tmpdir() },
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  async function defaults(driver: "sandbox" | "ssh", provider = "fake-plugin") {
    const db = ctx.db;
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Verification", issuePrefix: `V${companyId.slice(0, 7)}` });
    const [env] = await db.insert(environments).values({ name: `Verification ${randomUUID()}`, driver,
      config: driver === "sandbox" ? { provider, image: "test" } : {} }).returning();
    await instanceSettingsService(db).update({ defaultEnvironmentId: env!.id });
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    const current = async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;
    return { companyId, worker, current, environmentId: env!.id, lifecycle: createAgentLifecycle(db) };
  }

  it.each(["sandbox", "ssh"] as const)("asks for a compatible environment instead of retrying a local process on an inherited %s", async driver => {
    const { db } = ctx;
    const { companyId, worker, current, environmentId, lifecycle } = await defaults(driver);
    try {
      const agent = await lifecycle.requestHire(companyId, { name: "Local process", adapterType: "process",
        adapterConfig: { command: "true", cwd: tmpdir() } });
      await worker.process(agent.id);
      const blocked = await current(agent.id);
      expect(blocked.defaultEnvironmentId).toBeNull();
      expect(await agentEnvironmentTestService(db, manager).resolveAdapterTestEnvironmentId(companyId, null)).toBe(environmentId);
      expect(blocked.lifecycleState).toBe("verifying");
      expect(blocked.lifecycleOperation).toMatchObject({ retryRequired: true, failureCode: "environment_target_unsupported" });
      expect(blocked.lifecycleOperation?.retryAt).toBeUndefined();
      expect(blocked.lifecycleError).toMatch(/does not support.*Retry now/);
      expect(blocked.lifecycleError).not.toContain("retry automatically");
      await worker.sweep();
      expect((await current(agent.id)).lifecycleOperation?.attempts).toBe(blocked.lifecycleOperation?.attempts);
      expect(await db.select({ id: environmentLeases.id }).from(environmentLeases).where(eq(environmentLeases.companyId, companyId))).toHaveLength(0);

      // Changing just the agent's selection makes the same command eligible, without changing the instance default.
      const [local] = await db.select().from(environments).where(eq(environments.driver, "local"));
      await lifecycle.updateConfiguration(agent.id, { defaultEnvironmentId: local!.id });
      await worker.process(agent.id);
      const ready = await current(agent.id);
      expect(ready).toMatchObject({ lifecycleState: "ready", lifecycleError: null });
      expect(ready.lifecycleOperation ?? {}).not.toHaveProperty("failureCode");
    } finally { await worker.stop(); }
  });

  it("continues automatic recovery when a supported sandbox provider is unavailable", async () => {
    const { companyId, worker, current, lifecycle } = await defaults("sandbox", "offline-provider");
    try {
      const agent = await lifecycle.requestHire(companyId, { name: "Remote runner", adapterType: "codex_local" });
      await worker.process(agent.id);
      const waiting = await current(agent.id);
      expect(waiting.lifecycleState).toBe("verifying");
      expect(waiting.lifecycleOperation?.retryRequired).toBeUndefined();
      expect(waiting.lifecycleOperation?.retryAt).toBeTruthy();
      expect(waiting.lifecycleError).toContain("retry automatically");
    } finally { await worker.stop(); }
  });
});
