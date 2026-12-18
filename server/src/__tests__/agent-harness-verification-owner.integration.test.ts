import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agents, companies, environmentLeases, environments, plugins, sandboxCreationOperations, secretAccessEvents } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it } from "vitest";
import manifest from "../../../packages/plugins/sandbox-providers/daytona/src/manifest.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { agentEnvironmentTestService } from "../services/agent-environment-test.js";
import { collectEnvironmentSecretRefs, resolveEnvironmentDriverConfigForRuntime } from "../services/environment-config.js";
import { secretService } from "../services/secrets.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("verification of a saved sandbox binding", () => {
  const ctx = useEmbeddedPostgres("lifecycle-environment-owner-");
  const manager = createPluginWorkerManager();
  beforeAll(async () => {
    // Use a real provider schema. No external worker is started or needed to resolve a configuration.
    await ctx.db.insert(plugins).values({ id: randomUUID(), pluginKey: manifest.id, packageName: manifest.id,
      version: manifest.version, status: "ready", manifestJson: manifest });
  });
  afterAll(async () => { await manager.stopAll(); });

  it.each([false, true])("asks for configuration when a sandbox binding is not usable here (explicit: %s)", async explicit => {
    const db = ctx.db;
    const owner = randomUUID(), companyId = randomUUID();
    for (const id of [owner, companyId]) {
      await db.insert(companies).values({ id, name: "Verification", issuePrefix: `V${id.slice(0, 7)}` });
    }
    const secrets = secretService(db);
    const value = randomUUID();
    const ref = await secrets.create(owner, { name: "Sandbox access", provider: "local_encrypted", value });
    const [env] = await db.insert(environments).values({ name: `Verification ${randomUUID()}`, driver: "sandbox",
      config: { provider: "daytona", apiKey: ref.id, image: "test" } }).returning();
    const environment = { id: env!.id, driver: "sandbox" as const, config: env!.config };
    await secrets.replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment }));
    await instanceSettingsService(db).update({ defaultEnvironmentId: environment.id });
    const resolves = (id: string) => resolveEnvironmentDriverConfigForRuntime(db, id, environment)
      .then(result => result.driver === "sandbox" && "apiKey" in result.config && result.config.apiKey === value, () => false);
    expect(await resolves(owner)).toBe(true);
    expect(await resolves(companyId)).toBe(false);
    // The public error is unchanged. The machine-readable reason is only for the lifecycle worker.
    const refusal = await resolveEnvironmentDriverConfigForRuntime(db, companyId, environment)
      .then(() => null, (error: Error & { status?: number; details?: unknown }) => ({ status: error.status,
        message: error.message, details: error.details, codeInJson: JSON.stringify(error).includes("environment_secret_company_mismatch") }));
    expect(refusal).toEqual({ status: 422, message: "Secret must belong to same company", details: undefined, codeInJson: false });
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    try {
      const lifecycle = createAgentLifecycle(db);
      const agent = await lifecycle.requestHire(companyId, { name: "Remote runner", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, defaultEnvironmentId: explicit ? environment.id : null });
      await worker.process(agent.id);
      const current = async () => (await db.select().from(agents).where(eq(agents.id, agent.id)))[0]!;
      const row = await current();
      expect(row.lifecycleState).toBe("verifying");
      expect(row.lifecycleOperation).toMatchObject({ retryRequired: true, failureCode: "environment_secret_company_mismatch" });
      expect(row.lifecycleOperation?.retryAt).toBeUndefined();
      expect(row.lifecycleError).toContain("secret belongs to another company");
      expect(row.lifecycleError).toContain("Retry now");
      expect(row.lifecycleError).not.toContain("retry automatically");
      const diagnostic = JSON.stringify([row.lifecycleOperation, row.lifecycleError]);
      expect([value, ref.id, owner].some(item => diagnostic.includes(item))).toBe(false);
      await worker.sweep();
      expect((await current()).lifecycleOperation?.attempts).toBe(row.lifecycleOperation?.attempts);
      expect(await db.select({ id: environmentLeases.id }).from(environmentLeases).where(eq(environmentLeases.companyId, companyId))).toHaveLength(0);
      expect(await db.select({ id: sandboxCreationOperations.id }).from(sandboxCreationOperations).where(eq(sandboxCreationOperations.companyId, companyId))).toHaveLength(0);
      expect(await db.select({ id: secretAccessEvents.id }).from(secretAccessEvents).where(and(
        eq(secretAccessEvents.companyId, companyId), eq(secretAccessEvents.outcome, "success"),
      ))).toHaveLength(0);
      // The ordinary Test still returns a diagnostic without a host fallback, and no permission changed.
      const target = await agentEnvironmentTestService(db, manager).resolveAdapterTestExecutionContext({ companyId,
        agentId: agent.id, adapterType: agent.adapterType, environmentId: environment.id });
      try {
        expect(target.executionTarget).toBeNull();
        expect(target.fallbackChecks.map(check => check.code)).toEqual(["environment_lease_acquire_failed"]);
      } finally { await target.release(); }
      expect(await resolves(owner)).toBe(true);
      expect(await resolves(companyId)).toBe(false);

      // Changing to a compatible environment with an offline provider clears the hold and restores automatic retry.
      const [replacement] = await db.insert(environments).values({ name: `Offline ${randomUUID()}`, driver: "sandbox",
        config: { provider: "offline-provider", image: "test" } }).returning();
      await lifecycle.updateConfiguration(agent.id, { defaultEnvironmentId: replacement!.id });
      await worker.process(agent.id);
      const changed = await current();
      expect(changed.lifecycleOperation?.retryRequired).toBeUndefined();
      expect(changed.lifecycleOperation?.retryAt).toBeTruthy();
      expect(changed.lifecycleError).toContain("retry automatically");
    } finally { await worker.stop(); }
  });
});
