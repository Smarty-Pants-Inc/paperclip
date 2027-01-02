import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environments, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../../../services/agent-lifecycle-driver.js";
import { agentEnvironmentTestService } from "../../../services/agent-environment-test.js";
import { instanceSettingsService } from "../../../services/instance-settings.js";

// Agent verification whose test environment is unavailable keeps the reason: which environment check
// refused the test is saved on the lifecycle operation with the failure code, and the person-facing message
// says it in fixed words. Each case is a real environment that refuses the test: managed-sandbox-only with no
// active managed sandbox, and an SSH environment whose target cannot be built. Real PostgreSQL, the real
// lifecycle worker and store, and the real lifecycle driver (agent-harness-verification); no mocks.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("verification keeps why its test environment is unavailable", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const workers: Array<{ stop(): Promise<void> }> = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("verification-environment-reason-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, 90_000);
  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    await instanceSettingsService(db).updateExperimental({ enableManagedSandboxOnly: false } as never);
  });
  afterAll(async () => { await database?.cleanup(); });

  const localEnvironment = async () => {
    const [local] = await db.select().from(environments).where(eq(environments.driver, "local"));
    return local?.id ?? (await db.insert(environments).values({ name: "Local", driver: "local" }).returning())[0]!.id;
  };

  async function hire(environmentId: string) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Environment reason", issuePrefix: `R${companyId.slice(0, 7)}` });
    const driver = createLifecycleDriver(db, {} as never);
    const work = configureAgentLifecycle(db, { requiredPluginIds: async () => [], runPlugin: async () => "complete" as const,
      runHost: driver.runHost });
    workers.push(work);
    const hired = await createAgentLifecycle(db).requestHire(companyId, { name: "Environment reason",
      adapterType: "process", adapterConfig: { command: "true", cwd: tmpdir() } } as never);
    await db.update(agents).set({ defaultEnvironmentId: environmentId }).where(eq(agents.id, hired.id));
    // Precondition: the real test-context resolver refuses this environment, and with which check.
    const target = await agentEnvironmentTestService(db).resolveAdapterTestExecutionContext({ agentId: hired.id, companyId,
      adapterType: "process", environmentId });
    await target.release();
    const current = async () => (await db.select().from(agents).where(eq(agents.id, hired.id)))[0]!;
    const pass = async () => {
      await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} - 'retryAt'` }).where(eq(agents.id, hired.id));
      await work.process(hired.id);
      return current();
    };
    return { companyId, agentId: hired.id, work, current, pass, refusedBy: target.fallbackChecks.map(check => check.code) };
  }

  it.each([
    {
      name: "managed-sandbox-only with no active managed sandbox",
      check: "managed_sandbox_unavailable",
      sentence: "This instance runs agents only in its managed sandbox, and no active managed sandbox exists.",
      environment: async () => {
        await db.update(environments).set({ status: "archived" }).where(eq(environments.driver, "sandbox"));
        await instanceSettingsService(db).updateExperimental({ enableManagedSandboxOnly: true } as never);
        return localEnvironment();
      },
    },
    {
      name: "an SSH environment whose target cannot be built",
      check: "environment_target_unavailable",
      sentence: "Paperclip could not find a connection target for the agent's environment.",
      environment: async () => (await db.insert(environments).values({ name: `SSH ${randomUUID().slice(0, 8)}`, driver: "ssh",
        config: {} }).returning())[0]!.id,
    },
  ])("names the check for $name, on every automatic retry, and Retry clears it", async ({ check, sentence, environment }) => {
    const f = await hire(await environment());
    expect(f.refusedBy, "the environment refuses the test with this check").toEqual([check]);
    for (let attempt = 1; attempt <= 2; attempt++) {
      const row = await f.pass();
      expect(row.lifecycleState).toBe("verifying");
      expect(row.lifecycleOperation, `pass ${attempt} keeps the reason`).toMatchObject({
        failureCode: "test_environment_unavailable", environmentCheck: check });
      expect(row.lifecycleOperation?.retryRequired, "a transient wait still retries by itself").toBeUndefined();
      // The person-facing message says why, in fixed words, and that Paperclip keeps retrying.
      expect(row.lifecycleError).toContain(sentence);
      expect(row.lifecycleError).toContain("Paperclip will retry automatically.");
    }
    // Observe Retry's committed change before another verification can write a fresh failure.
    await f.work.stop();
    await createAgentLifecycle(db).retry(f.agentId);
    const retried = await f.current();
    expect(retried.lifecycleError).toBeNull();
    expect(retried.lifecycleOperation).not.toHaveProperty("failureCode");
    expect(retried.lifecycleOperation).not.toHaveProperty("environmentCheck");
  }, 120_000);

  it.each(["an automatic retry", "a person's Retry now"] as const)(
    "guard: once the environment is available, %s verifies the agent and keeps no stale reason", async (how) => {
    await db.update(environments).set({ status: "archived" }).where(eq(environments.driver, "sandbox"));
    await instanceSettingsService(db).updateExperimental({ enableManagedSandboxOnly: true } as never);
    const f = await hire(await localEnvironment());
    expect((await f.pass()).lifecycleState).toBe("verifying");
    await instanceSettingsService(db).updateExperimental({ enableManagedSandboxOnly: false } as never);
    if (how === "a person's Retry now") {
      // The store command the Retry now route (POST /agents/:id/lifecycle/retry) runs.
      await createAgentLifecycle(db).retry(f.agentId);
      await f.work.process(f.agentId);
    } else await f.pass();
    const row = await f.current();
    expect(row).toMatchObject({ lifecycleState: "ready", lifecycleError: null });
    expect(row.lifecycleOperation).not.toHaveProperty("failureCode");
    expect(row.lifecycleOperation).not.toHaveProperty("environmentCheck");
  }, 120_000);
});
