// test-budget:allow-standalone-db: fork-only RED for a paused verification that re-leases on a terminal environment check.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";

const support = await getEmbeddedPostgresTestSupport();

// A lifecycle operation on a paused process agent that is verifying fails with
// environment_target_unsupported because its target can never accept that
// harness. A later sweep must wait for a configuration change or Retry now.
(support.supported ? describe : describe.skip)("an unsupported verification target stops being re-leased", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const workers: Array<{ stop(): Promise<void> }> = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("lifecycle-unsupported-target-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, 90_000);
  afterEach(async () => {
    vi.useRealTimers();
    for (const worker of workers.splice(0)) await worker.stop();
  });
  afterAll(async () => { await database?.cleanup(); });

  it("an op failing with environment_target_unsupported is not re-leased after it fails", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Unsupported target", issuePrefix: `U${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ companyId, name: "Paused process agent", adapterType: "process",
      status: "paused", lifecycleState: "verifying", lifecycleHolds: [], lifecycleVersion: 1,
      lifecycleRequiredPluginIds: [], adapterConfig: { command: "true", cwd: "/tmp" },
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 0 } }).returning();
    const unsupportedTarget = Object.assign(new Error("The test environment is unavailable"), {
      code: "test_environment_unavailable",
      environmentCheck: "environment_target_unsupported",
    });
    const work = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [],
      runPlugin: async () => "complete",
      runHost: async () => { throw unsupportedTarget; },
    });
    workers.push(work);

    const current = async () => (await db.select().from(agents).where(eq(agents.id, agent!.id)))[0]!;
    const start = new Date();
    vi.useFakeTimers({ toFake: ["Date"] });
    const attempts: number[] = [];
    for (let cycle = 0; cycle < 3; cycle++) {
      vi.setSystemTime(new Date(start.getTime() + cycle * 10 * 60_000));
      await work.sweep();
      attempts.push((await current()).lifecycleOperation?.attempts ?? 0);
    }
    expect(attempts[0], "the first worker cycle claims and attempts the verifying op").toBe(1);
    expect(attempts.at(-1), `attempts after three cycles: ${attempts.join(",")}`).toBeLessThanOrEqual(1);
    const held = await current();
    expect(held.lifecycleOperation).toMatchObject({ retryRequired: true, environmentCheck: "environment_target_unsupported" });
    expect(held.lifecycleOperation).not.toHaveProperty("retryAt");
    expect(held.lifecycleError).toContain("does not allow this agent's harness");
    expect(held.lifecycleError).toContain("Automatic verification is paused. Update Configuration or choose Retry now.");
    expect(held.lifecycleError).not.toContain("will retry automatically");

    await createAgentLifecycle(db).retry(agent!.id);
    const retried = await current();
    expect(retried.lifecycleError).toBeNull();
    expect(retried.lifecycleOperation).not.toHaveProperty("retryRequired");
    expect(retried.lifecycleOperation).not.toHaveProperty("environmentCheck");
  }, 120_000);
});
