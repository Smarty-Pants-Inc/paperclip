import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { configureAgentLifecycle, createAgentLifecycle, createAgentLifecycleEffects } from "../../../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../../../services/agent-lifecycle-driver.js";
import * as environmentTests from "../../../services/agent-environment-test.js";
import { createLifecycleStore } from "../adapters/postgres.js";

// Fork: a verifying host failure whose environment refuses the harness parks the agent for
// configuration repair instead of retrying automatically. These cases run on the real lifecycle
// path: PostgreSQL, the real lifecycle worker and store, the real lifecycle driver and harness
// verifier. The only stand-in is the environment probe's answer: the call to
// agentEnvironmentTestService(db, manager).resolveAdapterTestExecutionContext is replaced per case.
const realEnvironmentTests = environmentTests.agentEnvironmentTestService;
const support = await getEmbeddedPostgresTestSupport();

type ResolveTestContext = ReturnType<typeof realEnvironmentTests>["resolveAdapterTestExecutionContext"];
type ProbeAnswer = (input: Parameters<ResolveTestContext>[0]) => ReturnType<ResolveTestContext>;

(support.supported ? describe : describe.skip)("verification with an unsupported agent environment parks for repair", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let companyId: string;
  const workers: Array<{ stop(): Promise<void> }> = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-environment-unsupported-parked-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, 90_000);

  afterAll(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    await database?.cleanup();
  });

  beforeEach(async () => {
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Environment unsupported", issuePrefix: `U${companyId.slice(0, 7)}` });
  });

  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    vi.restoreAllMocks();
    await db.update(agents).set({ lifecycleState: "terminated", status: "terminated" }).where(eq(agents.companyId, companyId));
  });

  const current = async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;

  async function hireWithProbeAnswer(answer: ProbeAnswer) {
    const probeAnswer = vi.fn(answer);
    vi.spyOn(environmentTests, "agentEnvironmentTestService").mockImplementation((database, manager) => ({
      ...realEnvironmentTests(database, manager),
      resolveAdapterTestExecutionContext: probeAnswer,
    }));
    const driver = createLifecycleDriver(db, {} as never);
    const work = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [],
      runPlugin: async () => "complete" as const,
      runHost: driver.runHost,
    });
    workers.push(work);
    const hired = await createAgentLifecycle(db).requestHire(companyId, {
      name: "Unsupported environment",
      adapterType: "process",
      adapterConfig: { command: "true", cwd: process.cwd() },
    });
    await work.process(hired.id);
    return { agent: await current(hired.id), probeAnswer, work };
  }

  it("parks a verifying agent for configuration repair when its environment cannot run its harness", async () => {
    const release = vi.fn(async () => {});
    const { agent, probeAnswer, work } = await hireWithProbeAnswer(async () => ({
      executionTarget: null,
      environmentName: "Test environment",
      fallbackChecks: [{
        code: "environment_target_unsupported",
        level: "warn",
        message: 'Adapter "process" is not allowed in "Test environment" environments.',
      }],
      release,
    }));

    expect(probeAnswer).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      companyId,
      agentId: agent.id,
      adapterType: "process",
    }));
    expect(release).toHaveBeenCalledWith("failed");

    // Parked for configuration repair, as stored on the agent row.
    expect(agent).toMatchObject({
      lifecycleState: "verifying",
      status: "paused",
      lifecycleError: expect.stringContaining("Automatic verification is paused"),
    });
    expect(agent.lifecycleError).toContain("The agent's environment does not allow this agent's harness.");
    expect(agent.lifecycleError).not.toContain("retry automatically");
    expect(agent.lifecycleOperation).toMatchObject({
      retryRequired: true,
      failureCode: "test_environment_unavailable",
      environmentCheck: "environment_target_unsupported",
    });
    expect(agent.lifecycleOperation).not.toHaveProperty("retryAt");

    // No further automatic retry is scheduled: the store never claims it again.
    const store = createLifecycleStore(db, createAgentLifecycleEffects());
    const tomorrow = new Date(Date.now() + 86_400_000);
    expect(await store.pending(100, tomorrow)).not.toContain(agent.id);
    expect(await store.claim(agent.id, "after-park", tomorrow)).toBeNull();
    const calls = probeAnswer.mock.calls.length;
    await work.process(agent.id);
    await work.sweep();
    expect(probeAnswer).toHaveBeenCalledTimes(calls);
    expect(await current(agent.id)).toMatchObject({
      lifecycleState: "verifying",
      status: "paused",
      lifecycleError: agent.lifecycleError,
      lifecycleOperation: agent.lifecycleOperation,
    });
  }, 120_000);

  it("control: a transient host failure leaves a retry scheduled automatically", async () => {
    const { agent, probeAnswer } = await hireWithProbeAnswer(async () => {
      throw Object.assign(new Error("socket reset"), { code: "ECONNRESET" });
    });

    expect(probeAnswer).toHaveBeenCalledOnce();
    expect(agent).toMatchObject({ lifecycleState: "verifying", status: "paused" });
    expect(agent.lifecycleError).toContain("retry automatically");
    expect(agent.lifecycleError).not.toContain("Automatic verification is paused");
    expect(agent.lifecycleOperation?.retryRequired).toBeUndefined();
    expect(agent.lifecycleOperation?.retryAt).toEqual(expect.any(String));

    const retryAt = Date.parse(agent.lifecycleOperation!.retryAt!);
    expect(retryAt).toBeGreaterThan(Date.now());
    // The store picks the agent up again once its scheduled retry is due.
    const store = createLifecycleStore(db, createAgentLifecycleEffects());
    expect(await store.pending(100, new Date(retryAt + 1_000))).toContain(agent.id);
  }, 120_000);
});
