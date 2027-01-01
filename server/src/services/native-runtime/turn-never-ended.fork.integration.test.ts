// What the sandbox's provider hears when the server wakes a sandbox: whether the newest real turn in it never ended. The real service on a real database; only the
// provider is a stand-in that writes down what it is asked.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, plugins } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";

type How = "cut" | "ended" | "fell" | "refused" | "stopped" | "at work";
describe("what the provider hears about the last turn in a sandbox", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, clock: number, asked: { turnNeverEnded?: boolean; id: string }[];
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("turn-never-ended-"); db = createDb(database.connectionString); }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
    [companyId, agentId, clock, asked] = [randomUUID(), randomUUID(), Date.UTC(2026, 0, 1), []];
    await company(companyId, agentId);
  });
  afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

  const company = async (id: string, agent: string) => {
    await db.insert(companies).values({ id, name: "Here", issuePrefix: `T${id.slice(0, 6).toUpperCase()}` });
    await db.insert(agents).values({ id: agent, companyId: id, name: "Worker", adapterType: "paperclip_runner" });
  };
  /** One sandbox: a provider of its own, and the provider's number for the box. */
  const sandbox = async (driverKey: string, box = "box-1") => {
    const pluginId = randomUUID(), environmentId = randomUUID(), config = { provider: driverKey, image: "made-up", reuseLease: true };
    await db.insert(plugins).values({ id: pluginId, pluginKey: `test.${pluginId}`, packageName: `@test/${driverKey}`, version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready",
      manifestJson: { id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: driverKey, description: driverKey, author: "test", categories: ["automation"], capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "dist/worker.js" }, environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: driverKey, supportsReusableLeases: true,
          configSchema: { type: "object", properties: { image: { type: "string" }, reuseLease: { type: "boolean" } } } }] } } as never);
    await db.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox", config });
    /** A run in this sandbox. `madeAfter`: it was made so much later than it ran. */
    const run = async (how: How, more: { madeAfter?: number; by?: { companyId: string; agentId: string } } = {}) => {
      const id = randomUUID(), who = more.by ?? { companyId, agentId }, startedAt = new Date(clock += 60_000), working = how === "at work";
      await db.insert(heartbeatRuns).values({ id, ...who, status: how === "ended" ? "succeeded" : how === "stopped" ? "cancelled" : working ? "running" : "failed", runtimeMode: "native", driverKind: "pi_rpc",
        startedAt, createdAt: new Date(+startedAt + (more.madeAfter ?? 0)), finishedAt: working ? null : new Date(+startedAt + 30_000) });
      await db.insert(environmentLeases).values({ ...who, environmentId, heartbeatRunId: id, provider: driverKey, providerLeaseId: box, status: "released", leasePolicy: "reuse_by_environment", acquiredAt: startedAt,
        metadata: { driver: "sandbox", pluginId, sandboxProviderPlugin: true, ...config } });
      const events = how === "fell" ? [] : how === "refused" ? [{ eventType: "turn.started" }, { eventType: "turn.failed", payload: { error: { code: "pi_history_unverified", why: "seal_before_provider_request:cursor" } } }]
        : how === "ended" ? [{ eventType: "turn.started" }, { eventType: "turn.completed" }]
          // The server's own word for a broken line, in the Runner's name.
          : how === "cut" ? [{ eventType: "turn.started" }, { eventType: "turn.failed", payload: { error: { code: "notification_transport_failed" } } }] : [{ eventType: "turn.started" }];
      if (events.length) await db.insert(heartbeatRunEvents).values(events.map((event, i) => ({ ...who, runId: id, seq: i + 1, ...event })));
      return id;
    };
    /** Wakes the sandbox as the server does, and gives back what the provider was told. */
    const wake = async () => {
      const [newest] = (await db.select().from(environmentLeases).where(eq(environmentLeases.environmentId, environmentId))).filter(lease => lease.companyId === companyId).sort((a, b) => +b.acquiredAt! - +a.acquiredAt!);
      const service = environmentRuntimeService(db, { pluginWorkerManager: { isRunning: () => true,
        call: async (_plugin: string, method: string, params: { lastRun: never }) => { expect(method).toBe("environmentResumeLease"); asked.push(params.lastRun); return { providerLeaseId: box }; },
        getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"] }) } as never });
      await service.resumeRunLease({ environment: (await environmentService(db).getById(environmentId))!, lease: (await environmentService(db).getLeaseById(newest!.id))! });
      return asked.at(-1)!;
    };
    return { run, wake };
  };

  it("says so after a broken line, and only while conversations go back", async () => {
    const box = await sandbox("boat-a"), id = await box.run("cut");
    expect(await box.wake()).toMatchObject({ id, status: "failed", turnNeverEnded: true });
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "0");
    expect(await box.wake()).toEqual({ id, status: "failed", finishedAt: expect.any(String) });
  });
  it.each(["ended", "stopped", "at work", "fell", "refused"] as const)("says nothing when the only turn is one that is: %s", async how => {
    const box = await sandbox("boat-a"); await box.run(how);
    expect(await box.wake()).not.toHaveProperty("turnNeverEnded");
  });
  it.each([[1], [31], [32], [33], [70]])("still says so after %i starts that fell or were refused", async starts => {
    const box = await sandbox("boat-a"); await box.run("cut");
    for (let i = 0; i < starts; i++) await box.run(i % 2 ? "refused" : "fell");
    expect(await box.wake()).toMatchObject({ turnNeverEnded: true });
  });
  it("goes by the turn that ran last, not by the run that was made last", async () => {
    const box = await sandbox("boat-a"); await box.run("cut", { madeAfter: 3_600_000 }); await box.run("ended");
    expect(await box.wake()).not.toHaveProperty("turnNeverEnded");
    const other = await sandbox("boat-a", "box-2"); await other.run("ended", { madeAfter: 3_600_000 }); await other.run("cut");
    expect(await other.wake()).toMatchObject({ turnNeverEnded: true });
  });
  it("knows two providers apart that gave the same number", async () => {
    const one = await sandbox("boat-a"), two = await sandbox("boat-b");
    await one.run("ended"); await two.run("cut");
    expect(await one.wake()).not.toHaveProperty("turnNeverEnded");
    expect(await two.wake()).toMatchObject({ turnNeverEnded: true });
    await one.run("cut"); await two.run("ended");
    expect(await one.wake()).toMatchObject({ turnNeverEnded: true });
    expect(await two.wake()).not.toHaveProperty("turnNeverEnded");
  });
  it("never goes by another company's run", async () => {
    const box = await sandbox("boat-a"), by = { companyId: randomUUID(), agentId: randomUUID() }; await company(by.companyId, by.agentId);
    await box.run("ended"); await box.run("cut", { by });
    expect(await box.wake()).not.toHaveProperty("turnNeverEnded");
  });
});
