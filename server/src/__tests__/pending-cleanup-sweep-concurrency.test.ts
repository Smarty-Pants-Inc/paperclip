import { randomUUID } from "node:crypto";
import { eq, inArray } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { stopWarmSandboxesPastWindow, warmSandboxWindowMetadata } from "../services/warm-sandbox-expiry.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;
const STOP_MS = 1_000;
const SANDBOXES = 6;

// The provider is the only stand-in: each stop takes STOP_MS, as a real sandbox
// stop does, and the sweep, its claims and the lease rows are the real ones.
suite("the cleanup sweep stops many sandboxes at once", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "";
  let agentId = "";
  let environmentId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-cleanup-sweep-concurrency-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); environmentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "CSC",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Fake Sandbox", driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
  }, 30_000);

  afterEach(async () => {
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  /** One finished run per task whose sandbox stayed warm and whose warm window has ended. */
  async function warmSandboxesPastWindow(count: number) {
    const ids: string[] = [];
    const now = Date.now();
    for (let index = 0; index < count; index++) {
      const id = randomUUID(), runId = randomUUID(), issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: `Task ${index}` });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand",
        status: "succeeded", nextEventSeq: 1 });
      await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId, heartbeatRunId: runId,
        status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
        providerLeaseId: `sandbox://fake/${id}`, acquiredAt: new Date(now - 10 * MINUTE),
        lastUsedAt: new Date(now - 8 * MINUTE),
        metadata: { provider: "fake", reuseLease: true, ...warmSandboxWindowMetadata(5 * MINUTE) } });
      ids.push(id);
    }
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: count });
    return ids;
  }

  function slowProvider() {
    let active = 0;
    const stops: Array<{ providerLeaseId: string | null; startedAt: number }> = [];
    const record = { maxConcurrent: 0, stops };
    const teardown = async ({ lease }: { lease: { providerLeaseId: string | null } }) => {
      active += 1;
      record.maxConcurrent = Math.max(record.maxConcurrent, active);
      stops.push({ providerLeaseId: lease.providerLeaseId, startedAt: Date.now() });
      await new Promise(resolve => setTimeout(resolve, STOP_MS));
      active -= 1;
      return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
    };
    return { record, runtime: { retryPendingSandboxTeardown: teardown } as unknown as HeartbeatEnvironmentRuntime };
  }

  it("stops every sandbox in about one stop's time, not one after another", async () => {
    const ids = await warmSandboxesPastWindow(SANDBOXES);
    const provider = slowProvider();

    const startedAt = Date.now();
    await heartbeatService(db, { environmentRuntime: provider.runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });
    const elapsed = Date.now() - startedAt;

    const rows = await db.select().from(environmentLeases).where(inArray(environmentLeases.id, ids));
    for (const row of rows) {
      expect(row).toMatchObject({ status: "released", cleanupStatus: "success" });
      expect(row.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped" });
    }
    expect(provider.record.stops).toHaveLength(SANDBOXES);
    expect(provider.record.maxConcurrent).toBeGreaterThan(1);
    expect(elapsed, `${SANDBOXES} stops of ${STOP_MS} ms took ${elapsed} ms`).toBeLessThan(SANDBOXES * STOP_MS / 2);
  }, 60_000);

  it("stops each sandbox once when two sweeps overlap", async () => {
    const ids = await warmSandboxesPastWindow(SANDBOXES);
    const provider = slowProvider();
    const service = heartbeatService(db, { environmentRuntime: provider.runtime });

    await Promise.all([
      service.sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE }),
      heartbeatService(db, { environmentRuntime: provider.runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE }),
    ]);

    const stopped = provider.record.stops.map(stop => stop.providerLeaseId).sort();
    expect(stopped).toEqual(ids.map(id => `sandbox://fake/${id}`).sort());
    for (const id of ids) {
      const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(row).toMatchObject({ status: "released", cleanupStatus: "success" });
    }
  }, 60_000);

  // The agent's pause waits on its last sandbox; once the sweep stops it, the
  // pause must look again at once, not after its retry backoff (up to a minute).
  it("clears the pausing agent's retry wait once the sweep releases its run's lease", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
    const issueId = randomUUID(), runId = randomUUID(), leaseId = randomUUID();
    const retryAt = new Date(Date.now() + MINUTE).toISOString();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "CSW",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {},
      lifecycleState: "pausing", lifecycleHolds: ["manual"], pauseReason: "manual", lifecycleVersion: 3,
      lifecycleOperation: { id: randomUUID(), hostComplete: false, completedPluginIds: [], attempts: 2, retryAt,
        pendingReason: "environment_lease_unreleased", pendingPasses: 6 } as never });
    await db.insert(environments).values({ id: environmentId, name: `Fake Sandbox ${environmentId}`, driver: "sandbox",
      status: "active", config: { provider: "fake", image: "ubuntu:24.04", reuseLease: true } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Interrupted work" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand",
      status: "succeeded", nextEventSeq: 1 });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, issueId, heartbeatRunId: runId,
      status: "retained", cleanupStatus: "success", leasePolicy: "reuse_by_environment", provider: "fake",
      providerLeaseId: `sandbox://fake/${leaseId}`, acquiredAt: new Date(Date.now() - 10 * MINUTE),
      lastUsedAt: new Date(Date.now() - 8 * MINUTE),
      metadata: { provider: "fake", reuseLease: true, agentId, ...warmSandboxWindowMetadata(5 * MINUTE) } });
    expect(await stopWarmSandboxesPastWindow(db)).toEqual({ stopping: 1 });

    const runtime = { retryPendingSandboxTeardown: async ({ lease }: { lease: { providerLeaseId: string | null } }) =>
      ({ providerLeaseId: lease.providerLeaseId, state: "stopped" }) } as unknown as HeartbeatEnvironmentRuntime;
    await heartbeatService(db, { environmentRuntime: runtime }).sweepPendingCleanupLeases({ backoffMs: 5 * MINUTE });

    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    expect(lease).toMatchObject({ status: "released", cleanupStatus: "success" });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(agent!.lifecycleState).toBe("pausing");
    expect(agent!.lifecycleOperation?.retryAt, "the pause looks again now, not after its backoff").toBeUndefined();
  }, 60_000);
});
