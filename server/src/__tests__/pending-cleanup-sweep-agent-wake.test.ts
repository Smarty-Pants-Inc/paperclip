import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { stopWarmSandboxesPastWindow, warmSandboxWindowMetadata } from "../services/warm-sandbox-expiry.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const MINUTE = 60_000;

// The provider is the only stand-in. The agent's pause waits on its last
// sandbox; once the cleanup sweep stops that sandbox, the pause must look again
// at once, not after its retry backoff (up to a minute).
suite("the cleanup sweep wakes a pausing agent when its last sandbox stops", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-cleanup-sweep-agent-wake-");
    db = createDb(temporary.connectionString);
  }, 30_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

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
    await db.insert(environments).values({ id: environmentId, name: "Fake Sandbox", driver: "sandbox",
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
