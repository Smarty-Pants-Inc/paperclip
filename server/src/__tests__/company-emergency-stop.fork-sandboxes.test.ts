// test-budget:allow-standalone-db: fork-only stop status and cleanup deadlines share a database without other workers or deadlines.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, heartbeatRuns, sandboxCreationOperations } from "@paperclipai/db";
import { getCompanyStopStatus } from "../services/company-emergency-stop.js";
import { nextEnvironmentCleanupAt } from "../services/environment-cleanup-state.js";
import { heartbeatService } from "../services/heartbeat.js";
import { requireSandboxProvider } from "../services/sandbox-provider-runtime.js";
import { prepareUnconfirmedSourceSandboxStop } from "../services/sandbox-stop-and-retain.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const suite = (await getEmbeddedPostgresTestSupport()).supported ? describe : describe.skip;

suite("sandbox work during Emergency STOP", () => {
  const stopped = randomUUID(), paused = randomUUID();
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("emergency-stop-sandboxes-");
    db = createDb(database.connectionString);
    await db.insert(companies).values([
      { id: stopped, name: "Stopped", issuePrefix: "STP", status: "paused", pauseReason: "emergency_stop", stoppedAt: new Date() },
      { id: paused, name: "Paused", issuePrefix: "PAU", status: "paused", pauseReason: "manual" },
    ]);
  }, 90_000);

  afterEach(async () => {
    vi.useRealTimers();
    await db.delete(sandboxCreationOperations);
    await db.delete(environmentLeases);
  });
  afterAll(async () => { await database?.cleanup(); });

  it("waits for this company's pending creation even before there is a lease", async () => {
    await db.insert(sandboxCreationOperations).values([stopped, paused].map(companyId => ({
      id: randomUUID(), companyId, originalEnvironmentId: randomUUID(), runId: randomUUID(),
      provider: "fake", driverKey: "sandbox", config: {}, metadata: {}, state: "pending", nextAttemptAt: new Date(),
    })));
    expect(await getCompanyStopStatus(db, stopped)).toMatchObject({ verifiedStopped: false, unconfirmedLeaseCount: 0 });
    await db.update(sandboxCreationOperations).set({ state: "resolved" }).where(eq(sandboxCreationOperations.companyId, stopped));
    expect((await getCompanyStopStatus(db, stopped)).verifiedStopped).toBe(true);
  });

  it.each([
    { reason: "emergency_stop", companyId: stopped, waitMs: 30_000 },
    { reason: "manual", companyId: paused, waitMs: 300_000 },
  ])("retries an unanswered stop after $waitMs ms (pause: $reason)", async ({ companyId, waitMs }) => {
    const agentId = randomUUID(), runId = randomUUID(), id = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "paused", role: "engineer" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", status: "cancelled" });
    const [lease] = await db.insert(environmentLeases).values({
      id, companyId, heartbeatRunId: runId, leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `sandbox://fake/${id}`,
      metadata: { driver: "sandbox", provider: "fake", image: "ubuntu:24.04", reuseLease: true },
    }).returning();
    await prepareUnconfirmedSourceSandboxStop(db, lease!, { stoppedForHolder: { leaseId: id } });
    const heartbeat = heartbeatService(db);
    const sweep = () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 300_000 });
    const provider = requireSandboxProvider("fake"), original = provider.stopLease!;
    const stop = vi.fn(original.bind(provider)).mockRejectedValueOnce(new Error("no answer"));
    const now = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now });
    provider.stopLease = stop;
    try {
      await sweep();
      expect(stop).toHaveBeenCalledTimes(1);
      const [pending] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(pending?.status).toBe("pending_cleanup");
      expect((await getCompanyStopStatus(db, companyId)).verifiedStopped).toBe(false);
      expect.soft(pending?.metadata?.pendingCleanupRetryAfterMs).toBe(now + waitMs);
      expect.soft(await nextEnvironmentCleanupAt(db)).toBe(now + waitMs);
      vi.setSystemTime(now + waitMs - 1);
      await sweep();
      expect(stop).toHaveBeenCalledTimes(1);
      vi.setSystemTime(now + waitMs);
      await sweep();
      expect(stop).toHaveBeenCalledTimes(2);
      const [released] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
      expect(released?.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped", providerLeaseId: lease!.providerLeaseId });
      expect((await getCompanyStopStatus(db, companyId)).verifiedStopped).toBe(true);
      expect(await nextEnvironmentCleanupAt(db)).toBeNull();
    } finally {
      provider.stopLease = original;
    }
  });
});
