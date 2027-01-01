// test-budget:allow-standalone-db: fork-only stop status and cleanup deadlines share a database without other workers or deadlines.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, heartbeatRuns, sandboxCreationOperations } from "@paperclipai/db";
import { emergencyResumeCompany, emergencyStopCompany, getCompanyStopStatus } from "../services/company-emergency-stop.js";
import { nextEnvironmentCleanupAt } from "../services/environment-cleanup-state.js";
import { heartbeatService } from "../services/heartbeat.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { requireSandboxProvider } from "../services/sandbox-provider-runtime.js";
import { prepareUnconfirmedSourceSandboxStop } from "../services/sandbox-stop-and-retain.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, flattenRawPlan } from "./helpers/query-plan.js";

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

  it("notifies open pages only once the company change commits", async () => {
    const companyId = randomUUID();
    const actor = { actorType: "user" as const, actorId: randomUUID() };
    await db.insert(companies).values({ id: companyId, name: "Live changes", issuePrefix: "LIV" });
    const actions: unknown[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "activity.logged" && event.payload.entityType === "company") actions.push(event.payload.action);
    });
    try {
      await emergencyStopCompany(db, companyId, { actor });
      await db.transaction(async tx => {
        await emergencyResumeCompany(tx as unknown as typeof db, companyId, { actor });
        expect(actions).toEqual(["company.emergency_stopped"]);
      });
      expect(actions).toEqual(["company.emergency_stopped", "company.emergency_resumed"]);
    } finally {
      unsubscribe();
    }
  });

  it("another press retries the unconfirmed computer without moving the STOP; Resume ends that STOP", async () => {
    const companyId = randomUUID(), stillUp = randomUUID(), down = randomUUID();
    const actor = { actorType: "user" as const, actorId: randomUUID() };
    await db.insert(companies).values({ id: companyId, name: "Press again", issuePrefix: "AGN" });
    await db.insert(environmentLeases).values([stillUp, down].map(id => ({ id, companyId, status: "active", provider: "test", providerLeaseId: id })));
    const releaseLease = vi.fn(async (id: string) => {
      if (id === down) await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success" }).where(eq(environmentLeases.id, id));
    });
    const first = await emergencyStopCompany(db, companyId, { actor, reason: "First" }, { releaseLease });
    expect(first).toMatchObject({ verifiedStopped: false, unconfirmedLeases: [{ leaseId: stillUp }] });
    releaseLease.mockClear();
    for (const reason of ["Again", "Still waiting"]) {
      const next = await emergencyStopCompany(db, companyId, { actor, reason }, { releaseLease });
      expect(next).toMatchObject({ stoppedAt: first.stoppedAt, stopReason: "First", verifiedStopped: false });
    }
    expect(releaseLease.mock.calls.map(([id]) => id)).toEqual([stillUp, stillUp]);
    await emergencyResumeCompany(db, companyId, { actor });
    expect((await emergencyStopCompany(db, companyId, { actor, reason: "New stop" }, { releaseLease })).stopReason).toBe("New stop");
  });

  it("counts a recent wake alone as unconfirmed, but only for its own emergency stop", async () => {
    const id = "abcdefab-1234-4567-8901-abcdefabcdef";
    const [company] = await db.select().from(companies).where(eq(companies.id, stopped));
    const cutoff = new Date(company!.stoppedAt!.getTime() - 600_000);
    const wake = { sandboxWakeAttempt: { leaseId: id } };
    const lease = { companyId: stopped, status: "released", updatedAt: new Date(cutoff.getTime() + 1) };
    await db.insert(environmentLeases).values({ ...lease, id, metadata: wake, updatedAt: cutoff });
    expect((await getCompanyStopStatus(db, stopped)).verifiedStopped).toBe(true);
    await db.update(environmentLeases).set({ updatedAt: lease.updatedAt }).where(eq(environmentLeases.id, id));
    expect(await getCompanyStopStatus(db, stopped)).toMatchObject({ verifiedStopped: false, liveProviderSandboxes: 0,
      unconfirmedLeaseCount: 1, unconfirmedLeases: [{ leaseId: id }] });
    expect((await getCompanyStopStatus(db, paused)).verifiedStopped).toBe(true);
    for (const metadata of [null, {}, { sandboxWakeAttempt: { leaseId: "bad" } }, { sandboxWakeAttempt: { leaseId: id.toUpperCase() } },
      { ...wake, remoteExecutionTermination: { state: "destroyed" } }]) {
      await db.update(environmentLeases).set({ metadata }).where(eq(environmentLeases.id, id));
      expect((await getCompanyStopStatus(db, stopped)).verifiedStopped).toBe(true);
    }
    await db.update(environmentLeases).set({ metadata: wake, companyId: paused }).where(eq(environmentLeases.id, id));
    expect((await getCompanyStopStatus(db, paused)).verifiedStopped).toBe(true);
    const undated = randomUUID();
    await db.insert(companies).values({ id: undated, name: "Undated", issuePrefix: "UND", status: "paused", pauseReason: "emergency_stop" });
    await db.update(environmentLeases).set({ companyId: undated }).where(eq(environmentLeases.id, id));
    expect((await getCompanyStopStatus(db, undated)).verifiedStopped).toBe(true);
  });

  it("counts overlapping cleanup failures only once and orders equal-time leases by id", async () => {
    const updatedAt = new Date(), id = randomUUID();
    const rows = [
      { id, status: "released", cleanupStatus: "failed", metadata: { sandboxWakeAttempt: { leaseId: id } } },
      { id: randomUUID(), status: "retained", cleanupStatus: null },
      { id: randomUUID(), status: "retained", cleanupStatus: "success", providerLeaseId: "held" },
      { id: randomUUID(), status: "pending_cleanup", cleanupStatus: "failed" },
      { id: randomUUID(), status: "expired", cleanupStatus: "failed" },
    ];
    await db.insert(environmentLeases).values([...rows, { id: randomUUID(), status: "retained", cleanupStatus: "success" }]
      .map(row => ({ ...row, companyId: stopped, updatedAt })));
    const result = await getCompanyStopStatus(db, stopped);
    expect(result).toMatchObject({ verifiedStopped: false, unconfirmedLeaseCount: rows.length, liveProviderSandboxes: rows.length });
    expect(result.unconfirmedLeases.map(row => row.leaseId)).toEqual(rows.map(row => row.id).sort().reverse());
  });

  it("checks the company's stop once, not for every old released sandbox", async () => {
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.execute(sql`insert into environment_leases (company_id, status, cleanup_status, updated_at)
      select ${stopped}, 'released', 'success', now() - interval '1 day' from generate_series(1, 2048)`);
    await db.execute(sql`analyze environment_leases`);
    const { result, queries } = await captureClientQueries(db, () => getCompanyStopStatus(db, stopped));
    expect(result.verifiedStopped).toBe(true);
    const read = queries.find(q => q.query.includes("environment_leases") && q.query.includes("over ()"))!;
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
    const nodes = flattenRawPlan((row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan);
    const checks = nodes.filter(n => n["Subplan Name"] || n["Relation Name"] === "companies");
    expect(checks.length).toBeGreaterThan(0);
    for (const node of checks) expect(Number(node["Actual Loops"])).toBeLessThanOrEqual(1);
  });

  it("waits for this company's pending creation even before there is a lease", async () => {
    await db.insert(sandboxCreationOperations).values([stopped, paused].map(companyId => ({
      id: randomUUID(), companyId, originalEnvironmentId: randomUUID(), runId: randomUUID(),
      provider: "fake", driverKey: "sandbox", config: {}, metadata: {}, state: "pending", nextAttemptAt: new Date(),
    })));
    expect(await getCompanyStopStatus(db, stopped)).toMatchObject({ verifiedStopped: false, unconfirmedLeaseCount: 0 });
    await db.update(sandboxCreationOperations).set({ state: "resolved" }).where(eq(sandboxCreationOperations.companyId, stopped));
    expect((await getCompanyStopStatus(db, stopped)).verifiedStopped).toBe(true);
  });

  it("reports old unanswered requests without waiting for another cleanup attempt", async () => {
    // Anonymized pending requests, in minutes: created ago, run ended ago, last touched ago, next attempt in.
    const ages = [
      [27904, 27903, 6, -1], [27904, 27903, 5, 0], [27902, 27901, 6, -1], [27902, 27901, 5, 0],
      [27902, 27901, 5, 0], [27900, 27899, 5, 0], [27900, 27898, 5, 0], [27900, 27898, 5, 0],
      [27898, 27896, 5, 0], [27897, 27896, 6, -1], [27896, 27894, 6, -1], [27896, 27894, 5, 0],
      [27895, 27894, 6, -1], [27894, 27892, 6, -1], [27894, 27892, 5, 0], [14387, 14387, 5, 0],
      [14386, 14386, 5, 0], [14386, 14386, 5, 0], [14385, 14385, 5, 0], [14384, 14384, 5, 0],
      [14384, 14384, 5, 0], [14384, 14384, 6, -1], [13134, 13132, 5, 0], [11676, 11676, 6, -1],
      [11676, 11676, 6, -1], [11675, 11675, 6, -1], [11675, 11675, 5, 0], [11674, 11674, 6, -1],
      [11673, 11673, 6, -1], [11673, 11673, 5, 0], [11673, 11673, 6, -1], [11671, 11669, 6, -1],
      [10490, 10488, 6, -1], [10487, 10486, 5, 0], [10487, 10485, 5, 0], [10486, 10484, 6, -1],
      [10479, 10478, 5, 0], [10479, 10478, 6, -1], [8570, 8568, 6, -1], [8567, 8565, 5, 0],
      [8565, 8564, 5, 0], [8565, 8563, 6, -1], [8565, 8563, 6, -1], [8565, 8563, 6, -1],
      [8563, 8561, 4, 1], [8563, 8561, 3, 2], [8563, 8561, 4, 1], [8520, 8519, 1, 4],
      [8512, 8510, 4, 1], [8512, 8510, 3, 2], [8510, 8509, 5, 0], [8502, 8501, 4, 1],
      [8390, 8388, 5, 0], [8385, 8384, 4, 1], [8383, 8382, 3, 2], [8383, 8382, 4, 1],
      [8374, 8372, 3, 2], [8374, 8372, 5, 0], [8372, 8371, 4, 1], [8369, 8367, 4, 1],
      [8367, 8365, 6, -1], [8366, 8365, 5, 0], [8365, 8363, 3, 2], [8364, 8363, 5, 0],
      [8363, 8362, 3, 2], [8363, 8362, 4, 1], [8363, 8362, 4, 1], [8363, 8361, 4, 1],
      [8362, 8360, 3, 2], [8362, 8360, 6, -1], [8359, 8357, 4, 1], [8358, 8357, 5, 0],
      [8356, 8354, 3, 2], [8355, 8354, 3, 2], [8354, 8352, 4, 1], [8350, 8348, 5, 0],
      [8348, 8347, 3, 2], [8343, 8341, 3, 2], [8335, 8333, 3, 2], [8333, 8331, 3, 2],
      [8332, 8330, 5, 0], [8330, 8329, 4, 1], [8330, 8329, 4, 1], [8330, 8328, 3, 2],
      [8326, 8325, 5, 0], [8326, 8325, 5, 0], [8325, 8323, 4, 1], [8315, 8314, 4, 1],
      [8313, 8312, 3, 2], [8220, 8219, 3, 2], [8219, 8217, 1, 4],
    ];
    const now = Date.now(), agentId = randomUUID();
    const ago = (minutes: number) => new Date(now - minutes * 60_000);
    const requests = ages.map(([made, ended, touched, next]) => ({
      runId: randomUUID(), createdAt: ago(made), finishedAt: ago(ended), updatedAt: ago(touched), nextAttemptAt: ago(-next),
    }));
    await db.insert(agents).values({ id: agentId, companyId: stopped, name: "Worker", role: "engineer" });
    await db.insert(heartbeatRuns).values(requests.map(({ runId, createdAt, finishedAt }) => ({
      id: runId, companyId: stopped, agentId, invocationSource: "on_demand", status: "failed", createdAt, finishedAt,
    })));
    await db.insert(sandboxCreationOperations).values(requests.map(({ runId, createdAt, updatedAt, nextAttemptAt }) => ({
      id: randomUUID(), companyId: stopped, originalEnvironmentId: randomUUID(), runId, createdAt, updatedAt, nextAttemptAt,
      provider: "fake", driverKey: "sandbox", config: {}, metadata: { creationControllerLost: true }, state: "pending",
    })));
    expect(await getCompanyStopStatus(db, stopped)).toMatchObject({ verifiedStopped: true, olderPendingCreationCount: 91 });
  });

  it("waits ten minutes from creation even if the run has already ended", async () => {
    const now = Date.now(), createdAt = new Date(now), runId = randomUUID(), agentId = randomUUID();
    vi.useFakeTimers({ toFake: ["Date"], now });
    await db.insert(agents).values({ id: agentId, companyId: stopped, name: "Worker", role: "engineer" });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: stopped, agentId, invocationSource: "on_demand", status: "cancelled", finishedAt: createdAt,
    });
    await db.insert(sandboxCreationOperations).values({
      id: randomUUID(), companyId: stopped, originalEnvironmentId: randomUUID(), runId, createdAt, nextAttemptAt: createdAt,
      provider: "fake", driverKey: "sandbox", config: {}, metadata: {}, state: "pending",
    });
    const status = () => getCompanyStopStatus(db, stopped);
    expect((await status()).verifiedStopped).toBe(false);
    vi.setSystemTime(now + 10 * 60_000 - 1);
    expect.soft(await status()).toMatchObject({ verifiedStopped: false, olderPendingCreationCount: 0 });
    vi.setSystemTime(now + 10 * 60_000);
    expect(await status()).toMatchObject({ verifiedStopped: true, olderPendingCreationCount: 1 });
  });

  it("still waits for an old request while its run is at work", async () => {
    const runId = randomUUID(), agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId: stopped, name: "Worker", role: "engineer" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: stopped, agentId, invocationSource: "on_demand", status: "running" });
    await db.insert(sandboxCreationOperations).values({
      id: randomUUID(), companyId: stopped, originalEnvironmentId: randomUUID(), runId, createdAt: new Date(Date.now() - 60 * 60_000),
      provider: "fake", driverKey: "sandbox", config: {}, metadata: {}, state: "pending", nextAttemptAt: new Date(),
    });
    const running = await getCompanyStopStatus(db, stopped);
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    expect.soft(running).toMatchObject({ verifiedStopped: false, olderPendingCreationCount: 0 });
    expect(await getCompanyStopStatus(db, stopped)).toMatchObject({ verifiedStopped: true, olderPendingCreationCount: 1 });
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
