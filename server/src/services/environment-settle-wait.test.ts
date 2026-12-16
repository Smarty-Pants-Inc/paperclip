import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, applyPendingMigrations, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../__tests__/helpers/external-test-database.js";
import * as timing from "./execution-preparation-timing.js";
import { waitForSettlingReusableLease } from "./environment-runtime.js";

// A run that starts right after its predecessor ended waits, in 250 ms polls, while the predecessor's lease is still active.
// That wait is database polling, so it needs a step of its own to show in the run's startup.
describe("settling wait of a reusable lease", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_TEST_DATABASE_URL");
    if (external) { await applyPendingMigrations(external); temporary = { connectionString: external, cleanup: async () => {} }; }
    else temporary = await startEmbeddedPostgresTestDatabase("settle-wait-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function scope(predecessorLeaseStatus: "active" | "released") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), previousRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Settle wait", issuePrefix: `T${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Back to back", assigneeAgentId: agentId });
    const [environment] = await db.insert(environments).values({ name: previousRunId, driver: "sandbox", status: "active",
      config: { provider: "fake", image: "fake:test", reuseLease: true } }).returning();
    await db.insert(heartbeatRuns).values({ id: previousRunId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "succeeded", finishedAt: new Date() });
    const [predecessor] = await db.insert(environmentLeases).values({ companyId, environmentId: environment!.id, heartbeatRunId: previousRunId, issueId,
      provider: "fake", providerLeaseId: randomUUID(), leasePolicy: "reuse_by_environment", status: predecessorLeaseStatus,
      metadata: { agentId } }).returning();
    return { companyId, agentId, issueId, environmentId: environment!.id, predecessorId: predecessor!.id };
  }

  it("is a named step, and it polls while the previous run's lease is still active", async () => {
    const f = await scope("active");
    const phases: string[] = [];
    const measure = vi.spyOn(timing, "measureRunPhase").mockImplementation(((phase: string, work: () => unknown) => { phases.push(phase); return work(); }) as never);
    try {
      const started = performance.now();
      // The arbitration deadline bounds the wait to one poll interval; without it the wait runs up to 20 s.
      await waitForSettlingReusableLease(db, { companyId: f.companyId, environmentId: f.environmentId, executionWorkspaceId: null, issueId: f.issueId,
        agentId: f.agentId, heartbeatRunId: randomUUID(), arbitration: { leaseId: randomUUID(), deadlineAt: performance.now() + 600 } });
      expect(phases).toEqual(["environment.acquire.settle_wait"]);
      expect(performance.now() - started).toBeGreaterThanOrEqual(250);
    } finally { measure.mockRestore(); }
  });

  it("does not wait when the previous run's lease is already released", async () => {
    const f = await scope("released");
    const started = performance.now();
    await waitForSettlingReusableLease(db, { companyId: f.companyId, environmentId: f.environmentId, executionWorkspaceId: null, issueId: f.issueId,
      agentId: f.agentId, heartbeatRunId: randomUUID(), arbitration: { leaseId: randomUUID(), deadlineAt: performance.now() + 5_000 } });
    expect(performance.now() - started).toBeLessThan(250);
  });
});
