import { randomUUID } from "node:crypto";
import type { Server } from "node:http";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The lease read route against a real database: only modules with provider or process side effects are replaced.
vi.mock("../services/index.js", async () => {
  const { environmentService } = await import("../services/environments.js");
  return {
    environmentService,
    issueService: () => ({}),
    instanceSettingsService: () => ({ get: async () => ({ defaultEnvironmentId: null }) }),
    environmentCustomImageService: () => ({}),
    logActivity: vi.fn(),
    projectService: () => ({}),
  };
});
vi.mock("../services/environment-probe.js", () => ({ probeEnvironment: vi.fn() }));
vi.mock("../services/environment-runtime.js", () => ({ environmentRuntimeService: () => ({}) }));
vi.mock("../services/native-runtime/native-session-executor.js", () => ({ closeWarmNativeSessionsForEnvironment: vi.fn() }));
vi.mock("../services/native-runtime/held-native-turn.js", () => ({ requestHeldNativeConfigurationEndForTargets: vi.fn() }));

const { environmentRoutes } = await import("../routes/environments.js");
const { errorHandler } = await import("../middleware/index.js");
const { remoteTerminationReceipt } = await import("../services/remote-execution-termination.js");

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("environment lease read route", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let server: Server | null = null;
  let actor: Record<string, unknown> = {};
  const companyId = randomUUID(), otherCompanyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
  const environmentId = randomUUID(), boundLeaseId = randomUUID(), foreignReceiptLeaseId = randomUUID();

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-lease-read-route-");
    db = createDb(tempDb.connectionString);
    for (const [id, prefix] of [[companyId, "LRA"], [otherCompanyId, "LRB"]] as const) {
      await db.insert(companies).values({ id, name: prefix, issuePrefix: `${prefix}${id.slice(0, 4).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "active", adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "manual", status: "failed", startedAt: new Date(), finishedAt: new Date() });
    await db.insert(environments).values({ id: environmentId, companyId, name: "Sandbox", driver: "sandbox", config: {} });
    // The receipt the runtime records, built by its own binder.
    const receipt = (leaseId: string) => remoteTerminationReceipt(
      { id: leaseId, companyId, heartbeatRunId: runId, provider: "daytona", providerLeaseId: "sbx-lost-1" },
      { providerLeaseId: "sbx-lost-1", state: "destroyed" },
    );
    const metadata = (leaseId: string) => ({
      provider: "daytona", sandboxId: "sbx-lost-1", pendingCleanupInFlight: false, runnerTaskDispatched: false,
      runnerTaskExecutionStopped: true,
      runnerTaskIdentity: { runnerId: "runner-1", runId, sessionId: "session-1", leaseId, turnId: "turn-1", itemId: "item-1", note: "dropped" },
      remoteExecutionTermination: receipt(leaseId),
      apiKey: "FAKE-SECRET-not-shown", env: { TOKEN: "FAKE-SECRET-not-shown" },
    });
    await db.insert(environmentLeases).values([
      { id: boundLeaseId, companyId, environmentId, heartbeatRunId: runId, status: "released", provider: "daytona",
        providerLeaseId: "sbx-lost-1", releasedAt: new Date(), cleanupStatus: "success", metadata: metadata(boundLeaseId) },
      // Its receipt names another lease: it is not this lease's proof and is not shown.
      { id: foreignReceiptLeaseId, companyId, environmentId, heartbeatRunId: runId, status: "released", provider: "daytona",
        providerLeaseId: "sbx-lost-1", releasedAt: new Date(), cleanupStatus: "success", metadata: metadata(boundLeaseId) },
    ]);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
    app.use("/api", environmentRoutes(db as never, {} as never));
    app.use(errorHandler);
    server = app.listen(0);
  }, 120_000);

  afterAll(async () => {
    server?.close();
    await db?.$client?.end?.({ timeout: 0 });
    await tempDb?.cleanup();
  });

  const read = (leaseId: string) => request(server!).get(`/api/environment-leases/${leaseId}`);
  const privileged = { type: "board", userId: "admin-1", source: "local_implicit" };
  const member = (company: string) => ({ type: "board", userId: "member-1", source: "session", companyIds: [company],
    memberships: [{ companyId: company, status: "active", membershipRole: "member" }], isInstanceAdmin: false });

  it("shows a privileged reader the bound termination state and the cleanup flag, and nothing credential-shaped", async () => {
    actor = privileged;
    const res = await read(boundLeaseId);
    expect(res.status).toBe(200);
    expect(res.body.metadata).toMatchObject({
      remoteExecutionTermination: { state: "destroyed" }, pendingCleanupInFlight: false,
      runnerTaskDispatched: false, runnerTaskExecutionStopped: true,
      runnerTaskIdentity: { runnerId: "runner-1", runId, sessionId: "session-1", leaseId: boundLeaseId, turnId: "turn-1", itemId: "item-1" },
    });
    expect(Object.keys(res.body.metadata.remoteExecutionTermination)).toEqual(["state"]);
    expect(res.body.metadata.runnerTaskIdentity.note).toBeUndefined();
    expect(JSON.stringify(res.body)).not.toContain("FAKE-SECRET");
  });

  it("does not show a receipt bound to another lease", async () => {
    actor = privileged;
    const res = await read(foreignReceiptLeaseId);
    expect(res.status).toBe(200);
    expect(res.body.metadata.remoteExecutionTermination).toBeUndefined();
  });

  it("gives a company member no metadata", async () => {
    actor = member(companyId);
    const res = await read(boundLeaseId);
    expect(res.status).toBe(200);
    expect(res.body.metadata).toBeNull();
  });

  it("answers another company's reader as if the lease did not exist", async () => {
    actor = member(otherCompanyId);
    const res = await read(boundLeaseId);
    expect(res.status).toBe(404);
  });
});
