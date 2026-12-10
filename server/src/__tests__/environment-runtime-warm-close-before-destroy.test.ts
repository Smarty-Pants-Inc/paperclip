import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  executionWorkspaces,
  heartbeatRuns,
  issues,
  plugins,
  projects,
} from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { environmentRuntimeService } from "../services/environment-runtime.ts";
import { environmentService } from "../services/environments.ts";
import { logger } from "../middleware/logger.ts";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.ts";

const order: string[] = [];
const closeWarm = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  closeWarmNativeSessionsForEnvironment: closeWarm,
}));

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_ENVIRONMENT_RUNTIME_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalTestDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("destroyReusableSandboxLeases closes the lease's warm native session first", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let connectionString: string;
  let db!: ReturnType<typeof createDb>;

  beforeAll(async () => {
    if (externalTestDatabaseUrl) connectionString = externalTestDatabaseUrl;
    else {
      const started = await startEmbeddedPostgresTestDatabase("environment-runtime-warm-close");
      stopDb = started.cleanup;
      connectionString = started.connectionString;
    }
  });
  beforeEach(() => {
    db = createDb(connectionString);
    order.length = 0;
    closeWarm.mockReset();
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    await db.delete(environmentLeases);
    await db.delete(issues);
    await db.delete(heartbeatRuns);
    await db.delete(agents);
    await db.delete(executionWorkspaces);
    await db.delete(environments);
    await db.delete(plugins);
    await db.delete(projects);
    await db.delete(companies);
    await db.$client.end({ timeout: 1 });
  });
  afterAll(async () => {
    await stopDb?.();
  });

  /** One settled warm turn's reusable plugin lease, held by a terminal issue. */
  async function seedSettledWarmLease() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), pluginId = randomUUID();
    const issueId = randomUUID(), projectId = randomUUID(), executionWorkspaceId = randomUUID();
    const config = { provider: "fake-plugin", image: "fake:test", timeoutMs: 1234, reuseLease: true };
    await db.insert(companies).values({ id: companyId, name: "Acme", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Warm", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const [environmentRow] = await db.insert(environments).values({ name: "Reusable Plugin Sandbox", driver: "sandbox",
      status: "active", config }).returning();
    await db.insert(plugins).values({
      id: pluginId, pluginKey: "acme.reusable-sandbox-provider", packageName: "@acme/reusable-sandbox-provider",
      version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready", installOrder: 1,
      manifestJson: {
        id: "acme.reusable-sandbox-provider", apiVersion: 1, version: "1.0.0", displayName: "Reusable Sandbox Provider",
        description: "Test provider", author: "Paperclip", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: "fake-plugin", kind: "sandbox_provider", displayName: "Fake Plugin",
          supportsReusableLeases: true, configSchema: { type: "object" } }],
      },
    } as any);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "manual", status: "succeeded" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Reviewed and done", status: "done", priority: "medium" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Workspace", status: "active" });
    await db.insert(executionWorkspaces).values({ id: executionWorkspaceId, companyId, projectId, mode: "shared_workspace",
      strategyType: "project_primary", name: "Reusable workspace", status: "active", providerType: "local_fs" });
    const lease = await environmentService(db).acquireLease({
      companyId, environmentId: environmentRow!.id, executionWorkspaceId, issueId, heartbeatRunId: runId,
      leasePolicy: "reuse_by_environment", provider: "fake-plugin", providerLeaseId: "warm-sandbox",
      metadata: { agentId, driver: "sandbox", pluginId, pluginKey: "acme.reusable-sandbox-provider",
        sandboxProviderPlugin: true, ...config },
    });
    const call = vi.fn(async (_pluginId: string, method: string) => {
      order.push(method);
      if (method === "environmentDestroyLease") return undefined;
      throw new Error(`Unexpected plugin method: ${method}`);
    });
    const workerManager = {
      isRunning: vi.fn((id: string) => id === pluginId),
      call,
      getWorker: vi.fn(() => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"] })),
    } as unknown as PluginWorkerManager;
    const environment = environmentRow as unknown as Environment;
    return { companyId, runId, issueId, lease, environment, call,
      runtime: environmentRuntimeService(db, { pluginWorkerManager: workerManager }) };
  }

  it("saves the idle warm session before it destroys the sandbox", async () => {
    const seeded = await seedSettledWarmLease();
    closeWarm.mockImplementation(async () => { order.push("closeWarm"); return { closed: 1, busy: 0, failed: 0, failures: [] }; });

    const destroyed = await seeded.runtime.destroyReusableSandboxLeases({
      companyId: seeded.companyId, issueId: seeded.issueId, failureReason: "issue_terminal_done",
    });

    expect(closeWarm).toHaveBeenCalledWith({
      environmentId: seeded.environment.id,
      providerLeaseId: "warm-sandbox",
      runId: seeded.runId,
      reason: "issue_terminal_done",
    });
    expect(order).toEqual(["closeWarm", "environmentDestroyLease"]);
    expect(destroyed.map(entry => entry.lease.id)).toEqual([seeded.lease.id]);
    await expect(environmentService(db).getLeaseById(seeded.lease.id))
      .resolves.toMatchObject({ status: "expired", failureReason: "issue_terminal_done" });
  });

  it.each([
    { name: "busy", result: { closed: 0, busy: 1, failed: 0, failures: [] } },
    { name: "failed", result: { closed: 0, busy: 0, failed: 1, failures: [{ runId: "r", issueId: "i", environmentId: "e",
      providerLeaseId: "warm-sandbox", reason: "close failed: Unsafe archive symlink" }] } },
  ])("keeps the sandbox and names why when the warm close is $name", async ({ result }) => {
    const seeded = await seedSettledWarmLease();
    closeWarm.mockResolvedValue(result);
    const warn = vi.spyOn(logger, "warn");

    const destroyed = await seeded.runtime.destroyReusableSandboxLeases({
      companyId: seeded.companyId, issueId: seeded.issueId, failureReason: "issue_terminal_done",
    });

    expect(destroyed).toEqual([]);
    expect(seeded.call).not.toHaveBeenCalled();
    await expect(environmentService(db).getLeaseById(seeded.lease.id)).resolves.toMatchObject({ status: "active" });
    expect(warn).toHaveBeenCalledWith(
      expect.objectContaining({ leaseId: seeded.lease.id, failureReason: "issue_terminal_done", warmNativeSessions: result }),
      "kept reusable sandbox lease until its warm native session closes",
    );
  });

  it("keeps the sandbox when the warm close throws", async () => {
    const seeded = await seedSettledWarmLease();
    closeWarm.mockRejectedValue(new Error("controller detached"));

    const destroyed = await seeded.runtime.destroyReusableSandboxLeases({
      companyId: seeded.companyId, issueId: seeded.issueId, failureReason: "issue_terminal_cancelled",
    });

    expect(destroyed).toEqual([]);
    expect(seeded.call).not.toHaveBeenCalled();
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.lease.id));
    expect(row?.status).toBe("active");
  });
});
