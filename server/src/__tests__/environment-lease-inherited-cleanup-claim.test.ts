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
  plugins,
  projects,
  sandboxCreationOperations,
} from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { environmentRuntimeService } from "../services/environment-runtime.ts";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.ts";

// Listed here, not imported, so this file also runs unchanged on the build before the change.
const LEASE_CLEANUP_CLAIM_KEYS = ["sandboxStopAndRetain", "nativeWorkspaceExportResume", "pendingCleanupInFlight",
  "pendingCleanupAttemptId", "pendingCleanupController", "pendingCleanupLeaseExpiresAtMs", "pendingCleanupRetryAfterMs",
  "pendingCleanupRetryAttempts", "pendingCleanupRetryCapWarned"];

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_ENVIRONMENT_RUNTIME_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalTestDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// hq SMA-5140: a server restart cut a task's first run. Its sandbox was stopped
// with the claimed lease row as lease metadata. The continuation run resumed
// that sandbox, the provider handed the metadata back, and the NEW lease row
// was saved with the earlier row's stop intent and in-flight cleanup claim.
// The continuation succeeded, but no release could take that claim: the lease
// stayed `active`, and the run after it got a new sandbox and a fresh
// conversation. The lease service, the acquisition and the release are real
// here; only the provider is a stub.
describeEmbeddedPostgres("a resumed sandbox lease that inherited the earlier row's cleanup claim", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;
  const METHODS = ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease", "environmentStopLease"];
  const remoteCwd = "/home/user/paperclip-workspace";

  beforeAll(async () => {
    if (externalTestDatabaseUrl) connectionString = externalTestDatabaseUrl;
    else {
      const started = await startEmbeddedPostgresTestDatabase("environment-lease-inherited-cleanup-claim");
      stopDb = started.cleanup;
      connectionString = started.connectionString;
    }
  });
  beforeEach(() => { db = createDb(connectionString); });
  afterEach(async () => {
    vi.restoreAllMocks();
    await db.delete(sandboxCreationOperations);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(agents);
    await db.delete(environments);
    await db.delete(executionWorkspaces);
    await db.delete(plugins);
    await db.delete(projects);
    await db.delete(companies);
    await db.$client.end({ timeout: 1 });
  });
  afterAll(async () => { await stopDb?.(); });

  /** The cut run's sandbox, stopped at shutdown and resumed by the continuation run. */
  async function resumedAfterCutRun() {
    const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID(), pluginId = randomUUID();
    const cutRunId = randomUUID(), runId = randomUUID(), nextRunId = randomUUID();
    const projectId = randomUUID(), executionWorkspaceId = randomUUID();
    const sandbox = `bx_${randomUUID().slice(0, 8)}`;
    const providerConfig = { provider: "fake-plugin", image: "fake:test", timeoutMs: 300_000, reuseLease: true };
    await db.insert(companies).values({ id: companyId, name: "Acme", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(environments).values({ id: environmentId, name: "Reusable sandbox", driver: "sandbox", status: "active",
      config: providerConfig });
    await db.insert(plugins).values({
      id: pluginId, pluginKey: "acme.reusable-sandbox-provider", packageName: "@acme/reusable-sandbox-provider",
      version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready", installOrder: 1, updatedAt: new Date(),
      manifestJson: {
        id: "acme.reusable-sandbox-provider", apiVersion: 1, version: "1.0.0", displayName: "Reusable Sandbox Provider",
        description: "Test provider", author: "Paperclip", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: "fake-plugin", kind: "sandbox_provider", displayName: "Fake Plugin",
          supportsReusableLeases: true,
          configSchema: { type: "object", properties: { image: { type: "string" }, timeoutMs: { type: "number" }, reuseLease: { type: "boolean" } } } }],
      },
    } as never);
    await db.insert(projects).values({ id: projectId, companyId, name: "Project", status: "active" });
    await db.insert(executionWorkspaces).values({ id: executionWorkspaceId, companyId, projectId, mode: "isolated_workspace",
      strategyType: "project_primary", name: "Task workspace", status: "active", providerType: "cloud_sandbox",
      cwd: `/workspaces/${executionWorkspaceId}` });
    await db.insert(heartbeatRuns).values([cutRunId, runId, nextRunId].map(id => (
      { id, companyId, agentId, invocationSource: "assignment" as const, status: "running" })));
    const environment: Environment = { id: environmentId, name: "Reusable sandbox", description: null, driver: "sandbox",
      status: "active", config: providerConfig, envVars: {}, metadata: null, createdAt: new Date(), updatedAt: new Date() };

    // The provider keeps the lease metadata it is given with a stop and hands it
    // back when the sandbox is resumed.
    let keptByProvider: Record<string, unknown> = {};
    const stops: string[] = [];
    const call = vi.fn(async (_pluginId: string, method: string,
      params: { providerLeaseId?: string; leaseMetadata?: Record<string, unknown> }) => {
      if (method === "environmentAcquireLease") {
        const created = call.mock.calls.filter(([, name]) => name === "environmentAcquireLease").length;
        return { providerLeaseId: created === 1 ? sandbox : `bx_new_${created}`, metadata: { ...providerConfig, remoteCwd } };
      }
      if (method === "environmentStopLease") {
        keptByProvider = { ...params.leaseMetadata };
        stops.push(String(keptByProvider.pendingCleanupAttemptId));
        return { providerLeaseId: params.providerLeaseId, state: "stopped" };
      }
      if (method === "environmentResumeLease") return { providerLeaseId: params.providerLeaseId, metadata: { ...keptByProvider, remoteCwd } };
      throw new Error(`Unexpected plugin method: ${method}`);
    });
    const manager = { isRunning: vi.fn((id: string) => id === pluginId), call,
      getWorker: vi.fn(() => ({ supportedMethods: METHODS })) } as unknown as PluginWorkerManager;
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquire = (heartbeatRunId: string) => runtime.acquireRunLease({ companyId, environment, issueId: null, agentId,
      adapterType: "paperclip_runner", heartbeatRunId,
      persistedExecutionWorkspace: { id: executionWorkspaceId, mode: "isolated_workspace" } });
    const stored = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
    const end = (id: string, status: "interrupted" | "succeeded") => db.update(heartbeatRuns)
      .set({ status, finishedAt: new Date(Date.now() - 10 * 60_000) }).where(eq(heartbeatRuns.id, id));
    const release = async (heartbeatRunId: string) => {
      const errors: unknown[] = [];
      const released = await runtime.releaseRunLeases(heartbeatRunId, "released", (_leaseId, error) => errors.push(error), "stop_and_retain");
      return { errors, released: released.length };
    };
    const claimKeys = (metadata: Record<string, unknown> | null) =>
      LEASE_CLEANUP_CLAIM_KEYS.filter(key => Object.hasOwn(metadata ?? {}, key));

    // The task's first run creates the sandbox; a shutdown cuts it and stops the
    // sandbox through the stop-only road. The provider is given the claimed row.
    const cut = await acquire(cutRunId);
    expect(cut.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
    await end(cutRunId, "interrupted");
    expect(await release(cutRunId)).toEqual({ errors: [], released: 1 });
    expect((await stored(cut.lease.id)).status).toBe("released");
    expect(keptByProvider).toMatchObject({ pendingCleanupInFlight: true, sandboxStopAndRetain: { leaseId: cut.lease.id, runId: cutRunId } });

    // The continuation run resumes that sandbox on a new lease row.
    const resumed = await acquire(runId);
    expect(resumed.lease).toMatchObject({ status: "active", providerLeaseId: sandbox });
    expect(resumed.lease.id).not.toBe(cut.lease.id);
    expect(resumed.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "resumed" });
    return { sandbox, cut: cut.lease, lease: resumed.lease, runId, nextRunId, keptByProvider, stops, acquire, stored, end, release, claimKeys };
  }

  it("is released when its run succeeds, and the next run of the task resumes the same sandbox", async () => {
    const s = await resumedAfterCutRun();
    await s.end(s.runId, "succeeded");
    const outcome = await s.release(s.runId);
    const after = await s.stored(s.lease.id);

    // Without the change: no error, nothing released, and the lease stays `active`.
    expect({ ...outcome, status: after.status, released_at: after.releasedAt !== null })
      .toEqual({ errors: [], released: 1, status: "released", released_at: true });
    expect(after.metadata).toHaveProperty("sandboxStopAndRetainReceipt.leaseId", s.lease.id);
    expect(s.stops).toHaveLength(2);

    // The new row was never saved with the earlier row's claim.
    expect(s.claimKeys(s.lease.metadata)).toEqual([]);

    // The run after it finds a recorded reusable lease: same sandbox, not a new one.
    const next = await s.acquire(s.nextRunId);
    expect(next.lease.providerLeaseId).toBe(s.sandbox);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "resumed" });
    expect(s.claimKeys(next.lease.metadata)).toEqual([]);
  });

  it("is released even when the row was already saved with the earlier row's claim (hq lease 979849ce)", async () => {
    const s = await resumedAfterCutRun();
    // The row as the earlier build saved it: the cut run's stop intent, its
    // in-flight claim and the controller of the server process that wrote it.
    const inherited = Object.fromEntries(LEASE_CLEANUP_CLAIM_KEYS.filter(key => Object.hasOwn(s.keptByProvider, key))
      .map(key => [key, s.keptByProvider[key]]));
    expect(inherited).toMatchObject({ pendingCleanupInFlight: true, sandboxStopAndRetain: { leaseId: s.cut.id } });
    await db.update(environmentLeases).set({ metadata: { ...s.lease.metadata, ...inherited } }).where(eq(environmentLeases.id, s.lease.id));
    expect((await s.stored(s.lease.id)).status).toBe("active");

    await s.end(s.runId, "succeeded");
    const outcome = await s.release(s.runId);
    const after = await s.stored(s.lease.id);
    expect({ ...outcome, status: after.status, released_at: after.releasedAt !== null })
      .toEqual({ errors: [], released: 1, status: "released", released_at: true });
    expect(after.metadata).toHaveProperty("sandboxStopAndRetainReceipt.leaseId", s.lease.id);
    expect(after.metadata).toMatchObject({ pendingCleanupInFlight: false });
    expect(after.metadata).not.toHaveProperty("sandboxStopAndRetain");
  });
});
