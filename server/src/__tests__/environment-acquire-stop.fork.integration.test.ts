// test-budget:allow-standalone-db: stand-alone black-box integration case for a provider call that outlives a run stop; it needs its own process and embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  heartbeatRuns,
  plugins,
  sandboxCreationOperations,
} from "@paperclipai/db";
import type { Environment, EnvironmentStatus } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.ts";
import { environmentRuntimeService } from "../services/environment-runtime.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres environment lease acquisition tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("sandbox lease acquisition and a stopped run", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("environment-acquire-stop");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
  });

  beforeEach(() => {
    db = createDb(connectionString);
  });

  afterEach(async () => {
    await db.delete(sandboxCreationOperations);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(agents);
    await db.delete(environments);
    await db.delete(plugins);
    await db.delete(companies);
    await db.$client.end({ timeout: 1 });
  });

  afterAll(async () => {
    await stopDb?.();
  });

  function insertSandboxProviderPlugin(pluginId: string, driverKey: string) {
    const pluginKey = `paperclip.acquire-stop-${pluginId.slice(0, 8)}`;
    return db.insert(plugins).values({
      id: pluginId,
      pluginKey,
      packageName: `@paperclipai/acquire-stop-${pluginId.slice(0, 8)}`,
      version: "1.0.0",
      apiVersion: 1,
      categories: ["automation"],
      manifestJson: {
        id: pluginKey,
        apiVersion: 1,
        version: "1.0.0",
        displayName: `Acquire stop provider ${pluginId.slice(0, 8)}`,
        description: "Fixture provider for a lease acquisition wait",
        author: "Paperclip",
        categories: ["automation"],
        capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: `Acquire stop driver ${driverKey}`, configSchema: { type: "object" } }],
      },
      status: "ready",
      installOrder: 1,
      updatedAt: new Date(),
    } as any);
  }

  async function seedEnvironment(config: Record<string, unknown>) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const environmentId = randomUUID();
    const runId = randomUUID();
    const environmentName = `acquire-stop-env-${environmentId.slice(0, 8)}`;
    await db.insert(companies).values({
      id: companyId,
      name: `Acquire stop tenant ${companyId.slice(0, 8)}`,
      status: "active",
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Lease waiter ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    const createdAt = new Date();
    const updatedAt = new Date();
    await db.insert(environments).values({
      id: environmentId,
      name: environmentName,
      driver: "sandbox",
      status: "active",
      config,
      createdAt,
      updatedAt,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "manual",
      status: "running",
      createdAt,
      updatedAt,
    });
    const environment: Environment = {
      id: environmentId,
      name: environmentName,
      description: null,
      driver: "sandbox",
      status: "active" as EnvironmentStatus,
      config,
      envVars: {},
      metadata: null,
      createdAt,
      updatedAt,
    };
    return { companyId, agentId, environment, runId };
  }

  function createProviderWorker(pluginId: string) {
    return {
      isRunning: vi.fn((id: string) => id === pluginId),
      call: vi.fn(async () => {
        throw new Error("Unexpected provider call");
      }),
      getWorker: vi.fn(() => ({
        supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"],
      })),
    } as unknown as PluginWorkerManager;
  }

  it("rejects a sandbox lease acquisition that is still waiting on the provider once the run is stopped", async () => {
    const pluginId = randomUUID();
    const driverKey = `acquire-stop-driver-${pluginId.slice(0, 8)}`;
    const config = { provider: driverKey, image: "fixture-image", timeoutMs: 1234 };
    await insertSandboxProviderPlugin(pluginId, driverKey);
    const { companyId, environment, runId } = await seedEnvironment(config);
    const worker = createProviderWorker(pluginId);
    let releaseProvider!: (lease: { providerLeaseId: string; metadata: Record<string, unknown> }) => void;
    const providerGate = new Promise<{ providerLeaseId: string; metadata: Record<string, unknown> }>((resolve) => {
      releaseProvider = resolve;
    });
    vi.mocked(worker.call).mockImplementation(async (_id, method) => {
      if (method !== "environmentAcquireLease") throw new Error(`Unexpected ${method}`);
      return await providerGate;
    });
    const service = environmentRuntimeService(db, { pluginWorkerManager: worker });
    const controller = new AbortController();
    const acquisition = service.acquireRunLease({
      companyId,
      environment,
      issueId: null,
      heartbeatRunId: runId,
      persistedExecutionWorkspace: null,
      adapterType: "paperclip_runner",
      signal: controller.signal,
    } as any);

    try {
      const abortTimer = setTimeout(() => controller.abort(), 100);
      let timeoutTimer: ReturnType<typeof setTimeout> | undefined;
      let outcome: "rejected" | "resolved" | "timeout";
      try {
        outcome = await Promise.race([
          acquisition.then(
            () => "resolved" as const,
            () => "rejected" as const,
          ),
          new Promise<"timeout">((resolve) => {
            timeoutTimer = setTimeout(() => resolve("timeout"), 2_000);
          }),
        ]);
      } finally {
        clearTimeout(abortTimer);
        if (timeoutTimer) clearTimeout(timeoutTimer);
      }
      expect(outcome, "acquireRunLease must reject within 2000 ms after Stop aborts the signal").toBe("rejected");
    } finally {
      releaseProvider({
        providerLeaseId: `stopped-wait-lease-${pluginId.slice(0, 8)}`,
        metadata: { provider: driverKey, remoteCwd: "/workspace" },
      });
      await acquisition.catch(() => undefined);
    }
  });

  it("resolves a sandbox lease acquisition when the run is not stopped and the provider answers", async () => {
    const pluginId = randomUUID();
    const driverKey = `acquire-stop-driver-${pluginId.slice(0, 8)}`;
    const config = { provider: driverKey, image: "fixture-image", timeoutMs: 1234 };
    await insertSandboxProviderPlugin(pluginId, driverKey);
    const { companyId, environment, runId } = await seedEnvironment(config);
    const worker = createProviderWorker(pluginId);
    let releaseProvider!: (lease: { providerLeaseId: string; metadata: Record<string, unknown> }) => void;
    const providerGate = new Promise<{ providerLeaseId: string; metadata: Record<string, unknown> }>((resolve) => {
      releaseProvider = resolve;
    });
    let providerStarted!: () => void;
    const providerCallStarted = new Promise<void>((resolve) => {
      providerStarted = resolve;
    });
    vi.mocked(worker.call).mockImplementation(async (_id, method) => {
      if (method !== "environmentAcquireLease") throw new Error(`Unexpected ${method}`);
      providerStarted();
      return await providerGate;
    });
    const service = environmentRuntimeService(db, { pluginWorkerManager: worker });
    const acquisition = service.acquireRunLease({
      companyId,
      environment,
      issueId: null,
      heartbeatRunId: runId,
      persistedExecutionWorkspace: null,
      adapterType: "paperclip_runner",
    } as any);

    try {
      await providerCallStarted;
      releaseProvider({
        providerLeaseId: `answered-lease-${pluginId.slice(0, 8)}`,
        metadata: { provider: driverKey, remoteCwd: "/workspace" },
      });
      const acquired = await acquisition;
      expect(acquired.lease.providerLeaseId).toBe(`answered-lease-${pluginId.slice(0, 8)}`);
    } finally {
      releaseProvider({
        providerLeaseId: `answered-lease-${pluginId.slice(0, 8)}`,
        metadata: { provider: driverKey, remoteCwd: "/workspace" },
      });
    }
  });
});
