// test-budget:allow-standalone-db: stand-alone black-box integration case for the runner-ingress call made on a reused warm sandbox; it needs its own process and embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  createDb,
  environments,
  heartbeatRuns,
  plugins,
} from "@paperclipai/db";
import type { Environment, EnvironmentLease, EnvironmentStatus } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.ts";
import { environmentRuntimeService } from "../services/environment-runtime.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres runner ingress run identity tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("runner ingress call run identity on a reused lease", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("runner-ingress-run-identity");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
  });

  beforeEach(() => {
    db = createDb(connectionString);
  });

  afterEach(async () => {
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
    const pluginKey = `paperclip.ingress-run-${pluginId.slice(0, 8)}`;
    return db.insert(plugins).values({
      id: pluginId,
      pluginKey,
      packageName: `@paperclipai/ingress-run-${pluginId.slice(0, 8)}`,
      version: "1.0.0",
      apiVersion: 1,
      categories: ["automation"],
      manifestJson: {
        id: pluginKey,
        apiVersion: 1,
        version: "1.0.0",
        displayName: `Ingress run provider ${pluginId.slice(0, 8)}`,
        description: "Fixture provider for a runner ingress call",
        author: "Fixture",
        categories: ["automation"],
        capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [
          {
            driverKey,
            kind: "sandbox_provider",
            displayName: `Ingress run driver ${driverKey}`,
            sandboxCapabilities: { runnerWebSocketIngress: true },
            configSchema: {
              type: "object",
              properties: {
                image: { type: "string" },
                timeoutMs: { type: "number" },
              },
            },
          },
        ],
      },
      status: "ready",
      installOrder: 1,
      updatedAt: new Date(),
    } as any);
  }

  async function seedFixture() {
    const pluginId = randomUUID();
    const driverKey = `ingress-run-driver-${pluginId.slice(0, 8)}`;
    const companyId = randomUUID();
    const agentId = randomUUID();
    const environmentId = randomUUID();
    const previousRunId = randomUUID();
    const currentRunId = randomUUID();
    const config = { provider: driverKey, image: "fixture-image", timeoutMs: 1234 };
    await insertSandboxProviderPlugin(pluginId, driverKey);
    await db.insert(companies).values({
      id: companyId,
      name: `Ingress tenant ${companyId.slice(0, 8)}`,
      status: "active",
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Ingress runner ${agentId.slice(0, 8)}`,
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
    const environmentName = `ingress-run-env-${environmentId.slice(0, 8)}`;
    await db.insert(environments).values({
      id: environmentId,
      name: environmentName,
      driver: "sandbox",
      status: "active",
      config,
      createdAt,
      updatedAt,
    });
    await db.insert(heartbeatRuns).values([
      {
        id: previousRunId,
        companyId,
        agentId,
        invocationSource: "manual",
        status: "running",
        createdAt,
        updatedAt,
      },
      {
        id: currentRunId,
        companyId,
        agentId,
        invocationSource: "manual",
        status: "running",
        createdAt,
        updatedAt,
      },
    ]);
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
    return { pluginId, driverKey, companyId, agentId, environment, previousRunId, currentRunId };
  }

  function buildLease(input: {
    pluginId: string;
    driverKey: string;
    companyId: string;
    environmentId: string;
    heartbeatRunId: string;
    renewalRunId: string;
  }): EnvironmentLease {
    const now = new Date();
    return {
      id: randomUUID(),
      companyId: input.companyId,
      environmentId: input.environmentId,
      executionWorkspaceId: null,
      issueId: null,
      heartbeatRunId: input.heartbeatRunId,
      status: "active",
      leasePolicy: "reuse_by_environment",
      provider: input.driverKey,
      providerLeaseId: `sandbox-lease-${input.pluginId.slice(0, 8)}`,
      acquiredAt: now,
      lastUsedAt: now,
      expiresAt: new Date(now.getTime() + 60_000),
      releasedAt: null,
      failureReason: null,
      cleanupStatus: null,
      metadata: {
        sandboxProviderPlugin: true,
        pluginId: input.pluginId,
        provider: input.driverKey,
        remoteCwd: "/workspace",
        runLeaseRenewal: {
          runId: input.renewalRunId,
          until: new Date(now.getTime() + 60_000).toISOString(),
        },
      },
      createdAt: now,
      updatedAt: now,
    };
  }

  function createIngressWorker(pluginId: string) {
    const worker = {
      isRunning: vi.fn((id: string) => id === pluginId),
      call: vi.fn(async () => ({
        kind: "authenticated_websocket",
        websocketUrl: "wss://sandbox.invalid/",
        secretHeaders: [{ name: "x-run-ingress", value: "fixture-token" }],
        generation: "gen-1",
      })),
      getWorker: vi.fn(() => ({
        supportedMethods: ["environmentRunnerIngressEndpoint"],
      })),
    };
    return worker as unknown as PluginWorkerManager & { call: ReturnType<typeof vi.fn> };
  }

  it("names the current run when a reused lease still carries the earlier run in its renewal metadata", async () => {
    const fixture = await seedFixture();
    const lease = buildLease({
      pluginId: fixture.pluginId,
      driverKey: fixture.driverKey,
      companyId: fixture.companyId,
      environmentId: fixture.environment.id,
      heartbeatRunId: fixture.currentRunId,
      renewalRunId: fixture.previousRunId,
    });
    expect(lease.heartbeatRunId).toBe(fixture.currentRunId);
    expect((lease.metadata?.runLeaseRenewal as { runId?: string }).runId).toBe(fixture.previousRunId);
    const worker = createIngressWorker(fixture.pluginId);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });

    const endpoint = await runtime.getRunnerIngressEndpoint({
      environment: fixture.environment,
      lease,
      port: 8080,
      path: "/",
    });

    expect(endpoint.kind).toBe("authenticated_websocket");
    expect(worker.call).toHaveBeenCalledTimes(1);
    const [calledPluginId, method, params] = worker.call.mock.calls[0] as [string, string, Record<string, unknown>];
    expect(calledPluginId).toBe(fixture.pluginId);
    expect(method).toBe("environmentRunnerIngressEndpoint");
    expect(params.runId).toBe(fixture.currentRunId);
  });

  it("makes one runner ingress call when the lease owner and renewal metadata name the same run", async () => {
    const fixture = await seedFixture();
    const lease = buildLease({
      pluginId: fixture.pluginId,
      driverKey: fixture.driverKey,
      companyId: fixture.companyId,
      environmentId: fixture.environment.id,
      heartbeatRunId: fixture.currentRunId,
      renewalRunId: fixture.currentRunId,
    });
    expect(lease.heartbeatRunId).toBe(fixture.currentRunId);
    expect((lease.metadata?.runLeaseRenewal as { runId?: string }).runId).toBe(fixture.currentRunId);
    const worker = createIngressWorker(fixture.pluginId);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });

    const endpoint = await runtime.getRunnerIngressEndpoint({
      environment: fixture.environment,
      lease,
      port: 8080,
      path: "/",
    });

    expect(endpoint.kind).toBe("authenticated_websocket");
    expect(worker.call).toHaveBeenCalledTimes(1);
    const [calledPluginId, method, params] = worker.call.mock.calls[0] as [string, string, Record<string, unknown>];
    expect(calledPluginId).toBe(fixture.pluginId);
    expect(method).toBe("environmentRunnerIngressEndpoint");
    expect(params.port).toBe(8080);
    expect(params.path).toBe("/");
  });
});
