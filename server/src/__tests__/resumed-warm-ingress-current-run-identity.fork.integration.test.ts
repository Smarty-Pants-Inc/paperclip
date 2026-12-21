// test-budget:allow-standalone-db: stand-alone black-box integration case for the runner-ingress call made on a reused warm sandbox lease; it needs its own process and embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  plugins,
} from "@paperclipai/db";
import type { Environment, EnvironmentStatus, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.ts";
import { recordWorkerProviderSpan } from "../services/plugin-host-services.js";
import { environmentRuntimeService } from "../services/environment-runtime.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres resumed warm runner ingress tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

interface IngressReceipt {
  runId: string | null;
  lease: {
    providerLeaseId?: string | null;
    metadata?: Record<string, unknown>;
    expiresAt?: string | null;
  };
  port: number;
  path: string;
}

describeEmbeddedPostgres("runner ingress credential identity on a reused warm lease", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  const driverKey = "resumed-warm-ingress";
  const pluginKey = `paperclip.warm-ingress-${pluginId.slice(0, 8)}`;
  const manifest: PaperclipPluginManifestV1 = {
    id: pluginKey,
    apiVersion: 1,
    version: "1.0.0",
    displayName: "Resumed warm ingress provider",
    description: "Real fixture provider for a resumed warm sandbox runner ingress call",
    author: "Fixture",
    categories: ["automation"],
    capabilities: ["environment.drivers.register"],
    entrypoints: { worker: "resumed-warm-ingress.fork.mjs" },
    environmentDrivers: [
      {
        driverKey,
        kind: "sandbox_provider",
        displayName: "Resumed warm ingress driver",
        supportsReusableLeases: true,
        sandboxCapabilities: { runnerWebSocketIngress: true },
        configSchema: {
          type: "object",
          properties: {
            root: { type: "string" },
            reuseLease: { type: "boolean" },
          },
        },
      },
    ],
  };

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("resumed-warm-ingress-run-identity");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "resumed-warm-ingress.fork.mjs"),
      manifest,
      config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1,
      hostHandlers: { "span.record": async (params, context) => recordWorkerProviderSpan(params, context) },
    });
  });

  beforeEach(() => {
    db = createDb(connectionString);
  });

  afterEach(async () => {
    await db.delete(environmentLeases);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
    await db.delete(agents);
    await db.delete(environments);
    await db.delete(plugins);
    await db.delete(companies);
    await db.$client.end({ timeout: 1 });
  });

  afterAll(async () => {
    await manager.stopAll();
    await stopDb?.();
  });

  async function seedFixture() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const environmentId = randomUUID();
    const issueId = randomUUID();
    const previousRunId = randomUUID();
    const currentRunId = randomUUID();
    const root = mkdtempSync(join(tmpdir(), "resumed-warm-ingress-"));
    const config = { provider: driverKey, root, reuseLease: true };
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey,
      packageName: `@paperclipai/warm-ingress-${pluginId.slice(0, 8)}`,
      version: "1.0.0",
      apiVersion: 1,
      categories: ["automation"],
      manifestJson: manifest,
      status: "ready",
      installOrder: 1,
      updatedAt: new Date(),
    } as any);
    await db.insert(companies).values({
      id: companyId,
      name: `Warm ingress tenant ${companyId.slice(0, 8)}`,
      status: "active",
      requireBoardApprovalForNewAgents: false,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Warm ingress runner ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      identifier: `WIR-${issueId.slice(0, 8)}`,
      title: "Resume the warm sandbox",
      status: "in_progress",
      priority: "medium",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    const createdAt = new Date();
    const updatedAt = new Date();
    const environmentName = `warm-ingress-env-${environmentId.slice(0, 8)}`;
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
        issueId,
        nativeIssueId: issueId,
        invocationSource: "manual",
        status: "running",
        createdAt,
        updatedAt,
      },
      {
        id: currentRunId,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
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
    return { companyId, agentId, issueId, environment, previousRunId, currentRunId, root };
  }

  function leaseInput(
    fixture: Awaited<ReturnType<typeof seedFixture>>,
    heartbeatRunId: string,
  ) {
    return {
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      issueId: fixture.issueId,
      environment: fixture.environment,
      adapterType: "paperclip_runner",
      persistedExecutionWorkspace: null,
      heartbeatRunId,
    };
  }

  async function acquireFreshLease(fixture: Awaited<ReturnType<typeof seedFixture>>) {
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquired = await runtime.acquireRunLease({ ...leaseInput(fixture, fixture.previousRunId), heartbeatRunId: fixture.currentRunId });
    expect(acquired.lease.leasePolicy).toBe("reuse_by_environment");
    expect(acquired.lease.heartbeatRunId).toBe(fixture.currentRunId);
    return { runtime, lease: acquired.lease };
  }

  async function acquireResumedWarmLease(fixture: Awaited<ReturnType<typeof seedFixture>>) {
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const first = await runtime.acquireRunLease(leaseInput(fixture, fixture.previousRunId));
    expect(first.lease.leasePolicy).toBe("reuse_by_environment");
    await db.update(heartbeatRuns)
      .set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, fixture.previousRunId));
    await runtime.releaseRunLeases(fixture.previousRunId);
    const resumed = await runtime.acquireRunLease(leaseInput(fixture, fixture.currentRunId));
    expect(resumed.lease.providerLeaseId).toBe(first.lease.providerLeaseId);
    expect(resumed.lease.heartbeatRunId).toBe(fixture.currentRunId);
    const renewal = resumed.lease.metadata?.runLeaseRenewal as { runId?: string; until?: number } | undefined;
    expect(renewal?.runId).toBe(fixture.previousRunId);
    expect(renewal?.until).toBeGreaterThan(Date.now());
    // The real lease row, not a synthetic snapshot, carries the predecessor renewal.
    const [stored] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, resumed.lease.id));
    expect(stored!.heartbeatRunId).toBe(fixture.currentRunId);
    expect((stored!.metadata as { runLeaseRenewal?: { runId?: string } }).runLeaseRenewal?.runId)
      .toBe(fixture.previousRunId);
    return { runtime, lease: resumed.lease, firstLease: first.lease };
  }

  function ingressReceipts(root: string): IngressReceipt[] {
    return readFileSync(join(root, "ingress-receipts.jsonl"), "utf8")
      .trim()
      .split("\n")
      .filter(Boolean)
      .map(line => JSON.parse(line) as IngressReceipt);
  }

  it("gives the provider the current run's ingress credential after a warm sandbox resume", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease } = await acquireResumedWarmLease(fixture);

      const endpoint = await runtime.getRunnerIngressEndpoint({
        environment: fixture.environment,
        lease,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
      });

      expect(endpoint.kind).toBe("authenticated_websocket");
      expect(endpoint.generation).toBe(`gen:${fixture.currentRunId}`);
      expect(endpoint.secretHeaders[0]?.value).toBe(`token:${fixture.currentRunId}`);
      const receipts = ingressReceipts(fixture.root);
      expect(receipts).toHaveLength(1);
      expect(receipts[0]!.runId).toBe(fixture.currentRunId);
      expect(receipts[0]!.lease.providerLeaseId).toBe(lease.providerLeaseId);
      expect(receipts[0]!.lease.metadata?.pluginId).toBe(pluginId);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("omits a predecessor run's renewal metadata from the provider ingress call", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease } = await acquireResumedWarmLease(fixture);

      await runtime.getRunnerIngressEndpoint({
        environment: fixture.environment,
        lease,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
      });

      const [receipt] = ingressReceipts(fixture.root);
      expect(receipt!.runId).toBe(fixture.currentRunId);
      expect(receipt!.lease.metadata?.runLeaseRenewal).toBeUndefined();
      expect(receipt!.lease.metadata?.pluginId).toBe(pluginId);
      expect(receipt!.lease.metadata?.providerMarker).toBe("provider-owned");
      // The host's snapshot still carries the provider's stale renewal; only the call omits it.
      expect((lease.metadata?.runLeaseRenewal as { runId?: string }).runId).toBe(fixture.previousRunId);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("keeps a fresh lease's provider metadata and credential unchanged", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease } = await acquireFreshLease(fixture);
      expect(lease.metadata?.runLeaseRenewal).toBeUndefined();
      const originalMetadata = JSON.parse(JSON.stringify(lease.metadata)) as Record<string, unknown>;

      const endpoint = await runtime.getRunnerIngressEndpoint({
        environment: fixture.environment,
        lease,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
      });

      const [receipt] = ingressReceipts(fixture.root);
      expect(receipt!.runId).toBe(fixture.currentRunId);
      expect(endpoint.generation).toBe(`gen:${fixture.currentRunId}`);
      expect(endpoint.secretHeaders[0]?.value).toBe(`token:${fixture.currentRunId}`);
      expect(receipt!.lease.metadata).toEqual(originalMetadata);
      expect(lease.metadata).toEqual(originalMetadata);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);
});
