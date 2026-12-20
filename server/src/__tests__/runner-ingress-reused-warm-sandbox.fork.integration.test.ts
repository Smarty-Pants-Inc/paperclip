// test-budget:allow-standalone-db: fork-only black-box proof that two runs on one reused warm fake-sandbox lease request separate runner ingress records; boots the real fake-sandbox plugin worker and embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { readFile, rm } from "node:fs/promises";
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
import type { Environment, EnvironmentStatus } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { environmentRuntimeService } from "../services/environment-runtime.ts";
import fakeSandboxManifest from "../../../packages/plugins/paperclip-plugin-fake-sandbox/src/manifest.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres reused warm sandbox runner ingressed tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

interface IngressRecord {
  key: string;
  runId: string | null;
  renewalRunId: string | null;
  providerLeaseId: string | null;
  port: number;
  path: string;
}

describeEmbeddedPostgres("runner ingress records across a reused warm sandbox lease", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;
  let manager!: ReturnType<typeof createPluginWorkerManager>;
  let pluginId: string;
  const tempRoots: string[] = [];

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("runner-ingress-reused-warm-sandbox");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
    manager = createPluginWorkerManager();
    pluginId = randomUUID();
    await manager.startWorker(pluginId, {
      entrypointPath: join(
        import.meta.dirname,
        "../../../packages/plugins/paperclip-plugin-fake-sandbox/src/worker.ts",
      ),
      manifest: fakeSandboxManifest,
      config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1,
      hostHandlers: {},
    });
  });

  beforeEach(() => {
    db = createDb(connectionString);
  });

  afterEach(async () => {
    while (tempRoots.length > 0) {
      const root = tempRoots.pop();
      if (root) await rm(root, { recursive: true, force: true }).catch(() => undefined);
    }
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
    const runAId = randomUUID();
    const runBId = randomUUID();
    const driverKey = "fake-plugin";
    const config = { provider: driverKey, image: "fake:latest", timeoutMs: 5_000, reuseLease: true };
    const now = new Date();

    await db.insert(plugins).values({
      id: pluginId,
      pluginKey: fakeSandboxManifest.id,
      packageName: "@paperclipai/plugin-fake-sandbox",
      version: fakeSandboxManifest.version,
      apiVersion: 1,
      categories: fakeSandboxManifest.categories,
      manifestJson: fakeSandboxManifest as any,
      status: "ready",
      installOrder: 1,
      updatedAt: now,
    } as any);
    await db.insert(companies).values({
      id: companyId,
      name: `Reused warm sandbox ${companyId.slice(0, 8)}`,
      status: "active",
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Runner ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Reuse one warm sandbox",
      status: "in_progress",
      assigneeAgentId: agentId,
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(heartbeatRuns).values([
      {
        id: runAId,
        companyId,
        agentId,
        issueId,
        invocationSource: "manual",
        status: "running",
        createdAt: now,
        updatedAt: now,
      },
      {
        id: runBId,
        companyId,
        agentId,
        issueId,
        invocationSource: "manual",
        status: "running",
        createdAt: now,
        updatedAt: now,
      },
    ]);
    const environmentName = `reused-warm-sandbox-${environmentId.slice(0, 8)}`;
    await db.insert(environments).values({
      id: environmentId,
      name: environmentName,
      driver: "sandbox",
      status: "active",
      config,
      createdAt: now,
      updatedAt: now,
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
      createdAt: now,
      updatedAt: now,
    };
    return { companyId, agentId, environment, issueId, runAId, runBId };
  }

  it("records run A's and run B's runner ingress separately on the same reused warm lease", async () => {
    const fixture = await seedFixture();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquisitionInput = {
      companyId: fixture.companyId,
      environment: fixture.environment,
      issueId: fixture.issueId,
      agentId: fixture.agentId,
      adapterType: "paperclip_runner",
      persistedExecutionWorkspace: null,
    };

    const first = await runtime.acquireRunLease({ ...acquisitionInput, heartbeatRunId: fixture.runAId });
    expect(first.lease.heartbeatRunId).toBe(fixture.runAId);
    expect(first.lease.metadata?.sandboxLeaseAcquisition).toEqual({ outcome: "created" });
    expect((first.lease.metadata?.runLeaseRenewal as { runId?: string } | undefined)?.runId).toBe(fixture.runAId);
    const rootDir = first.lease.metadata?.fakeRootDir;
    expect(typeof rootDir).toBe("string");
    tempRoots.push(rootDir as string);

    const firstIngress = await runtime.getRunnerIngressEndpoint({
      environment: fixture.environment,
      lease: first.lease,
      port: 43_127,
      path: `/api/runner/v1/connect/${fixture.runAId}`,
    });
    expect(firstIngress.kind).toBe("authenticated_websocket");

    // Run A ends and releases its lease; the provider keeps the warm sandbox.
    await db.update(heartbeatRuns).set({
      status: "succeeded",
      finishedAt: new Date(),
      updatedAt: new Date(),
    }).where(eq(heartbeatRuns.id, fixture.runAId));
    const released = await runtime.releaseRunLeases(fixture.runAId);
    expect(released).toHaveLength(1);
    expect(released[0]?.lease.status).toBe("released");

    // Run B reuses the same provider lease. Its renewal metadata still names A.
    const second = await runtime.acquireRunLease({ ...acquisitionInput, heartbeatRunId: fixture.runBId });
    expect(second.lease.heartbeatRunId).toBe(fixture.runBId);
    expect(second.lease.providerLeaseId).toBe(first.lease.providerLeaseId);
    expect(second.lease.metadata?.sandboxLeaseAcquisition).toEqual({ outcome: "resumed" });
    expect(second.lease.metadata?.fakeRootDir).toBe(rootDir);
    expect((second.lease.metadata?.runLeaseRenewal as { runId?: string } | undefined)?.runId).toBe(fixture.runAId);

    const secondIngress = await runtime.getRunnerIngressEndpoint({
      environment: fixture.environment,
      lease: second.lease,
      port: 43_127,
      path: `/api/runner/v1/connect/${fixture.runBId}`,
    });
    expect(secondIngress.kind).toBe("authenticated_websocket");

    const records = (await readFile(join(rootDir as string, "runner-ingress-records.jsonl"), "utf8"))
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as IngressRecord);
    expect(records).toHaveLength(2);
    expect(records.map((record) => record.key)).toEqual([fixture.runAId, fixture.runBId]);
    expect(records.map((record) => record.providerLeaseId)).toEqual([
      first.lease.providerLeaseId,
      first.lease.providerLeaseId,
    ]);
  });
});
