// test-budget:allow-standalone-db: stand-alone black-box integration case for the runner-ingress call made on a reused warm sandbox lease; it needs its own process and embedded PostgreSQL.
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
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
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.ts";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres resumed warm runner ingress tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

interface IngressReceipt {
  requestedRunId: string | null;
  renewalRunId: string | null;
  pathRunId: string | null;
  allocation: string;
  generationSeed: string;
  generation: string;
  keyName: string;
  keySha256: string;
  port: number;
  path: string;
}

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");
const expectedGeneration = (allocation: string, seed: string) =>
  sha256(`fixture-generation:${allocation}:${seed}`);
const credentialValue = (allocation: string, seed: string) =>
  sha256(`fixture-credential:${allocation}:${expectedGeneration(allocation, seed)}`);
const expectedKeyHash = (allocation: string, seed: string) =>
  sha256(credentialValue(allocation, seed));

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

  const startIngressWorker = () => manager.startWorker(pluginId, {
    entrypointPath: join(import.meta.dirname, "fixtures", "resumed-warm-ingress.fork.mjs"),
    manifest,
    config: {},
    execArgv: ["--import", import.meta.resolve("tsx")],
    instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
    apiVersion: 1,
    hostHandlers: { "span.record": async (params, context) => recordWorkerProviderSpan(params, context) },
  });

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("resumed-warm-ingress-run-identity");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
    await startIngressWorker();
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

  async function acquireFreshLease(fixture: Awaited<ReturnType<typeof seedFixture>>, environment = fixture.environment) {
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquired = await runtime.acquireRunLease({
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      issueId: fixture.issueId,
      environment,
      adapterType: "paperclip_runner",
      persistedExecutionWorkspace: null,
      heartbeatRunId: fixture.currentRunId,
    });
    expect(acquired.lease.leasePolicy).toBe("reuse_by_environment");
    expect(acquired.lease.heartbeatRunId).toBe(fixture.currentRunId);
    return { runtime, lease: acquired.lease };
  }

  async function acquireFirstLease(fixture: Awaited<ReturnType<typeof seedFixture>>) {
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const first = await runtime.acquireRunLease(leaseInput(fixture, fixture.previousRunId));
    expect(first.lease.leasePolicy).toBe("reuse_by_environment");
    expect((first.lease.metadata?.runLeaseRenewal as { runId?: string } | undefined)?.runId)
      .toBe(fixture.previousRunId);
    return { runtime, lease: first.lease };
  }

  async function handoffToCurrentRun(
    fixture: Awaited<ReturnType<typeof seedFixture>>,
    runtime: ReturnType<typeof environmentRuntimeService>,
    previousLeaseId: string,
  ) {
    await db.update(heartbeatRuns)
      .set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, fixture.previousRunId));
    await runtime.releaseRunLeases(fixture.previousRunId);
    const resumed = await runtime.acquireRunLease(leaseInput(fixture, fixture.currentRunId));
    expect(resumed.lease.providerLeaseId).toBe(
      (await db.select({ providerLeaseId: environmentLeases.providerLeaseId }).from(environmentLeases)
        .where(eq(environmentLeases.id, previousLeaseId)))[0]!.providerLeaseId,
    );
    expect(resumed.lease.heartbeatRunId).toBe(fixture.currentRunId);
    const renewal = resumed.lease.metadata?.runLeaseRenewal as { runId?: string; until?: number } | undefined;
    expect(renewal?.runId).toBe(fixture.previousRunId);
    expect(renewal?.until).toBeGreaterThan(Date.now());
    // The real lease row, not a synthetic snapshot, carries the predecessor renewal.
    const [stored] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, resumed.lease.id));
    expect(stored!.heartbeatRunId).toBe(fixture.currentRunId);
    expect((stored!.metadata as { runLeaseRenewal?: { runId?: string } }).runLeaseRenewal?.runId)
      .toBe(fixture.previousRunId);
    return resumed.lease;
  }

  async function retainedTarget(
    fixture: Awaited<ReturnType<typeof seedFixture>>,
    runtime: ReturnType<typeof environmentRuntimeService>,
    lease: Awaited<ReturnType<typeof acquireFirstLease>>["lease"],
  ) {
    const target = await resolveEnvironmentExecutionTarget({
      db,
      companyId: fixture.companyId,
      adapterType: "paperclip_runner",
      environment: fixture.environment as never,
      leaseId: lease.id,
      leaseMetadata: lease.metadata as Record<string, unknown>,
      lease,
      environmentRuntime: runtime,
    });
    expect(target?.kind).toBe("remote");
    if (!target || target.kind !== "remote" || target.transport !== "sandbox") throw new Error("sandbox target expected");
    expect(typeof target.getRunnerIngressEndpoint).toBe("function");
    return target;
  }

  function ingressReceipts(root: string): IngressReceipt[] {
    return readFileSync(join(root, "ingress-receipts.jsonl"), "utf8")
      .trim()
      .split("\n")
      .filter(Boolean)
      .map(line => JSON.parse(line) as IngressReceipt);
  }

  function expectCurrentRunCredential(
    receipt: IngressReceipt,
    allocation: string,
    runId: string,
    staleRunId: string,
  ) {
    expect(receipt.allocation).toBe(allocation);
    expect(receipt.generationSeed).toBe(runId);
    expect(receipt.generation).toBe(expectedGeneration(allocation, runId));
    expect(receipt.generation).not.toBe(expectedGeneration(allocation, staleRunId));
    expect(receipt.keyName).toBe("x-fixture-preview-token");
    expect(receipt.keySha256).toBe(expectedKeyHash(allocation, runId));
    expect(receipt.keySha256).not.toBe(expectedKeyHash(allocation, staleRunId));
  }

  function reportProofRow(
    row: string,
    receipt: IngressReceipt,
    allocation: string,
    currentRunId: string,
    previousRunId: string,
  ) {
    const expected = expectedKeyHash(allocation, currentRunId);
    console.log(
      `proof row=${row} keyName=${receipt.keyName} keySha256=${receipt.keySha256} generation=${receipt.generation}`
      + ` expectedKeySha256=${expected} matchesCurrentRun=${receipt.keySha256 === expected}`
      + ` matchesPreviousRun=${receipt.keySha256 === expectedKeyHash(allocation, previousRunId)}`,
    );
  }

  it("held handover: A's retained target names B's credential on the reused warm lease", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease: leaseA } = await acquireFirstLease(fixture);
      const targetA = await retainedTarget(fixture, runtime, leaseA);
      const leaseB = await handoffToCurrentRun(fixture, runtime, leaseA.id);
      const allocation = leaseB.providerLeaseId!;
      expect(allocation).toBe(leaseA.providerLeaseId!);

      const endpoint = await targetA.getRunnerIngressEndpoint!({
        leaseId: leaseA.id,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
        runId: fixture.currentRunId,
      });

      const receipts = ingressReceipts(fixture.root);
      expect(receipts).toHaveLength(1);
      reportProofRow("held_handover", receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
      expect(endpoint.kind).toBe("authenticated_websocket");
      expect(endpoint.secretHeaders.map(header => header.name)).toEqual(["x-fixture-preview-token"]);
      expect(sha256(endpoint.secretHeaders[0]!.value)).toBe(expectedKeyHash(allocation, fixture.currentRunId));
      expectCurrentRunCredential(receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
      // The retained target still carries A's renewal snapshot; only the call omits it.
      expect((leaseA.metadata?.runLeaseRenewal as { runId?: string }).runId).toBe(fixture.previousRunId);
      expect((leaseB.metadata?.runLeaseRenewal as { runId?: string }).runId).toBe(fixture.previousRunId);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("restarted handover: A's retained target still names B's credential after the provider worker restarts", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease: leaseA } = await acquireFirstLease(fixture);
      const targetA = await retainedTarget(fixture, runtime, leaseA);
      await manager.stopAll();
      await startIngressWorker();
      const restartedRuntime = environmentRuntimeService(db, { pluginWorkerManager: manager });
      const leaseB = await handoffToCurrentRun(fixture, restartedRuntime, leaseA.id);
      const allocation = leaseB.providerLeaseId!;

      const endpoint = await targetA.getRunnerIngressEndpoint!({
        leaseId: leaseA.id,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
        runId: fixture.currentRunId,
      });

      const receipts = ingressReceipts(fixture.root);
      expect(receipts).toHaveLength(1);
      reportProofRow("restarted_handover", receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
      expect(endpoint.secretHeaders.map(header => header.name)).toEqual(["x-fixture-preview-token"]);
      expect(sha256(endpoint.secretHeaders[0]!.value)).toBe(expectedKeyHash(allocation, fixture.currentRunId));
      expectCurrentRunCredential(receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 90_000);

  it("fresh control: a fresh lease keeps its own renewal metadata and credential", async () => {
    const fixture = await seedFixture();
    try {
      const freshEnvironmentId = randomUUID();
      const freshRoot = join(fixture.root, "fresh");
      mkdirSync(freshRoot, { recursive: true });
      const freshConfig = { provider: driverKey, root: freshRoot, reuseLease: true };
      const createdAt = new Date();
      const name = `warm-ingress-fresh-${freshEnvironmentId.slice(0, 8)}`;
      await db.insert(environments).values({
        id: freshEnvironmentId,
        name,
        driver: "sandbox",
        status: "active",
        config: freshConfig,
        createdAt,
        updatedAt: createdAt,
      });
      const freshEnvironment: Environment = {
        ...fixture.environment,
        id: freshEnvironmentId,
        name,
        config: freshConfig,
        createdAt,
        updatedAt: createdAt,
      };
      const { runtime, lease } = await acquireFreshLease(fixture, freshEnvironment);
      expect((lease.metadata?.runLeaseRenewal as { runId?: string } | undefined)?.runId)
        .toBe(fixture.currentRunId);
      const originalMetadata = JSON.parse(JSON.stringify(lease.metadata)) as Record<string, unknown>;
      const target = await retainedTarget(fixture, runtime, lease);

      const endpoint = await target.getRunnerIngressEndpoint!({
        leaseId: lease.id,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
        runId: fixture.currentRunId,
      });

      const receipts = ingressReceipts(freshRoot);
      expect(receipts).toHaveLength(1);
      reportProofRow("fresh_control", receipts[0]!, lease.providerLeaseId!, fixture.currentRunId, fixture.previousRunId);
      expect(endpoint.secretHeaders.map(header => header.name)).toEqual(["x-fixture-preview-token"]);
      expect(sha256(endpoint.secretHeaders[0]!.value)).toBe(expectedKeyHash(lease.providerLeaseId!, fixture.currentRunId));
      expectCurrentRunCredential(receipts[0]!, lease.providerLeaseId!, fixture.currentRunId, fixture.previousRunId);
      expect(receipts[0]!.renewalRunId).toBe(fixture.currentRunId);
      expect(receipts[0]!.keyName).toBe("x-fixture-preview-token");
      expect(lease.metadata).toEqual(originalMetadata);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);

  it("failed same-run retry: the retry after a preview failure still selects B's credential", async () => {
    const fixture = await seedFixture();
    try {
      const { runtime, lease: leaseA } = await acquireFirstLease(fixture);
      const targetA = await retainedTarget(fixture, runtime, leaseA);
      const leaseB = await handoffToCurrentRun(fixture, runtime, leaseA.id);
      const allocation = leaseB.providerLeaseId!;
      mkdirSync(fixture.root, { recursive: true });
      const failMarker = join(fixture.root, "fail-next-ingress");
      await import("node:fs/promises").then(fs => fs.writeFile(failMarker, "1"));
      const request = {
        leaseId: leaseA.id,
        port: 43_127,
        path: `/api/runner/v1/connect/${fixture.currentRunId}`,
        runId: fixture.currentRunId,
      };
      await expect(targetA.getRunnerIngressEndpoint!(request)).rejects.toThrow();
      const endpoint = await targetA.getRunnerIngressEndpoint!(request);
      const receipts = ingressReceipts(fixture.root);
      expect(receipts).toHaveLength(1);
      reportProofRow("failed_same_run_retry", receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
      expect(endpoint.secretHeaders.map(header => header.name)).toEqual(["x-fixture-preview-token"]);
      expect(sha256(endpoint.secretHeaders[0]!.value)).toBe(expectedKeyHash(allocation, fixture.currentRunId));
      expectCurrentRunCredential(receipts[0]!, allocation, fixture.currentRunId, fixture.previousRunId);
    } finally {
      rmSync(fixture.root, { recursive: true, force: true });
    }
  }, 60_000);
});
