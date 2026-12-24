import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import type { Db } from "@paperclipai/db";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, heartbeatRuns, issues, plugins } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";

// Fork guard for pending-cleanup sweep selection priority under the concurrent sweep:
// the sweep runs up to 8 independent teardowns at once and drains pages of 20 one after
// another. A fresh lease has the lowest attempt count, so it is selected on the first
// page ahead of older capped leases and retried exactly once, while no lease outside
// the seeded set is touched. Completion order within a page is not asserted.
const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

describePostgres("pending-cleanup sweep selection priority under the concurrent sweep (fork)", () => {
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let callLogDir: string;
  let callLogPath: string;
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  const driverKey = "cleanup";
  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`,
    apiVersion: 1,
    version: "1.0.0",
    displayName: "Pending cleanup ordering",
    description: "Deterministic cleanup provider for the pending-cleanup sweep guard",
    author: "Paperclip",
    categories: ["automation"],
    capabilities: ["environment.drivers.register"],
    entrypoints: { worker: "recovery-pending-cleanup-release.fork.mjs" },
    environmentDrivers: [{ driverKey, displayName: "Cleanup", configSchema: { type: "object" } }],
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-recovery-order-");
    db = createDb(database.connectionString);
    callLogDir = await mkdtemp(join(tmpdir(), "paperclip-cleanup-order-"));
    callLogPath = join(callLogDir, "release-calls.log");
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "../../__tests__/fixtures/recovery-pending-cleanup-release.fork.mjs"),
      manifest,
      config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1,
      hostHandlers: {},
    });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await manager.stopAll();
    await db?.$client.end();
    await database?.cleanup();
    if (callLogDir) await rm(callLogDir, { recursive: true, force: true });
  });

  async function seedRun() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `T${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Recovery", role: "engineer", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Recover this run", status: "in_progress", assigneeAgentId: agentId });
    return (await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "automation", status: "running", runtimeMode: "legacy" }).returning())[0];
  }

  it("selects a fresh pending-cleanup lease on the first page, retries it exactly once, and touches no other lease", async () => {
    const run = await seedRun();
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey: manifest.id,
      packageName: "recovery-pending-cleanup-release",
      version: manifest.version,
      apiVersion: 1,
      categories: manifest.categories,
      status: "ready",
      manifestJson: manifest,
    });
    const envId = randomUUID();
    await db.insert(environments).values({
      id: envId,
      name: `Sweep priority env ${envId}`,
      driver: "plugin",
      status: "active",
      config: { pluginKey: manifest.id, driverKey, driverConfig: {} },
    });
    const staleAt = new Date(Date.now() - 2 * 60 * 60_000);
    const cappedIds: string[] = [];
    for (let i = 0; i < 22; i++) {
      const id = randomUUID();
      cappedIds.push(id);
      await db.insert(environmentLeases).values({
        id,
        companyId: run.companyId,
        environmentId: envId,
        heartbeatRunId: run.id,
        status: "pending_cleanup",
        leasePolicy: "reuse_by_environment",
        provider: `plugin:${manifest.id}:${driverKey}`,
        providerLeaseId: `capped-${i}`,
        failureReason: "plugin_runner_task_cleanup_unconfirmed",
        cleanupStatus: "failed",
        updatedAt: new Date(staleAt.getTime() + i * 1000),
        metadata: {
          driver: "plugin",
          pluginId,
          pluginKey: manifest.id,
          driverKey,
          pluginLeaseCleanupMethod: "release",
          callLogPath,
          failRelease: true,
          pendingCleanupRetryAttempts: 5,
          pendingCleanupRetryAfterMs: staleAt.getTime(),
        },
      });
    }
    const freshId = randomUUID();
    const freshProviderLeaseId = "fresh-task-1";
    await db.insert(environmentLeases).values({
      id: freshId,
      companyId: run.companyId,
      environmentId: envId,
      heartbeatRunId: run.id,
      status: "pending_cleanup",
      leasePolicy: "reuse_by_environment",
      provider: `plugin:${manifest.id}:${driverKey}`,
      providerLeaseId: freshProviderLeaseId,
      failureReason: "plugin_runner_task_cleanup_unconfirmed",
      cleanupStatus: "failed",
      updatedAt: new Date(),
      metadata: {
        driver: "plugin",
        pluginId,
        pluginKey: manifest.id,
        driverKey,
        pluginLeaseCleanupMethod: "release",
        callLogPath,
      },
    });

    // This suite runs on its own disposable database, so prove the seeded set
    // is the whole table before the unscoped sweep runs.
    const seededIds = [...cappedIds, freshId].sort();
    const seededProviderLeaseIds = new Set([
      ...cappedIds.map((_, index) => `capped-${index}`),
      freshProviderLeaseId,
    ]);
    const leasesBefore = await db.select({ id: environmentLeases.id, providerLeaseId: environmentLeases.providerLeaseId }).from(environmentLeases);
    expect(leasesBefore.map(row => row.id).sort()).toEqual(seededIds);

    const heartbeat = heartbeatService(db, { pluginWorkerManager: manager });
    const result = await heartbeat.sweepPendingCleanupLeases({ backoffMs: 5 * 60_000 });

    const calls = (await readFile(callLogPath, "utf8")).trim().split("\n").filter(Boolean);
    // Exactly once: the fresh lease is retried one time in the sweep.
    expect(calls.filter((id) => id === freshProviderLeaseId)).toEqual([freshProviderLeaseId]);
    // No foreign lease: every retried id belongs to the seeded set.
    expect(calls.filter((id) => !seededProviderLeaseIds.has(id))).toEqual([]);
    // PENDING_CLEANUP_SWEEP_PAGE_SIZE is 20 (recovery.ts). Pages settle one
    // after another, so the fresh lease must be selected on page 1 ahead of
    // older capped leases, even though teardowns within a page finish in
    // nondeterministic order.
    expect(calls.slice(0, 20)).toContain(freshProviderLeaseId);
    expect(result).toEqual({ swept: 23, destroyed: 1, capped: 22 });

    const [freshRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, freshId));
    expect(freshRow?.status).toBe("expired");
    expect(freshRow?.cleanupStatus).toBe("success");
    expect(freshRow?.metadata).toMatchObject({ pendingCleanupRetryAttempts: 1 });
    const leasesAfter = await db.select().from(environmentLeases);
    expect(leasesAfter.map(row => row.id).sort()).toEqual(seededIds);
    expect(leasesAfter
      .filter(row => row.id !== freshId)
      .every(row => row.status === "pending_cleanup" && row.cleanupStatus === "failed"
        && (row.metadata as Record<string, unknown> | null)?.pendingCleanupRetryAttempts === 6)).toBe(true);
  }, 120_000);
});
