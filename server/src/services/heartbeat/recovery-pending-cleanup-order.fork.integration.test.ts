import { randomUUID } from "node:crypto";
import type { Db } from "@paperclipai/db";
import { agents, applyPendingMigrations, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { createHeartbeatRecovery, type HeartbeatRecoveryDependencies } from "./recovery.js";
import { createHeartbeatRunState } from "./run-state.js";

// Fork guard for pending-cleanup sweep selection priority under the concurrent sweep:
// the sweep runs up to 8 independent teardowns at once and drains pages of 20 one after
// another. A fresh lease has the lowest attempt count, so it is selected on the first
// page ahead of older capped leases and retried exactly once, while no lease outside
// the seeded set is touched. Completion order within a page is not asserted.
function callbacks(db: Db) {
  return {
    enterShutdown: () => undefined,
    getRun: async () => null,
    getRunWorkspaceSettlement: createHeartbeatRunState(db).getRunWorkspaceSettlement,
    getAgent: async () => null,
    appendRunEvent: async () => undefined,
    setRunStatusIfRunning: async () => ({ updated: false, run: null }),
    setRunStatusFromLive: async () => ({ updated: false, run: null }),
    setRunStatus: async () => null,
    setWakeupStatus: async () => undefined,
    releaseIssueExecutionAndPromote: async () => undefined,
    finalizeAgentStatus: async () => undefined,
    environmentRuntime: environmentRuntimeService(db),
    environmentsSvc: environmentService(db),
    instructionCopies: {
      recoverStopped: async () => 0,
      recoverCaptured: async () => 0,
    },
    runtimeEnv: {},
    activeRunExecutions: new Set<string>(),
    activeRunExecutionPromises: new Set<Promise<void>>(),
    scheduleBoundedRetryForRun: async () => ({ outcome: "retry_exhausted", retryReason: "transient_failure", attempt: 1, maxAttempts: 0 }),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: async () => null,
    timerClaimWasFirstHeartbeat: () => undefined,
    executeRun: async () => undefined,
    scheduleNativeSessionResumeDispatch: () => undefined,
    cancelHeartbeatNativeRun: async () => undefined,
    terminateHeartbeatRunProcess: async () => undefined,
    mergeRunStopMetadataForAgent: (_agent, _outcome, options) => options?.resultJson ?? null,
    classifyAndPersistRunLiveness: async run => run,
    releaseEnvironmentLeasesForRun: async () => undefined,
    acknowledgeRemoteStop: async () => undefined,
    resumeRemoteStopComments: async () => undefined,
    dispatchPendingNativeStatusWakeups: async () => undefined,
    cancelRunInternal: async () => undefined,
    startNextQueuedRunForAgent: async () => undefined,
  } satisfies HeartbeatRecoveryDependencies;
}

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_RECOVERY_TEST_DATABASE_URL");
const support = externalUrl ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

describePostgres("pending-cleanup sweep selection priority under the concurrent sweep (fork)", () => {
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    if (externalUrl) await applyPendingMigrations(externalUrl);
    else database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-recovery-order-");
    db = createDb(externalUrl ?? database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function seedRun() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `T${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Recovery", role: "engineer", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Recover this run", status: "in_progress", assigneeAgentId: agentId });
    return (await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "automation", status: "running", runtimeMode: "legacy" }).returning())[0];
  }

  it("selects a fresh pending-cleanup lease on the first page, retries it exactly once, and touches no other lease", async () => {
    const run = await seedRun();
    const envId = randomUUID();
    await db.insert(environments).values({
      id: envId,
      name: `Sweep priority env ${envId}`,
      driver: "plugin",
      status: "active",
      config: { pluginKey: "fixture.plugin", driverKey: "tasks", driverConfig: {} },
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
        provider: "plugin:fixture.plugin:tasks",
        providerLeaseId: `capped-${i}`,
        failureReason: "plugin_runner_task_cleanup_unconfirmed",
        cleanupStatus: "failed",
        updatedAt: new Date(staleAt.getTime() + i * 1000),
        metadata: {
          driver: "plugin",
          pluginLeaseCleanupMethod: "release",
          pendingCleanupRetryAttempts: 5,
          pendingCleanupRetryAfterMs: staleAt.getTime(),
        },
      });
    }
    const freshId = randomUUID();
    await db.insert(environmentLeases).values({
      id: freshId,
      companyId: run.companyId,
      environmentId: envId,
      heartbeatRunId: run.id,
      status: "pending_cleanup",
      leasePolicy: "reuse_by_environment",
      provider: "plugin:fixture.plugin:tasks",
      providerLeaseId: "fresh-task-1",
      failureReason: "plugin_runner_task_cleanup_unconfirmed",
      cleanupStatus: "failed",
      updatedAt: new Date(),
      metadata: {
        driver: "plugin",
        pluginLeaseCleanupMethod: "release",
      },
    });
    const retriedIds: string[] = [];
    const deps = callbacks(db);
    deps.environmentRuntime = {
      ...deps.environmentRuntime,
      isPendingCleanupWorkerReady: async () => true,
      retryPendingSandboxTeardown: async ({ lease }) => {
        retriedIds.push(lease.id);
        if (lease.id === freshId) {
          return { providerLeaseId: lease.providerLeaseId, state: "stopped" };
        }
        throw new Error("still unreachable");
      },
    };
    try {
      await createHeartbeatRecovery(db, deps).sweepPendingCleanupLeases({ backoffMs: 5 * 60_000 });
      // Exactly once: the fresh lease is retried one time in the sweep.
      expect(retriedIds.filter((id) => id === freshId)).toEqual([freshId]);
      // No foreign lease: every retried id belongs to the seeded set.
      expect(retriedIds.filter((id) => id !== freshId && !cappedIds.includes(id))).toEqual([]);
      // PENDING_CLEANUP_SWEEP_PAGE_SIZE is 20 (recovery.ts). Pages settle one
      // after another, so the fresh lease must be selected on page 1 ahead of
      // older capped leases, even though teardowns within a page finish in
      // nondeterministic order.
      expect(retriedIds.slice(0, 20)).toContain(freshId);
      const [freshRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, freshId));
      expect(freshRow?.status).toBe("expired");
      expect(freshRow?.cleanupStatus).toBe("success");
    } finally {
      await db.delete(environmentLeases).where(eq(environmentLeases.environmentId, envId));
      await db.delete(environments).where(eq(environments.id, envId));
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    }
  }, 120_000);
});
