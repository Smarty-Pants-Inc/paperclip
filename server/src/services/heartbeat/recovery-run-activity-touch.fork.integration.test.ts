import { randomUUID } from "node:crypto";
import type { Db } from "@paperclipai/db";
import { agents, applyPendingMigrations, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { appendHeartbeatRunEventBatch } from "../heartbeat-run-events.js";
import type { HotRestartIntent } from "../hot-restart.js";
import type { claimNativeRestartRecoveries } from "../native-runtime/native-restart-recovery.js";
import { ACTIVE_RUN_STALE_THRESHOLD_MS, RUN_ACTIVITY_TOUCH_INTERVAL_MS } from "../run-activity-clock.js";
import { createHeartbeatRecovery, type HeartbeatRecoveryDependencies } from "./recovery.js";
import { createHeartbeatRunState } from "./run-state.js";

// Recovery's stale-run age guard while a run's output moves its updated_at at most every RUN_ACTIVITY_TOUCH_INTERVAL_MS:
// a lost run that keeps streaming output is not reached early, and one that went quiet is still reached.
type Run = typeof heartbeatRuns.$inferSelect;

const native = vi.hoisted(() => ({
  closeIdle: vi.fn(async () => ({ closed: 0, failed: 0 })),
  detach: vi.fn(async () => 0),
  finalizations: vi.fn(async (_db: Db, _ids?: string[], _options?: unknown) => undefined),
  cleanups: vi.fn<() => Promise<void>>(async () => undefined),
  drainMaintenance: vi.fn<() => Promise<void>>(async () => undefined),
  claims: vi.fn<typeof claimNativeRestartRecoveries>(async () => []),
}));
const hotRestart = vi.hoisted(() => ({
  read: vi.fn<() => Promise<HotRestartIntent | null>>(async () => null),
  write: vi.fn(async () => undefined),
}));
vi.mock("../hot-restart.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../hot-restart.js")>(),
  readHotRestartIntent: hotRestart.read,
  writeHotRestartShutdownSnapshot: hotRestart.write,
}));
vi.mock("../native-runtime/index.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../native-runtime/index.js")>(),
  closeIdleWarmNativeSessionsForRestart: native.closeIdle,
  detachNativeSessionsForRestart: native.detach,
  reconcileNativeFinalizations: native.finalizations,
  claimNativeRestartRecoveries: native.claims,
}));

vi.mock("../native-runtime/retained-native-session-cleanup.js", async (importOriginal) => ({
  ...await importOriginal<typeof import("../native-runtime/retained-native-session-cleanup.js")>(),
  reconcileRetainedNativeSessionCleanups: native.cleanups,
}));

function callbacks(db: Db) {
  return {
    enterShutdown: vi.fn(),
    getRun: vi.fn<HeartbeatRecoveryDependencies["getRun"]>(async () => null),
    getRunWorkspaceSettlement: vi.fn(createHeartbeatRunState(db).getRunWorkspaceSettlement),
    getAgent: vi.fn<HeartbeatRecoveryDependencies["getAgent"]>(async () => null),
    appendRunEvent: vi.fn<HeartbeatRecoveryDependencies["appendRunEvent"]>(async () => undefined),
    setRunStatusIfRunning: vi.fn<HeartbeatRecoveryDependencies["setRunStatusIfRunning"]>(async () => ({ updated: false, run: null })),
    setRunStatusFromLive: vi.fn<HeartbeatRecoveryDependencies["setRunStatusFromLive"]>(async () => ({ updated: false, run: null })),
    setRunStatus: vi.fn<HeartbeatRecoveryDependencies["setRunStatus"]>(async () => null),
    setWakeupStatus: vi.fn(async () => undefined),
    releaseIssueExecutionAndPromote: vi.fn(async () => undefined),
    finalizeAgentStatus: vi.fn(async () => undefined),
    environmentRuntime: environmentRuntimeService(db),
    environmentsSvc: environmentService(db),
    instructionCopies: {
      recoverStopped: vi.fn(async () => 0),
      recoverCaptured: vi.fn(async () => 0),
    },
    runtimeEnv: {},
    activeRunExecutions: new Set<string>(),
    activeRunExecutionPromises: new Set<Promise<void>>(),
    scheduleBoundedRetryForRun: vi.fn<HeartbeatRecoveryDependencies["scheduleBoundedRetryForRun"]>(async () => ({ outcome: "retry_exhausted", retryReason: "transient_failure", attempt: 1, maxAttempts: 0 })),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: vi.fn<HeartbeatRecoveryDependencies["scheduleInteractionContinuationInfrastructureRetryIfEligible"]>(async () => null),
    timerClaimWasFirstHeartbeat: vi.fn(() => undefined),
    executeRun: vi.fn<HeartbeatRecoveryDependencies["executeRun"]>(async () => undefined),
    scheduleNativeSessionResumeDispatch: vi.fn(),
    cancelHeartbeatNativeRun: vi.fn(async () => undefined),
    terminateHeartbeatRunProcess: vi.fn(async () => undefined),
    mergeRunStopMetadataForAgent: vi.fn<HeartbeatRecoveryDependencies["mergeRunStopMetadataForAgent"]>((_agent, _outcome, options) => options?.resultJson ?? null),
    classifyAndPersistRunLiveness: vi.fn<HeartbeatRecoveryDependencies["classifyAndPersistRunLiveness"]>(async run => run),
    releaseEnvironmentLeasesForRun: vi.fn<HeartbeatRecoveryDependencies["releaseEnvironmentLeasesForRun"]>(async () => undefined),
    acknowledgeRemoteStop: vi.fn(async () => undefined),
    resumeRemoteStopComments: vi.fn(async () => undefined),
    dispatchPendingNativeStatusWakeups: vi.fn(async () => undefined),
    cancelRunInternal: vi.fn(async () => undefined),
    startNextQueuedRunForAgent: vi.fn(async () => undefined),
  } satisfies HeartbeatRecoveryDependencies;
}

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_RECOVERY_TEST_DATABASE_URL");
const support = externalUrl ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

describePostgres("recovery of a lost run whose output touches updated_at at most every interval", () => {
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    if (externalUrl) await applyPendingMigrations(externalUrl);
    else database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-recovery-touch-");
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

  async function seedLostLegacyRun(input: { contextSnapshot: Record<string, unknown>; runnerProfileJson: Record<string, unknown>;
    adapterConfig: Record<string, unknown>; controllerLeaseExpiresAt: Date }) {
    const run = await seedRun();
    await db.update(agents).set({ adapterConfig: input.adapterConfig }).where(eq(agents.id, run.agentId));
    const [updated] = await db.update(heartbeatRuns).set({ controllerBootId: randomUUID(),
      controllerLeaseExpiresAt: input.controllerLeaseExpiresAt, executionStage: "dispatching",
      contextSnapshot: input.contextSnapshot, runnerProfileJson: input.runnerProfileJson,
      stdoutExcerpt: "stdout ".repeat(5_000), stderrExcerpt: "stderr ".repeat(5_000),
    }).where(eq(heartbeatRuns.id, run.id)).returning();
    return updated;
  }

  describe.each(["native", "legacy"] as const)("the stale-run age guard while output touches a %s run's updated_at at most every RUN_ACTIVITY_TOUCH_INTERVAL_MS", runtimeMode => {
    const staleThresholdMs = ACTIVE_RUN_STALE_THRESHOLD_MS;
    const lostRun = async () => {
      const run = await seedLostLegacyRun({ contextSnapshot: { issueId: randomUUID(), wakeReason: "issue_assigned" },
        runnerProfileJson: {}, adapterConfig: {}, controllerLeaseExpiresAt: new Date(0) });
      const [updated] = await db.update(heartbeatRuns).set({ updatedAt: new Date(Date.now()), runtimeMode })
        .where(eq(heartbeatRuns.id, run.id)).returning();
      return updated!;
    };
    /** One output event at the (fake) current time, through the append path legacy runs use. */
    const output = (run: Run) => appendHeartbeatRunEventBatch(db, [{ companyId: run.companyId, runId: run.id, agentId: run.agentId,
      eventType: "stdout", stream: "stdout", message: `output at ${Date.now()}` }]);
    /** What one sweep decides: the runs it recovers, and the earliest deadline it defers this run to. */
    const sweep = async (run: Run) => {
      const deps = callbacks(db);
      deps.setRunStatusFromLive.mockImplementation(async (_id, status, _from, patch) =>
        ({ updated: true, run: { ...run, ...patch, status } as Run }));
      const deadlines: number[] = [];
      const recovered = await createHeartbeatRecovery(db, deps).recoverActiveExecutions({ companyId: run.companyId, runId: run.id,
        onDeferredDeadline: at => deadlines.push(at) }, { staleThresholdMs });
      return { recovered, deadline: deadlines.length ? Math.min(...deadlines) : null };
    };
    const cleanup = async (run: Run) => {
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id));
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    };

    it("does not reach a lost run that streams output for six minutes without a state change, and reaches it once it is quiet", async () => {
      const start = Date.now();
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      const run = await lostRun();
      try {
        // Output every 7 seconds for six minutes.
        let last = start;
        for (let at = start + 7_000; at <= start + 6 * 60_000; at += 7_000) {
          vi.setSystemTime(at);
          await output(run);
          last = at;
          if ((at - start) % 70_000 === 0) expect((await sweep(run)).recovered).toEqual([]);
        }
        const streaming = await sweep(run);
        expect(streaming.recovered).toEqual([]);
        // Deferred until at least five minutes after the time its last output stamped, as when every append moved updated_at.
        expect(streaming.deadline).toBeGreaterThanOrEqual(last + staleThresholdMs);
        vi.setSystemTime(last + staleThresholdMs - 1_000);
        expect((await sweep(run)).recovered).toEqual([]);
        vi.setSystemTime(last + staleThresholdMs + RUN_ACTIVITY_TOUCH_INTERVAL_MS + 1_000);
        expect((await sweep(run)).recovered).toEqual([run.id]);
      } finally { vi.useRealTimers(); await cleanup(run); }
    });

    it("defers a run whose last output the touch interval suppressed for five minutes from that output", async () => {
      const start = Date.now();
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      const run = await lostRun();
      try {
        // Output moves updated_at at t, then a last output just inside the interval leaves it there, then silence.
        vi.setSystemTime(start + 60_000);
        await output(run);
        const touched = (await db.select({ at: heartbeatRuns.updatedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.at;
        const last = touched.getTime() + RUN_ACTIVITY_TOUCH_INTERVAL_MS - 1;
        vi.setSystemTime(last);
        await output(run);
        // Only a native run's output is throttled; every legacy write moves updated_at.
        expect((await db.select({ at: heartbeatRuns.updatedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.at)
          .toEqual(runtimeMode === "native" ? touched : new Date(last));
        vi.setSystemTime(last + staleThresholdMs - 1);
        const edge = await sweep(run);
        expect(edge.recovered).toEqual([]);
        expect(edge.deadline).toBeGreaterThanOrEqual(last + staleThresholdMs);
      } finally { vi.useRealTimers(); await cleanup(run); }
    });

    it("reaches a lost run that wrote nothing for six minutes", async () => {
      const start = Date.now();
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      const run = await lostRun();
      try {
        vi.setSystemTime(start + 6 * 60_000);
        expect((await sweep(run)).recovered).toEqual([run.id]);
      } finally { vi.useRealTimers(); await cleanup(run); }
    });
  });
});
